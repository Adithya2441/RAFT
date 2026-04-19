#include "common/utils/rand_gen.hpp"
#include "rafty/raft.hpp"
#include "raft.pb.h"
#include <grpcpp/server_context.h>
#include <grpcpp/support/status.h>
#include <vector>
#ifdef TRACING
#include "common/utils/tracing.hpp"
#endif

namespace rafty {
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::experimental::ClientInterceptorFactoryInterface;
using grpc::experimental::CreateCustomChannelWithInterceptors;

static inline int64_t steady_now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

Raft::Raft(const Config &config, MessageQueue<ApplyResult> &ready)
    : logger(utils::logger::get_logger(config.id)), id(config.id), listening_addr(config.addr),
      peer_addrs(config.peer_addrs), dead(false), ready_queue(ready)
{
  current_term = 0;
  voted_for = -1;
  role = Role::Follower;

  using namespace std::chrono;
  heartbeat_interval_ = milliseconds(50);

  uint64_t base = 300;
  uint64_t jitter = (config.id % 4) * 75;
  election_timeout = milliseconds(base + jitter);

  last_heartbeat_time = steady_clock::now();

  running = false;

  log_.clear();
  log_.push_back(LogEntry{}); 
  commit_index_ = 0;
  last_applied_ = 0;
}

Raft::~Raft() {
  dead.store(true);
  running = false;

  // wake replication threads
  for (auto &[pid, rep] : replicators_) {
    {
      std::lock_guard<std::mutex> lk(rep->mu);
      rep->has_work = true;
    }
    rep->cv.notify_one();
  }
  for (auto &[pid, rep] : replicators_) {
    if (rep->thread.joinable()) rep->thread.join();
  }

  if (main_loop_thread.joinable()) {
    main_loop_thread.join();
  }
  this->stop_server();
}

void Raft::run() {
  std::lock_guard<std::mutex> lk(mtx);
  if (running) return;
  running = true;

  last_heartbeat_time = std::chrono::steady_clock::now();

  // spawn one replication thread per peer
  for (const auto &[peer_id, _] : peer_addrs) {
    auto rep = std::make_unique<PeerReplicator>();
    uint64_t pid = peer_id;
    rep->thread = std::thread([this, pid]() { replication_loop(pid); });
    replicators_[peer_id] = std::move(rep);
  }

  main_loop_thread = std::thread([this]() { this->main_loop(); });
}

// Replication loop for one peer. Waits on CV; when woken, sends ONE
// AppendEntries RPC. That RPC picks up whatever's in the log at that time,
// naturally batching concurrent proposes.
void Raft::replication_loop(uint64_t peer_id) {
  while (!is_dead() && running.load()) {
    {
      auto &rep = *replicators_[peer_id];
      std::unique_lock<std::mutex> lk(rep.mu);
      rep.cv.wait(lk, [&] {
        return rep.has_work || is_dead() || !running.load();
      });
      if (is_dead() || !running.load()) break;
      rep.has_work = false;
    }

    // only send if we are the leader
    {
      std::lock_guard<std::mutex> lk(mtx);
      if (role != Role::Leader) continue;
    }

    send_append_entries_to_peer(peer_id);
  }
}

void Raft::wake_replicators() {
  for (auto &[pid, rep] : replicators_) {
    {
      std::lock_guard<std::mutex> lk(rep->mu);
      rep->has_work = true;
    }
    rep->cv.notify_one();
  }
}

bool Raft::has_read_lease() const {
  int64_t expiry = lease_expiry_ns_.load(std::memory_order_acquire);
  return expiry > 0 && steady_now_ns() < expiry;
}

void Raft::main_loop(){
  using namespace std::chrono;

  while (!dead && running){
    {
      std::unique_lock<std::mutex> lk(mtx);
      auto now = steady_clock::now();
      if (role == Role::Leader) {
        // Partitioned-leader detection: step down if no majority ack in 400ms.
        int64_t last_ack = last_majority_ack_ns_.load(std::memory_order_acquire);
        int64_t now_ns = duration_cast<nanoseconds>(now.time_since_epoch()).count();
        if (last_ack > 0 && (now_ns - last_ack) >
            nanoseconds(milliseconds(400)).count()) {
          become_follower_locked(current_term);
        } else if (now - last_heartbeat_time >= heartbeat_interval_) {
          send_heartbeats_locked();
          last_heartbeat_time = now;
        }
      } else {
        if (now - last_heartbeat_time >= election_timeout) {
          start_election_locked();
        }
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
}

void Raft::send_append_entries_to_peer(uint64_t peer_id) {
  std::unique_lock<std::mutex> lk(mtx);

  if (role != Role::Leader) return;

  uint64_t nextIndex = 1;
  if (next_index_.count(peer_id)) nextIndex = next_index_[peer_id];
  else {
    nextIndex = log_.size();
    next_index_[peer_id] = nextIndex;
    match_index_[peer_id] = 0;
  }

  uint64_t prev_log_index = 0;
  uint64_t prev_log_term = 0;

  if (nextIndex == 0) nextIndex = 1;
  if (nextIndex > 1) {
    prev_log_index = nextIndex - 1;
    if (prev_log_index < log_.size()) {
      prev_log_term = log_[prev_log_index].term;
    }
  }

  raftpb::AppendEntriesRequest req;
  req.set_term(current_term);
  req.set_leader_id(id);
  req.set_prev_log_index(prev_log_index);
  req.set_prev_log_term(prev_log_term);
  req.set_leader_commit(commit_index_);

  for (uint64_t i = nextIndex; i < log_.size(); ++i) {
    auto *entry = req.add_entries();
    entry->set_term(log_[i].term);
    entry->set_data(log_[i].data);
  }

  auto ctx = create_context(peer_id);
  lk.unlock();

  raftpb::AppendEntriesResponse resp;
  grpc::Status status = peers_[peer_id]->AppendEntries(ctx.get(), req, &resp);

  lk.lock();
  if (!status.ok()) return;

  if (resp.term() > current_term) {
    become_follower_locked(resp.term());
    return;
  }

  if (resp.success()) {
    uint64_t sent_count = req.entries_size();
    uint64_t new_match = prev_log_index + sent_count;
    if (new_match > match_index_[peer_id]) {
      match_index_[peer_id] = new_match;
      next_index_[peer_id] = new_match + 1;
    }

    if (role == Role::Leader) {
      std::vector<uint64_t> match_idxs;
      for (const auto &p : peers_) {
        match_idxs.push_back(match_index_[p.first]);
      }
      match_idxs.push_back(log_.size() - 1);
      std::sort(match_idxs.begin(), match_idxs.end());

      uint64_t N = match_idxs[(match_idxs.size() - 1) / 2];

      if (N > commit_index_ && log_[N].term == current_term) {
        uint64_t old_commit = commit_index_;
        commit_index_ = N;

        // record majority ack for partitioned-leader detection
        last_majority_ack_ns_.store(steady_now_ns(), std::memory_order_release);

        // collect entries, release lock before blocking enqueue
        std::vector<ApplyResult> to_apply;
        for (uint64_t i = old_commit + 1; i <= commit_index_; ++i) {
          ApplyResult ar;
          ar.valid = true;
          ar.index = i;
          ar.data = log_[i].data;
          last_applied_ = i;
          to_apply.push_back(std::move(ar));
        }
        lk.unlock();
        for (auto &ar : to_apply) this->apply(ar);
        return;
      }
    }

    // there might be more to send; wake ourselves so the next iteration picks it up
    // (helps when follower was behind and we only sent a prefix)
  } else {
    if (next_index_.count(peer_id) && next_index_[peer_id] > 1) {
      next_index_[peer_id]--;
    } else {
      next_index_[peer_id] = 1;
    }
    // immediate retry: wake this peer's replicator
    auto rit = replicators_.find(peer_id);
    if (rit != replicators_.end()) {
      std::lock_guard<std::mutex> rlk(rit->second->mu);
      rit->second->has_work = true;
      rit->second->cv.notify_one();
    }
  }
}

void Raft::send_heartbeats_locked(){
  // wake all replication threads — they will each send one AppendEntries
  // (with or without new entries), acting as heartbeats + replication.
  for (auto &[pid, rep] : replicators_) {
    std::lock_guard<std::mutex> lk(rep->mu);
    rep->has_work = true;
    rep->cv.notify_one();
  }
}

void Raft::start_election_locked(){
  using namespace std::chrono;

  current_term += 1;
  role = Role::Candidate;
  voted_for = static_cast<int>(id);

  static std::mt19937 rng(std::random_device{}());
  std::uniform_int_distribution<uint64_t> dist(300, 600);
  election_timeout = milliseconds(dist(rng));
  
  last_heartbeat_time = steady_clock::now(); 

  const uint64_t this_term = current_term;
  
  auto votes = std::make_shared<std::atomic<int>>(1); 

  std::vector<uint64_t> peer_ids;
  for (const auto &p : peers_){
    peer_ids.push_back(p.first);
  }

  uint64_t last_log_index = log_.size() - 1;
  uint64_t last_log_term = log_[last_log_index].term;

  for(uint64_t peer_id : peer_ids){
    std::thread([this, peer_id, this_term, last_log_index, last_log_term, votes]() {
        auto ctx = create_context(peer_id);
        raftpb::RequestVoteRequest req;
        raftpb::RequestVoteResponse resp;

        req.set_term(this_term);
        req.set_candidate_id(id);
        req.set_last_log_index(last_log_index);
        req.set_last_log_term(last_log_term);

        auto& stub = peers_[peer_id];

        grpc::Status status = stub->RequestVote(ctx.get(), req, &resp);

        if(status.ok()){
            std::lock_guard<std::mutex> lk(mtx);
            
            if (current_term != this_term || role != Role::Candidate) {
                return;
            }

            if (resp.term() > current_term){
                become_follower_locked(resp.term());
                return;
            }

            if (resp.vote_granted()) {
                (*votes)++;
                int total = static_cast<int>(peers_.size()) + 1;
                if (*votes > total / 2) {
                    become_leader_locked();
                    send_heartbeats_locked(); 
                }
            }
        }
    }).detach();
  }
}

void Raft::become_follower_locked(uint64_t new_term) {
  current_term = new_term;
  role = Role::Follower;
  voted_for = -1;
  last_heartbeat_time = std::chrono::steady_clock::now();
  lease_expiry_ns_.store(0, std::memory_order_release);
}

void Raft::become_leader_locked(){
  role = Role::Leader;
  last_heartbeat_time = std::chrono::steady_clock::now();

  // seed so we don't immediately step down
  last_majority_ack_ns_.store(steady_now_ns(), std::memory_order_release);

  uint64_t last_log_index = log_.size() > 0 ? (log_.size() - 1) : 0;
  for (const auto &p : peers_) {
    next_index_[p.first] = last_log_index + 1;
    match_index_[p.first] = 0;
  }
}

State Raft::get_state() const {
  std::lock_guard<std::mutex> lk(mtx);
  State s;
  s.term = current_term;
  s.is_leader = (role == Role::Leader);
  return s;
}

ProposalResult Raft::propose(const std::string &data) {
  std::lock_guard<std::mutex> lk(mtx);

  ProposalResult res;
  res.term = current_term;
  res.index = 0;
  res.is_leader = (role == Role::Leader);

  if (!res.is_leader) {
    return res;
  }

  LogEntry e;
  e.term = current_term;
  e.data = data;
  log_.push_back(e);
  uint64_t new_index = log_.size() - 1; 
  res.index = new_index;
  res.term = current_term;
  res.is_leader = true;

  match_index_[id] = new_index;
  next_index_[id] = new_index + 1;

  // wake all per-peer replication threads — no new threads spawned
  for (auto &[pid, rep] : replicators_) {
    std::lock_guard<std::mutex> rlk(rep->mu);
    rep->has_work = true;
    rep->cv.notify_one();
  }

  return res;
}

ProposalResult Raft::propose_sync(const std::string &data) {
  return propose(data);
}


grpc::Status RaftServiceImpl::AppendEntries(
    grpc::ServerContext* context,
    const raftpb::AppendEntriesRequest* request,
    raftpb::AppendEntriesResponse* response) {
  (void)context;

  std::unique_lock<std::mutex> lk(raft_->mtx);

  if (request->term() < raft_->current_term) {
    response->set_term(raft_->current_term);
    response->set_success(false);
    return grpc::Status::OK;
  }

  if (request->term() > raft_->current_term || raft_->role != Raft::Role::Follower) {
    raft_->become_follower_locked(request->term());
  }

  raft_->last_heartbeat_time = std::chrono::steady_clock::now();

  uint64_t prev_index = request->prev_log_index();
  uint64_t prev_term = request->prev_log_term();

  if (prev_index >= raft_->log_.size()) {
    response->set_term(raft_->current_term);
    response->set_success(false);
    return grpc::Status::OK;
  }

  if (prev_index > 0) {
    if (raft_->log_.size() <= prev_index || raft_->log_[prev_index].term != prev_term) {
      response->set_term(raft_->current_term);
      response->set_success(false);
      return grpc::Status::OK;
    }
  }

  auto entries_size = request->entries_size();
  for (int i = 0; i < entries_size; ++i) {
    const auto &entry = request->entries(i);
    uint64_t target_index = prev_index + 1 + i;

    if (target_index < raft_->log_.size() && raft_->log_[target_index].term != entry.term()) {
      raft_->log_.resize(target_index);
    }
    if (target_index >= raft_->log_.size()) {
      raft_->log_.push_back({entry.term(), entry.data()});
    }
  }

  std::vector<ApplyResult> to_apply;
  uint64_t leader_commit = request->leader_commit();

  if (leader_commit > raft_->commit_index_) {
    uint64_t new_commit = std::min(leader_commit, static_cast<uint64_t>(raft_->log_.size() - 1));
    uint64_t old_commit = raft_->commit_index_;
    raft_->commit_index_ = new_commit;
  
    for (uint64_t idx = old_commit + 1; idx <= raft_->commit_index_; ++idx) {
      ApplyResult ar;
      ar.valid = true;
      ar.index = idx;
      ar.data = raft_->log_[idx].data;
      raft_->last_applied_ = idx;
      to_apply.push_back(std::move(ar));
    }
  }

  response->set_term(raft_->current_term);
  response->set_success(true);

  lk.unlock();
  for (auto &ar : to_apply) {
    raft_->apply(ar);
  }
  return grpc::Status::OK;
}

grpc::Status RaftServiceImpl::RequestVote(
    grpc::ServerContext* context,
    const raftpb::RequestVoteRequest* request,
    raftpb::RequestVoteResponse* response) {
  (void)context;

  std::lock_guard<std::mutex> lk(raft_->mtx);

  if (request->term() < raft_->current_term) {
    response->set_term(raft_->current_term);
    response->set_vote_granted(false);
    return grpc::Status::OK;
  }

  if (request->term() > raft_->current_term) {
    raft_->become_follower_locked(request->term());
  }

uint64_t last_log_index = raft_->log_.size() - 1;
uint64_t last_log_term = raft_->log_[last_log_index].term;

bool log_ok = (request->last_log_term() > last_log_term) ||
              (request->last_log_term() == last_log_term && request->last_log_index() >= last_log_index);

bool can_vote = (raft_->voted_for == -1 || raft_->voted_for == static_cast<int>(request->candidate_id()));

if (can_vote && log_ok) {
    raft_->voted_for = static_cast<int>(request->candidate_id());
    raft_->last_heartbeat_time = std::chrono::steady_clock::now();
    response->set_vote_granted(true);
} else {
    response->set_vote_granted(false);
}
  response->set_term(raft_->current_term);
  return grpc::Status::OK;
}


} // namespace rafty