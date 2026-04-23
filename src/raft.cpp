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

Raft::Raft(const Config &config, MessageQueue<ApplyResult> &ready)
    : logger(utils::logger::get_logger(config.id)), id(config.id), listening_addr(config.addr),
      peer_addrs(config.peer_addrs), dead(false), ready_queue(ready)
  // TODO: add more field if desired
{
  // TODO: finish it
  current_term = 0;
  voted_for = -1;
  role = Role::Follower;

  using namespace std::chrono;
  heartbeat_interval_= milliseconds(100);

  uint64_t base = 300;
  uint64_t jitter = (config.id% 4) * 75;
  election_timeout = milliseconds(base + jitter);

  last_heartbeat_time = steady_clock::now();

  running = false;

  log_.clear();
  log_.push_back(LogEntry{}); 
  commit_index_ = 0;
  last_applied_ = 0;
}

Raft::~Raft() {
  // Mark dead and non-running FIRST so any thread that wakes sees the signal.
  dead.store(true);
  running = false;

  // Stop incoming gRPC server so in-flight handlers (holding mtx) return.
  // This must happen BEFORE we try to join any thread that acquires mtx.
  this->stop_server();

  // Wake replication threads (they're CV-waiting on their per-peer mu)
  for (auto &[pid, rep] : replicators_) {
    {
      std::lock_guard<std::mutex> lk(rep->mu);
      rep->has_work = true;
    }
    rep->cv.notify_one();
  }

  // Join replication threads
  for (auto &[pid, rep] : replicators_) {
    if (rep->thread.joinable()) rep->thread.join();
  }

  // Join main loop
  if (main_loop_thread.joinable()) {
    main_loop_thread.join();
  }
}

void Raft::run() {
  // TODO: kick off the raft instance
  // Note: this function should be non-blocking
  // lab 1
  std::lock_guard<std::mutex> lk(mtx);
  if(running){
    return;
  }
  running = true;

  last_heartbeat_time = std::chrono::steady_clock::now();

  // lab3 perf: one persistent replication thread per peer. Replaces the
  // per-propose detached-thread-spawn pattern which didn't scale past ~8
  // concurrent clients due to raft.mtx contention.
  for (const auto &[peer_id, _addr] : peer_addrs) {
    auto rep = std::make_unique<PeerReplicator>();
    uint64_t pid = peer_id;
    rep->thread = std::thread([this, pid]() { this->replication_loop(pid); });
    replicators_[peer_id] = std::move(rep);
  }

  main_loop_thread =std::thread([this]() {this->main_loop(); });
}

// lab3 perf: replicator thread for a single peer. Waits on CV, sends one
// AppendEntries per wake. Batches naturally because each RPC picks up
// whatever entries are in the log at call time.
void Raft::replication_loop(uint64_t peer_id) {
  while (!is_dead() && running.load()) {
    // CV wait on per-peer mutex (NOT raft.mtx)
    {
      auto &rep = *replicators_[peer_id];
      std::unique_lock<std::mutex> lk(rep.mu);
      rep.cv.wait(lk, [&] {
        return rep.has_work || is_dead() || !running.load();
      });
      if (is_dead() || !running.load()) break;
      rep.has_work = false;
    }

    // Send. send_append_entries_to_peer itself checks role==Leader
    // under mtx and returns fast if we're not leader. No extra lock here.
    send_append_entries_to_peer(peer_id);
  }
}

void Raft::wake_all_replicators() {
  for (auto &[pid, rep] : replicators_) {
    {
      std::lock_guard<std::mutex> lk(rep->mu);
      rep->has_work = true;
    }
    rep->cv.notify_one();
  }
}

void Raft::main_loop(){
  using namespace std::chrono;

  while (!dead && running){
    {
      std::unique_lock<std::mutex> lk(mtx);
      auto now =steady_clock::now();
      if(role == Role::Leader){
        // lab3: partition detection. If we haven't had a successful majority
        // ack in > 300ms, we've likely been partitioned. Step down so
        // pending client RPCs fail fast and the client rotates.
        // 300ms is safely within election_timeout (300-525ms).
        int64_t last_ack = last_majority_ack_ns_.load(std::memory_order_acquire);
        int64_t now_ns = duration_cast<nanoseconds>(now.time_since_epoch()).count();
        if (last_ack > 0 &&
            (now_ns - last_ack) > nanoseconds(milliseconds(300)).count()) {
          become_follower_locked(current_term);
        } else if (now - last_heartbeat_time >= heartbeat_interval_){
          send_heartbeats_locked();
          last_heartbeat_time = now;
        } 
      }else {
        if (now - last_heartbeat_time >= election_timeout){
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
    } else {
      prev_log_term = 0;
    }
  } else {
    prev_log_index = 0;
    prev_log_term = 0;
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
  if (!status.ok()) {
   
    return;
  }

  if (resp.term() > current_term) {
    become_follower_locked(resp.term());
    return;
  }

  if (resp.success()) {
    // lab3: we got a successful reply from a peer. Refresh the ack timestamp.
    // If we stop getting ANY replies (fully partitioned from all peers),
    // the main_loop's partition detector steps us down.
    auto now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
    last_majority_ack_ns_.store(now_ns, std::memory_order_release);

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
            ready_for_lease_reads_.store(true, std::memory_order_release);
            // Collect entries before releasing the lock so log_ isn't modified
            // under us, then enqueue outside the lock to avoid blocking here
            // while holding raft.mtx (enqueue is a blocking rendezvous).
            std::vector<ApplyResult> to_apply;
            for (uint64_t i = old_commit + 1; i <= commit_index_; ++i) {
                ApplyResult ar;
                ar.valid = true;
                ar.index = i;
                ar.data = log_[i].data;
                to_apply.push_back(std::move(ar));
            }
            lk.unlock();
            for (auto &ar : to_apply) {
                this->apply(ar);
                last_applied_ = ar.index;
            }
            return;
        }
    }
  } else {
    if (next_index_.count(peer_id) && next_index_[peer_id] > 1) {
      next_index_[peer_id] = next_index_[peer_id] - 1;
    } else {
      next_index_[peer_id] = 1;
    }
  }
}

void Raft::send_heartbeats_locked(){
  // lab3 perf: no new threads spawned; just wake the persistent replicators
  wake_all_replicators();
}

void Raft::start_election_locked(){
  using namespace std::chrono;

  current_term += 1;
  role = Role::Candidate;
  is_leader_.store(false, std::memory_order_release);
  ready_for_lease_reads_.store(false, std::memory_order_release);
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
  is_leader_.store(false, std::memory_order_release);
  ready_for_lease_reads_.store(false, std::memory_order_release);
}

void Raft::become_leader_locked(){
  role = Role::Leader;
  last_heartbeat_time = std::chrono::steady_clock::now();
  is_leader_.store(true, std::memory_order_release);
  ready_for_lease_reads_.store(false, std::memory_order_release);

  // lab3: seed the ack timestamp so we don't immediately step down before
  // we've had a chance to send any AppendEntries.
  auto now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
      std::chrono::steady_clock::now().time_since_epoch()).count();
  last_majority_ack_ns_.store(now_ns, std::memory_order_release);

  uint64_t last_log_index = log_.size() > 0 ? (log_.size() - 1) : 0;
  for (const auto &p : peers_) {
    next_index_[p.first] = last_log_index + 1;
    match_index_[p.first] = 0;
  }

  // Push a no-op entry in the new term. Committing it forces all entries
  // from previous terms to also be committed and applied (Raft §5.4.2).
  // Until this no-op commits, lease reads are disabled (ready_for_lease_reads_=false).
  log_.push_back({current_term, ""});
  uint64_t noop_index = log_.size() - 1;
  match_index_[id] = noop_index;
  next_index_[id] = noop_index + 1;
}

State Raft::get_state() const {
  // TODO: lab 1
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

  // lab3 perf: wake persistent replicators. No threads spawned.
  wake_all_replicators();

  return res;
}

ProposalResult Raft::propose_sync(const std::string &data) {
  // TODO: lab 3
  return propose(data);
}


grpc::Status RaftServiceImpl::AppendEntries(
    grpc::ServerContext* context,
    const raftpb::AppendEntriesRequest* request,
    raftpb::AppendEntriesResponse* response) {

  // Collect any entries to apply so we can release raft.mtx before calling
  // apply() — apply() → enqueue() is a blocking rendezvous and holding
  // raft.mtx during it serialises all Raft RPCs behind the KV apply thread.
  std::vector<ApplyResult> to_apply;

  {
    std::lock_guard<std::mutex> lk(raft_->mtx);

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
        to_apply.push_back(std::move(ar));
      }
    }

    response->set_term(raft_->current_term);
    response->set_success(true);
  } // raft.mtx released here

  for (auto &ar : to_apply) {
    raft_->apply(ar);
    raft_->last_applied_ = ar.index;
  }

  return grpc::Status::OK;
}

grpc::Status RaftServiceImpl::RequestVote(
    grpc::ServerContext* context,
    const raftpb::RequestVoteRequest* request,
    raftpb::RequestVoteResponse* response) {
      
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