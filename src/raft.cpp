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
}

Raft::~Raft() { 
  running = false; // Signal threads to stop
  if (main_loop_thread.joinable()) {
    main_loop_thread.join();
  }
  this->stop_server(); 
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

  main_loop_thread =std::thread([this]() {this->main_loop(); });
}

void Raft::main_loop(){
  using namespace std::chrono;

  while (!dead && running){
    {
      std::unique_lock<std::mutex> lk(mtx);
      auto now =steady_clock::now();
      if(role == Role::Leader){
        if (now - last_heartbeat_time >= heartbeat_interval_){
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

void Raft::send_heartbeats_locked(){
  uint64_t term = current_term;
  uint64_t leader_id = id;

  std::vector<uint64_t> peer_ids;
  for(const auto &p : peers_){
    peer_ids.push_back(p.first);
  }

 
  for(uint64_t peer_id : peer_ids){
    
    std::thread([this, peer_id, term, leader_id]() {
        
        auto ctx = create_context(peer_id);
        
        raftpb::AppendEntriesRequest req;
        raftpb::AppendEntriesResponse resp;

        req.set_term(term);
        req.set_leader_id(leader_id);
        req.set_prev_log_index(0);
        req.set_prev_log_term(0);
        req.set_leader_commit(0);

        auto& stub = peers_[peer_id]; 
        
        grpc::Status status = stub->AppendEntries(ctx.get(), req, &resp);

        if(status.ok()){
            std::lock_guard<std::mutex> lk(mtx);
            // Check if we need to step down
            if(resp.term() > current_term){
                become_follower_locked(resp.term());
            }
        }
    }).detach(); // Detach so it runs independently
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

  uint64_t last_log_index = 0;
  uint64_t last_log_term = 0;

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
}

void Raft::become_leader_locked(){
  role = Role::Leader;
  last_heartbeat_time = std::chrono::steady_clock::now();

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
  // TODO: lab 2
}

ProposalResult Raft::propose_sync(const std::string &data) {
  // TODO: lab 3
}

// TODO: add more functions if desired.
grpc::Status RaftServiceImpl::AppendEntries(
    grpc::ServerContext* context,
    const raftpb::AppendEntriesRequest* request,
    raftpb::AppendEntriesResponse* response) {

  std::lock_guard<std::mutex> lk(raft_->mtx);

  if (request->term() < raft_->current_term) {
    response->set_term(raft_->current_term);
    response->set_success(false);
    return grpc::Status::OK;
  }

  // if (request->term() > raft_->current_term) {
  //   raft_->become_follower_locked(request->term());
  // }

  if (request->term() >= raft_->current_term) {
    if (raft_->role != Raft::Role::Follower || request->term() > raft_->current_term) {
        raft_->become_follower_locked(request->term());
    }
  }

  raft_->last_heartbeat_time = std::chrono::steady_clock::now();

  response->set_term(raft_->current_term);
  response->set_success(true);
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

  bool can_vote =
      (raft_->voted_for == -1 ||
       raft_->voted_for == static_cast<int>(request->candidate_id()));

  if (can_vote) {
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
