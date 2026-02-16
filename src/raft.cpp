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

Raft::~Raft() { this->stop_server(); }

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
          last_heartbeat_time = steady_clock::now();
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
  peer_ids.reserve(peers_.size());
  for(const auto &p :peers_){
    peer_ids.push_back(p.first);
  }

  for(uint64_t peer_id : peer_ids){
    auto it= peers_.find(peer_id);
    if (it == peers_.end()) continue;
    auto &stub = it->second;

    raftpb::AppendEntriesRequest req;
    raftpb::AppendEntriesResponse resp;

    req.set_term(term);
    req.set_leader_id(leader_id);

    req.set_prev_log_index(0);
    req.set_prev_log_term(0);
    req.set_leader_commit(0);

    auto ctx = create_context(peer_id);

    grpc::Status status = stub->AppendEntries(ctx.get(), req, &resp);

    if(!status.ok()){
      continue;
    }
    if(resp.term() > current_term){
      become_follower_locked(resp.term());
    }

  }
}


void Raft::start_election_locked(){
  using namespace std::chrono;

  current_term += 1;
  role = Role::Candidate;
  voted_for=static_cast<int>(id);

  uint64_t base = 300;
  uint64_t jitter = (id % 4) * 75;
  election_timeout = milliseconds(base + jitter);

  const uint64_t this_term = current_term;
  int votes = 1;

  std::vector<uint64_t> peer_ids;
  peer_ids.reserve(peers_.size());
  for (const auto &p : peers_){
    peer_ids.push_back(p.first);
  }

  uint64_t last_log_index = 0;
  uint64_t last_log_term = 0;

  for(uint64_t peer_id : peer_ids){
    auto it = peers_.find(peer_id);
    if (it == peers_.end())continue;

    auto &stub = it->second;

    raftpb::RequestVoteRequest req;
    raftpb::RequestVoteResponse resp;

    req.set_term(this_term);
    req.set_candidate_id(id);
    req.set_last_log_index(last_log_index);
    req.set_last_log_term(last_log_term);

    auto ctx = create_context(peer_id);

    grpc::Status status = stub->RequestVote(ctx.get(), req, &resp);

    if(!status.ok()){
      continue;
    }
    if (resp.term() > current_term){
      become_follower_locked(resp.term());
      return;
    }
    if(resp.term() == this_term && resp.vote_granted()){
      votes += 1;
      int total = static_cast<int>(peers_.size()) + 1;
      if (votes > total / 2 && role == Role::Candidate && current_term == this_term){
          become_leader_locked();
          send_heartbeats_locked();
          return;
      }
    }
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

} // namespace rafty
