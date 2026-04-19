#pragma once
#include <vector>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <condition_variable>
#include <string>
#include <map>
#include <unordered_map>
#include <atomic>

#include <grpcpp/grpcpp.h>

#include "common/common.hpp"
#include "common/config.hpp"
#include "common/logger.hpp"
#include "toolings/msg_queue.hpp"

// it will pick up correct header
// when you generate the grpc proto files
#include "raft.grpc.pb.h"

using namespace toolings;

namespace rafty {

class Raft;
class RaftServiceImpl;
using RaftServiceStub = std::unique_ptr<raftpb::RaftService::Stub>;
using grpc::Server;

class RaftServiceImpl final : public raftpb::RaftService::Service {
  public:
    explicit RaftServiceImpl(Raft* raft) : raft_(raft) {}
    
    grpc::Status AppendEntries(
      grpc::ServerContext* context,
      const raftpb::AppendEntriesRequest* request,
      raftpb::AppendEntriesResponse* response) override;
    
      grpc::Status RequestVote(
        grpc::ServerContext* context,
        const raftpb::RequestVoteRequest* request,
        raftpb::RequestVoteResponse* response) override;

  private:
    Raft* raft_;
};

class Raft {
public:
  Raft(const Config &config, MessageQueue<ApplyResult> &ready);
  ~Raft();
  uint64_t current_term = 0;
  int voted_for = -1;
  enum class Role{Follower, Candidate, Leader };
  Role role = Role::Follower;

  std::chrono::steady_clock::time_point last_heartbeat_time;
  std::chrono::milliseconds election_timeout;
  std::chrono::milliseconds heartbeat_interval_{100};

  std::atomic<bool>running{false};
  std::thread main_loop_thread;

  // WARN: do not modify the signature
  void run(); /* lab 1 */
  ProposalResult propose(const std::string &data); /* lab 2 */
  State get_state() const; /* lab 1 */

  // lab3: sync propose
  ProposalResult propose_sync(const std::string &data);

  // lab3 perf: lock-free lease check (unused currently; kept for flexibility)
  bool has_read_lease() const;

  // WARN: do not modify the signature
  void start_server();
  void stop_server();
  void connect_peers();
  bool is_dead() const;
  void kill();

private:
  // WARN: do not modify `create_context` and `apply`.

  friend class RaftServiceImpl;
  // invoke `create_context` when creating context for rpc call.
  // args: the id of which raft instance the RPC will go to.
  std::unique_ptr<grpc::ClientContext> create_context(uint64_t to) const;
  void apply(const ApplyResult &result);
  void main_loop();
  void send_heartbeats_locked();
  void start_election_locked();
  void become_follower_locked(uint64_t new_term);
  void become_leader_locked();

  // lab3 perf: per-peer replication thread driven by a condition variable.
  // Replaces "spawn a std::thread per propose per peer" which exploded
  // under high concurrency.
  struct PeerReplicator {
    std::thread             thread;
    std::mutex              mu;
    std::condition_variable cv;
    bool                    has_work{false};
  };
  std::unordered_map<uint64_t, std::unique_ptr<PeerReplicator>> replicators_;

  void replication_loop(uint64_t peer_id);
  void wake_replicators();  // safe to call with or without mtx held

protected:
  // WARN: do not modify `mtx` and `logger`.
  mutable std::mutex mtx;
  std::unique_ptr<rafty::utils::logger> logger;

private:
  // WARN: do not modify the declaration of
  // `id`, `listening_addr`, `peer_addrs`,
  // `dead`, `ready_queue`, `peers_`, and `server_`.
  uint64_t id;
  std::string listening_addr;
  std::map<uint64_t, std::string> peer_addrs;

  std::atomic<bool> dead;
  MessageQueue<ApplyResult> &ready_queue;

  std::unordered_map<uint64_t, RaftServiceStub> peers_;
  std::unique_ptr<Server> server_;

  std::unique_ptr<RaftServiceImpl> service_;

struct LogEntry {
  uint64_t term = 0;
  std::string data;
};

std::vector<LogEntry> log_; 
uint64_t commit_index_ = 0; 
uint64_t last_applied_ = 0; 
std::unordered_map<uint64_t, uint64_t> next_index_;  
std::unordered_map<uint64_t, uint64_t> match_index_; 

// lab3: unused lease (kept to avoid churn in header)
std::atomic<int64_t> lease_expiry_ns_{0};

// lab3 correctness: timestamp of last successful majority ack (ns since epoch).
// Used to step down a partitioned leader so it can't hold client proposals.
std::atomic<int64_t> last_majority_ack_ns_{0};

void send_append_entries_to_peer(uint64_t peer_id);
};
} // namespace rafty

#include "rafty/impl/raft.ipp" // IWYU pragma: keep