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
  // TODO: implement `run`, `propose` and `get_state`
  void run(); /* lab 1 */
  ProposalResult propose(const std::string &data); /* lab 2 */
  State get_state() const; /* lab 1 */

  // lab3: sync propose
  ProposalResult propose_sync(const std::string &data);

  // lab3 perf: returns true iff we are currently leader AND our last
  // majority ack is within 250ms (< min election timeout of 300ms).
  // Safe for local reads: no new leader can commit entries while the lease holds.
  // Lock-free: uses atomic is_leader_ and ready_for_lease_reads_ so Gets
  // never contend on raft.mtx.
  bool lease_read_ok() const {
    if (!is_leader_.load(std::memory_order_acquire)) return false;
    if (!ready_for_lease_reads_.load(std::memory_order_acquire)) return false;
    auto now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
    int64_t last_ack = last_majority_ack_ns_.load(std::memory_order_acquire);
    return last_ack > 0 && (now_ns - last_ack) < 250'000'000LL;
  }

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

  // lab3 perf: per-peer persistent replication thread driven by a CV.
  struct PeerReplicator {
    std::thread             thread;
    std::mutex              mu;
    std::condition_variable cv;
    bool                    has_work{false};
  };
  std::unordered_map<uint64_t, std::unique_ptr<PeerReplicator>> replicators_;
  void replication_loop(uint64_t peer_id);
  void wake_all_replicators();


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

// lab3: ns-timestamp of last successful majority ack. Used by the main
// loop to detect partition: if a leader hasn't heard from majority in
// >200ms, step down so clients rotate to the real leader.
std::atomic<int64_t> last_majority_ack_ns_{0};

// Atomics kept in sync with role, used by lease_read_ok() without mtx.
std::atomic<bool> is_leader_{false};
// True once we've committed at least one entry in the current term
// (after the no-op we push on leader election). Required for safe
// lease reads: until the no-op commits, committed entries from prior
// terms may not yet be applied to the KV store.
std::atomic<bool> ready_for_lease_reads_{false};

void send_append_entries_to_peer(uint64_t peer_id);
};
} // namespace rafty

#include "rafty/impl/raft.ipp" // IWYU pragma: keep