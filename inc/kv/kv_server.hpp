#pragma once

#include <cstdint>
#include <future>
#include <mutex>
#include <string>
#include <unordered_map>

#include <grpcpp/grpcpp.h>

#include "common/common.hpp"
#include "kv.grpc.pb.h"
#include "rafty/raft.hpp"

namespace kv {

class KvServer : public kvpb::KvService::Service {
public:
  explicit KvServer(rafty::Raft &raft) : raft_(raft) {}

  ~KvServer() = default;

  // -----------------------------------------------------------------
  // on_apply is called by the node wrapper each time Raft commits a
  // log entry. The ApplyResult contains the index and data of the
  // committed entry (the same string you passed to raft_.propose()).
  //
  // You should:
  //   1. Deserialize the operation from result.data
  //   2. Apply it to your in-memory key/value map
  //   3. Handle RIFL duplicate detection
  //   4. Notify the waiting RPC handler that its operation has committed
  // -----------------------------------------------------------------
  void on_apply(const rafty::ApplyResult &result) {
    if (!result.valid) return;
    if (result.data.empty()) return; // no-op entry from leader election

    Op op;
    try {
      op = deserialize(result.data);
    } catch (...) {
      return;
    }

    std::string value_result;
    kvpb::KvStatus status = kvpb::KV_SUCCESS;

    {
      std::lock_guard<std::mutex> lk(store_mtx_);

      // check if we already applied this request (RIFL duplicate detection)
      auto it = client_cache_.find(op.client_id);
      if (it != client_cache_.end() && it->second.seq_num == op.seq_num) {
        value_result = it->second.value;
        status = it->second.status;
      } else {
        switch (op.type) {
          case OP_PUT:
            store_[op.key] = op.value;
            break;
          case OP_GET: {
            auto kit = store_.find(op.key);
            value_result = (kit != store_.end()) ? kit->second : "";
            break;
          }
          case OP_APPEND:
            store_[op.key] += op.value;
            break;
          default:
            status = kvpb::KV_TIMEOUT;
            break;
        }
        client_cache_[op.client_id] = {op.seq_num, value_result, status};
      }
    }

    // notify the RPC handler waiting on this log index
    {
      std::lock_guard<std::mutex> lk(pending_mtx_);
      auto pit = pending_.find(result.index);
      if (pit != pending_.end()) {
        pit->second.set_value({value_result, status, op.client_id, op.seq_num});
        pending_.erase(pit);
      }
    }
  }

  grpc::Status Put(grpc::ServerContext *context,
                   const kvpb::PutRequest *request,
                   kvpb::KvResponse *response) override {
    (void)context;

    // return cached result if this request was already applied
    {
      std::lock_guard<std::mutex> lk(store_mtx_);
      auto it = client_cache_.find(request->client_id());
      if (it != client_cache_.end() && it->second.seq_num == request->seq_num()) {
        response->set_status(it->second.status);
        return grpc::Status::OK;
      }
    }

    std::string unused;
    response->set_status(propose_and_wait(
        serialize(OP_PUT, request->client_id(), request->seq_num(),
                  request->key(), request->value()),
        request->client_id(), request->seq_num(), unused));
    return grpc::Status::OK;
  }

  grpc::Status Get(grpc::ServerContext *context,
                   const kvpb::GetRequest *request,
                   kvpb::GetResponse *response) override {
    (void)context;

    // RIFL cache check
    {
      std::lock_guard<std::mutex> lk(store_mtx_);
      auto it = client_cache_.find(request->client_id());
      if (it != client_cache_.end() && it->second.seq_num == request->seq_num()) {
        response->set_status(it->second.status);
        response->set_value(it->second.value);
        return grpc::Status::OK;
      }
    }

    // Lease read: leader + fresh majority ack (<250ms) → serve locally.
    // Safety: 250ms lease < 300ms min election timeout, so no new leader
    // can have been elected and committed new entries during the lease window.
    if (raft_.lease_read_ok()) {
      std::lock_guard<std::mutex> lk(store_mtx_);
      // re-check cache under lock (another thread may have populated it)
      auto it = client_cache_.find(request->client_id());
      if (it != client_cache_.end() && it->second.seq_num == request->seq_num()) {
        response->set_status(it->second.status);
        response->set_value(it->second.value);
        return grpc::Status::OK;
      }
      auto kit = store_.find(request->key());
      std::string value = (kit != store_.end()) ? kit->second : "";
      client_cache_[request->client_id()] = {request->seq_num(), value, kvpb::KV_SUCCESS};
      response->set_status(kvpb::KV_SUCCESS);
      response->set_value(value);
      return grpc::Status::OK;
    }

    std::string value;
    auto s = propose_and_wait(
        serialize(OP_GET, request->client_id(), request->seq_num(),
                  request->key(), ""),
        request->client_id(), request->seq_num(), value);
    response->set_status(s);
    if (s == kvpb::KV_SUCCESS)
      response->set_value(value);
    return grpc::Status::OK;
  }

  grpc::Status Append(grpc::ServerContext *context,
                      const kvpb::AppendRequest *request,
                      kvpb::KvResponse *response) override {
    (void)context;

    {
      std::lock_guard<std::mutex> lk(store_mtx_);
      auto it = client_cache_.find(request->client_id());
      if (it != client_cache_.end() && it->second.seq_num == request->seq_num()) {
        response->set_status(it->second.status);
        return grpc::Status::OK;
      }
    }

    std::string unused;
    response->set_status(propose_and_wait(
        serialize(OP_APPEND, request->client_id(), request->seq_num(),
                  request->key(), request->value()),
        request->client_id(), request->seq_num(), unused));
    return grpc::Status::OK;
  }

private:
  // op type chars used in serialization
  static constexpr char OP_PUT    = 'P';
  static constexpr char OP_GET    = 'G';
  static constexpr char OP_APPEND = 'A';
  static constexpr char SEP       = '\x01';

  struct Op {
    char type{};
    uint64_t client_id{};
    uint64_t seq_num{};
    std::string key;
    std::string value;
  };

  // serialize op into a string to pass to raft_.propose()
  // format: type|client_id|seq_num|key_len|key|val_len|val
  // using length-prefixed key/val so they can contain any bytes
  static std::string serialize(char type, uint64_t client_id, uint64_t seq_num,
                                const std::string &key, const std::string &val) {
    std::string s;
    s += type; s += SEP;
    s += std::to_string(client_id); s += SEP;
    s += std::to_string(seq_num); s += SEP;
    s += std::to_string(key.size()); s += SEP;
    s += key; s += SEP;
    s += std::to_string(val.size()); s += SEP;
    s += val;
    return s;
  }

  static Op deserialize(const std::string &data) {
    Op op;
    size_t pos = 0;

    op.type = data[pos++];
    pos++; // skip SEP

    auto next_u64 = [&]() -> uint64_t {
      size_t end = data.find(SEP, pos);
      uint64_t v = std::stoull(data.substr(pos, end - pos));
      pos = end + 1;
      return v;
    };

    op.client_id = next_u64();
    op.seq_num = next_u64();

    size_t klen = (size_t)next_u64();
    op.key = data.substr(pos, klen);
    pos += klen + 1;

    size_t vlen = (size_t)next_u64();
    op.value = data.substr(pos, vlen);

    return op;
  }

  // result passed from on_apply() to the waiting RPC handler
  struct ApplyOutcome {
    std::string value;
    kvpb::KvStatus status{kvpb::KV_SUCCESS};
    uint64_t client_id{0};
    uint64_t seq_num{0};
  };

  // per-client RIFL cache entry
  struct CachedResult {
    uint64_t seq_num{0};
    std::string value;
    kvpb::KvStatus status{kvpb::KV_SUCCESS};
  };

  kvpb::KvStatus propose_and_wait(const std::string &data,
                                   uint64_t client_id, uint64_t seq_num,
                                   std::string &out_value) {
    auto proposal = raft_.propose(data);
    if (!proposal.is_leader)
      return kvpb::KV_NOTLEADER;

    std::promise<ApplyOutcome> p;
    auto fut = p.get_future();
    {
      std::lock_guard<std::mutex> lk(pending_mtx_);
      pending_.emplace(proposal.index, std::move(p));
    }

    if (fut.wait_for(std::chrono::seconds(2)) == std::future_status::timeout) {
      std::lock_guard<std::mutex> lk(pending_mtx_);
      pending_.erase(proposal.index);
      return kvpb::KV_TIMEOUT;
    }

    auto outcome = fut.get();

    // if this slot was taken by a different entry (leadership changed), retry
    if (outcome.client_id != client_id || outcome.seq_num != seq_num)
      return kvpb::KV_TIMEOUT;

    out_value = outcome.value;
    return outcome.status;
  }

  // TODO (lab 3): add your state here. Consider:
  //
  // - std::unordered_map<std::string, std::string> store_;
  //       The in-memory key/value map.
  //
  // - RIFL tables: track (client_id -> highest seq_num) and cache the
  //   response for the last operation per client, so that duplicate
  //   requests return the cached result instead of re-executing.
  //
  // - A notification mechanism (e.g., std::condition_variable or
  //   std::promise/std::future per pending request) so that RPC handler
  //   threads can wait for their specific log entry to be committed
  //   and applied via on_apply().
  //
  // - std::mutex for protecting shared state.

  rafty::Raft &raft_;

  std::mutex store_mtx_;
  std::unordered_map<std::string, std::string> store_;
  std::unordered_map<uint64_t, CachedResult> client_cache_;

  std::mutex pending_mtx_;
  std::unordered_map<uint64_t, std::promise<ApplyOutcome>> pending_;
};

} // namespace kv