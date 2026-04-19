#include <algorithm>
#include <chrono>
#include <cstdint>
#include <format>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include <csignal>

#include "absl/flags/flag.h"
#include "absl/flags/parse.h"

#include "common/logger.hpp"
#include "kv/kv_client.hpp"
#include "toolings/config_gen.hpp"
#include "toolings/test_ctrl.hpp"

static constexpr uint64_t KV_PORT_OFFSET = 1000;
static constexpr uint64_t RAFT_BASE_PORT = 50050;
static constexpr uint64_t NUM_NODES      = 3;
static constexpr int      NUM_OPS        = 1000;

static std::unique_ptr<toolings::RaftTestCtrl> ctrl = nullptr;

void handle_sigint(int) {
  if (ctrl) { ctrl->kill(); ctrl.reset(); }
  std::exit(0);
}

int main(int argc, char **argv) {
  absl::ParseCommandLine(argc, argv);
  rafty::utils::init_logger();

  struct sigaction sa;
  sa.sa_handler = handle_sigint;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = 0;
  sigaction(SIGINT, &sa, nullptr);

  auto insts = toolings::ConfigGen::gen_local_instances(NUM_NODES, RAFT_BASE_PORT);
  std::vector<rafty::Config> configs;
  std::unordered_map<uint64_t, uint64_t> tester_ports;
  uint64_t tport = 55001;
  std::vector<std::string> kv_addrs;

  for (const auto &inst : insts) {
    std::map<uint64_t, std::string> peers;
    for (const auto &peer : insts) {
      if (peer.id != inst.id) peers[peer.id] = peer.external_addr;
    }
    configs.push_back({.id = inst.id, .addr = inst.listening_addr, .peer_addrs = peers});
    tester_ports[inst.id] = tport++;
    kv_addrs.push_back("localhost:" + std::to_string(inst.port + KV_PORT_OFFSET));
  }

  auto logger_name = "latency_bench";
  auto logger = spdlog::get(logger_name);
  if (!logger)
    logger = spdlog::basic_logger_mt(logger_name,
                                     std::format("logs/{}.log", logger_name), true);

  // kv_node is in the same build/app/ directory as this binary
  ctrl = std::make_unique<toolings::RaftTestCtrl>(
      configs, tester_ports, "./kv_node", "0.0.0.0:55000", 0, 0, logger);
  ctrl->register_applier_handler([](testerpb::ApplyResult) {});
  ctrl->run();

  std::this_thread::sleep_for(std::chrono::seconds(2));

  kv::KvClient client(kv_addrs);

  // warm up
  client.put("warmup", "v");

  std::vector<double> latencies;
  latencies.reserve(NUM_OPS);

  for (int i = 0; i < NUM_OPS; i++) {
    auto key = "key_" + std::to_string(i % 100);
    auto val = "val_" + std::to_string(i);

    auto t0 = std::chrono::steady_clock::now();
    client.put(key, val);
    auto t1 = std::chrono::steady_clock::now();

    double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    latencies.push_back(ms);
  }

  std::sort(latencies.begin(), latencies.end());

  double avg = 0;
  for (auto v : latencies) avg += v;
  avg /= latencies.size();

  double p50 = latencies[latencies.size() * 50 / 100];
  double p99 = latencies[latencies.size() * 99 / 100];

  printf("######################################\n");
  printf("#      latAvg       latP50      latP99\n");
  printf("#        (ms)         (ms)        (ms)\n");
  printf("--------------------------------------\n");
  printf("  %10.2f   %10.2f   %10.2f\n", avg, p50, p99);

  ctrl->kill();
  ctrl.reset();
  return 0;
}