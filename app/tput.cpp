#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <format>
#include <fstream>
#include <future>
#include <memory>
#include <random>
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
static constexpr int      OPS_PER_CLIENT = 1000;
static constexpr int      KEYSPACE       = 1000;

static std::pair<std::unique_ptr<toolings::RaftTestCtrl>, std::vector<std::string>>
make_cluster(std::shared_ptr<spdlog::logger> logger) {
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

  // kv_node is in the same build/app/ directory as this binary
  auto c = std::make_unique<toolings::RaftTestCtrl>(
      configs, tester_ports, "./kv_node", "0.0.0.0:55000", 0, 0, logger);
  c->register_applier_handler([](testerpb::ApplyResult) {});
  c->run();
  std::this_thread::sleep_for(std::chrono::seconds(2));
  return {std::move(c), kv_addrs};
}

static void populate(const std::vector<std::string> &kv_addrs) {
  kv::KvClient client(kv_addrs);
  for (int i = 1; i <= KEYSPACE; i++) {
    client.put("key_" + std::to_string(i), "init");
  }
}

struct RoundStats {
  double avg_ms;
  double p50_ms;
  double p90_ms;
  double p99_ms;
  double tput_ops;
};

static RoundStats run_round(int num_clients, int put_ratio,
                             const std::vector<std::string> &kv_addrs) {
  std::vector<std::future<std::vector<double>>> futs;

  auto t_start = std::chrono::steady_clock::now();

  for (int c = 0; c < num_clients; c++) {
    futs.push_back(std::async(std::launch::async,
        [&kv_addrs, put_ratio]() -> std::vector<double> {
          kv::KvClient client(kv_addrs);
          std::mt19937 rng(std::random_device{}());
          std::uniform_int_distribution<int> key_dist(1, KEYSPACE);
          std::uniform_int_distribution<int> op_dist(0, 99);

          std::vector<double> lats;
          lats.reserve(OPS_PER_CLIENT);

          for (int i = 0; i < OPS_PER_CLIENT; i++) {
            auto key = "key_" + std::to_string(key_dist(rng));
            auto t0 = std::chrono::steady_clock::now();
            if (op_dist(rng) < put_ratio) {
              client.put(key, "v");
            } else {
              client.get(key);
            }
            auto t1 = std::chrono::steady_clock::now();
            lats.push_back(
                std::chrono::duration<double, std::milli>(t1 - t0).count());
          }
          return lats;
        }));
  }

  std::vector<double> all_lats;
  for (auto &f : futs) {
    auto v = f.get();
    all_lats.insert(all_lats.end(), v.begin(), v.end());
  }

  auto t_end = std::chrono::steady_clock::now();
  double elapsed_s = std::chrono::duration<double>(t_end - t_start).count();

  std::sort(all_lats.begin(), all_lats.end());

  double avg = 0;
  for (auto v : all_lats) avg += v;
  avg /= all_lats.size();

  double p50  = all_lats[all_lats.size() * 50 / 100];
  double p90  = all_lats[all_lats.size() * 90 / 100];
  double p99  = all_lats[all_lats.size() * 99 / 100];
  double tput = (double)all_lats.size() / elapsed_s;

  return {avg, p50, p90, p99, tput};
}

int main(int argc, char **argv) {
  // Usage: ./tput <MaxClientCount> <PutRatio>
  absl::ParseCommandLine(argc, argv);

  if (argc < 3) {
    fprintf(stderr, "Usage: %s <MaxClientCount> <PutRatio>\n", argv[0]);
    return 1;
  }

  int max_clients = std::atoi(argv[1]);
  int put_ratio   = std::atoi(argv[2]);

  if (max_clients <= 0 || put_ratio < 0 || put_ratio > 100) {
    fprintf(stderr, "MaxClientCount must be > 0 and PutRatio must be 0-100\n");
    return 1;
  }

  rafty::utils::init_logger();

  auto logger_name = "tput_bench";
  auto logger = spdlog::get(logger_name);
  if (!logger)
    logger = spdlog::basic_logger_mt(logger_name,
                                     std::format("logs/{}.log", logger_name), true);

  std::ofstream out("result.txt");
  const char *header =
    "##################################################################################\n"
    "# clientCount      latAvg       latP50       latP90       latP99        throughput\n"
    "#                    (ms)         (ms)         (ms)         (ms)         (ops/sec)\n"
    "----------------------------------------------------------------------------------\n";

  out   << header;
  printf("%s", header);

  for (int n = 1; n <= max_clients; n *= 2) {
    auto [ctrl, kv_addrs] = make_cluster(logger);
    populate(kv_addrs);

    auto stats = run_round(n, put_ratio, kv_addrs);

    std::string line = std::format(
        "{:>12}   {:>10.2f}   {:>10.2f}   {:>10.2f}   {:>10.2f}   {:>12.0f}\n",
        n, stats.avg_ms, stats.p50_ms, stats.p90_ms, stats.p99_ms, stats.tput_ops);

    out << line;
    out.flush();
    printf("%s", line.c_str());

    ctrl->kill();
    ctrl.reset();

    std::this_thread::sleep_for(std::chrono::milliseconds(500));
  }

  out.close();
  printf("Results written to result.txt\n");
  return 0;
}