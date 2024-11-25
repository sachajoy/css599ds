#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <unordered_map>
#include <vector>
#include <numeric> // For std::accumulate
#include <algorithm>  // For std::sort

#include "absl/flags/flag.h"
#include "absl/flags/parse.h"
#include "spdlog/sinks/basic_file_sink.h"
#include "spdlog/spdlog.h"

#include "common/config.hpp"
#include "toolings/config_gen.hpp"
#include "toolings/test_ctrl.hpp"

constexpr std::string_view node_path = "./node";
constexpr std::string_view ctrl_addr = "0.0.0.0:55000";

ABSL_FLAG(uint64_t, num, 3, "number of nodes to spawn (>= 3)");
ABSL_FLAG(std::string, bin, "./node", "the binary of node app");
ABSL_FLAG(int, verbosity, 1,
          "Verbosity level: 0 (silent), 1 (raft message (file sink only))");
ABSL_FLAG(int, fail_type, 0, "Failure Type: 0 (disonnection), 1 (partition)");

static pid_t pgid = 0;

void signal_handler(int signal) {
  if (signal == SIGINT) {
    std::cout << "Caught SIGINT (Ctrl+C), cleaning up..." << std::endl;
    if (::kill(-pgid, SIGKILL) == 0) {
      // well... dead...
    } else {
      std::perror("Failed to kill process");
      std::exit(1);
    }
    exit(0);
  }
}

/********************* CODES TO FILL IN *********************/
// template <size_t N>
// double compute_avg(const std::array<uint64_t, N>& values) {
//   // todo: implement the function
// }

// template <bool SORTED = false, size_t N>
// double compute_p50(std::array<uint64_t, N>& values) {
//   // todo: implement the function
// }

// template <bool SORTED = false, size_t N>
// double compute_p90(std::array<uint64_t, N>& values) {
//   // todo: implement the function
// }

// template <bool SORTED = false, size_t N>
// double compute_p99(std::array<uint64_t, N>& values) {
//   // todo: implement the function
// }

// void measure_once(toolings::RaftTestCtrl &ctrl) {
//   // todo: implement the function and do the measurement

//   std::string data = "hello, world";
//   ctrl.propose_to_all_sync(data);
// }

template <size_t N>
double compute_avg(const std::array<uint64_t, N>& values) {
  uint64_t sum = std::accumulate(values.begin(), values.end(), uint64_t(0));
  return static_cast<double>(sum) / N;
}

template <bool SORTED = false, size_t N>
double compute_percentile(std::array<uint64_t, N>& values, double percentile) {
  if constexpr (!SORTED) {
    std::sort(values.begin(), values.end());
  }
  size_t index = static_cast<size_t>(percentile * (N - 1));
  return static_cast<double>(values[index]);
}

template <bool SORTED = false, size_t N>
double compute_p50(std::array<uint64_t, N>& values) {
  return compute_percentile<SORTED, N>(values, 0.50);
}

template <bool SORTED = false, size_t N>
double compute_p90(std::array<uint64_t, N>& values) {
  return compute_percentile<SORTED, N>(values, 0.90);
}

template <bool SORTED = false, size_t N>
double compute_p99(std::array<uint64_t, N>& values) {
  return compute_percentile<SORTED, N>(values, 0.99);
}

void measure_once(toolings::RaftTestCtrl &ctrl) {
  constexpr size_t NUM_REQUESTS = 1000;
  std::array<uint64_t, NUM_REQUESTS> latencies;

  for (size_t i = 0; i < NUM_REQUESTS; ++i) {
    std::string data = "hello, world " + std::to_string(i);
    auto start = std::chrono::high_resolution_clock::now();
    ctrl.propose_to_all_sync(data);
    auto end = std::chrono::high_resolution_clock::now();
    auto latency = std::chrono::duration_cast<std::chrono::microseconds>(end - start).count();
    latencies[i] = latency;
  }

  // Compute metrics
  double avg_latency = compute_avg(latencies);
  double p50_latency = compute_p50(latencies);
  double p90_latency = compute_p90(latencies);
  double p99_latency = compute_p99(latencies);

  // Output the results
  std::cout << "-------------------------------" << std::endl;
  std::cout << "Latency Metrics (Microseconds)" << std::endl;
  std::cout << "-------------------------------" << std::endl;
  std::cout << "Average Latency: " << avg_latency << std::endl;
  std::cout << "P50 Latency    : " << p50_latency << std::endl;
  std::cout << "P90 Latency    : " << p90_latency << std::endl;
  std::cout << "P99 Latency    : " << p99_latency << std::endl;
}

/********************* CODES TO FILL IN *********************/


/**
 * @brief Runs the Raft servers and registers an applier handler.
 * 
 * This function registers an applier handler that does nothing when applied.
 * It then runs the Raft test controller and sleeps for 3 seconds.
 * 
 * @param ctrl Reference to the RaftTestCtrl object that controls the Raft test.
 */
void run_raft_servers(toolings::RaftTestCtrl &ctrl) {
  ctrl.register_applier_handler({[](testerpb::ApplyResult _) -> void { /* Do nothing */ }});
  ctrl.run(); 
  std::this_thread::sleep_for(std::chrono::seconds(3));
}


/**
 * @brief Cleans up the Raft servers by terminating them.
 * 
 * This function calls the `kill` method on the provided RaftTestCtrl 
 * object to terminate all the Raft servers managed by the controller.
 * 
 * @param ctrl Reference to a RaftTestCtrl object that manages the Raft servers.
 */
void cleanup_raft_servers(toolings::RaftTestCtrl &ctrl) {
  ctrl.kill();
}

int main(int argc, char **argv) {
  absl::ParseCommandLine(argc, argv);

  auto num = absl::GetFlag(FLAGS_num);
  auto binary_path = absl::GetFlag(FLAGS_bin);
  auto fail_type = absl::GetFlag(FLAGS_fail_type);
  auto verbosity = absl::GetFlag(FLAGS_verbosity);

  pgid = getpid();
  // Register the signal handler for Ctrl+C (SIGINT)
  struct sigaction sigIntHandler;
  sigIntHandler.sa_handler = signal_handler;
  sigemptyset(&sigIntHandler.sa_mask);
  sigIntHandler.sa_flags = 0;
  sigaction(SIGINT, &sigIntHandler, nullptr);

  std::vector<rafty::Config> configs;
  std::unordered_map<uint64_t, uint64_t> node_tester_ports;
  uint64_t tester_port = 55001;

  auto insts = toolings::ConfigGen::gen_local_instances(num, 50050);
  for (const auto &inst : insts) {
    std::map<uint64_t, std::string> peer_addrs;
    for (const auto &peer : insts) {
      if (peer.id == inst.id)
        continue;
      peer_addrs[peer.id] = peer.external_addr;
    }
    rafty::Config config = {
        .id = inst.id, .addr = inst.listening_addr, .peer_addrs = peer_addrs};
    configs.push_back(config);
    node_tester_ports[inst.id] = tester_port;
    tester_port++;
  }

  // logger setup
  auto logger_name = "multinode";
  auto logger = spdlog::get(logger_name);
  if (!logger) {
    // Create the logger if it doesn't exist
    logger = spdlog::basic_logger_mt(
        logger_name, std::format("logs/{}.log", logger_name), true);
  }
  spdlog::flush_every(std::chrono::seconds(3));

  toolings::RaftTestCtrl ctrl(
    configs, node_tester_ports,
    std::string(node_path), std::string(ctrl_addr), fail_type,
    verbosity, logger
  );

  // don't forget to invoke this function to start up the raft servers
  run_raft_servers(ctrl);
  // do the measurement
  measure_once(ctrl);
  // don't forget to invoke this function to clean up the raft servers
  cleanup_raft_servers(ctrl);
  return 0;
}