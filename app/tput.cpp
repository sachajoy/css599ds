#include <algorithm> // For std::sort
#include <array>
#include <cstddef>
#include <cstdint>
#include <fstream> // For file output
#include <iomanip> // For formatted output
#include <iostream> // For std::cout
#include <memory>
#include <numeric> // For std::accumulate
#include <thread>  // For std::thread
#include <unordered_map>
#include <vector>
#include <signal.h> // For signal handling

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
ABSL_FLAG(int, verbosity, 1, "Verbosity level: 0 (silent), 1 (raft message (file sink only))");
ABSL_FLAG(int, fail_type, 0, "Failure Type: 0 (disconnection), 1 (partition)");
// Remove the flag definition for max_client_count
// ABSL_FLAG(size_t, max_client_count, 0, "Maximum number of clients to run the benchmark with");

static pid_t pgid = 0;

void signal_handler(int signal)
{
    if (signal == SIGINT)
    {
        std::cout << "Caught SIGINT (Ctrl+C), cleaning up..." << std::endl;
        if (::kill(-pgid, SIGKILL) == 0)
        {
            // Process group killed successfully
        }
        else
        {
            std::perror("Failed to kill process");
            std::exit(1);
        }
        exit(0);
    }
}

void run_raft_servers(toolings::RaftTestCtrl &ctrl)
{
    ctrl.register_applier_handler({[](testerpb::ApplyResult) -> void { /* Do nothing */ }});
    ctrl.run();
    std::this_thread::sleep_for(std::chrono::seconds(3));
}

void cleanup_raft_servers(toolings::RaftTestCtrl &ctrl)
{
    ctrl.kill();
}

void measure_throughput(toolings::RaftTestCtrl &ctrl, size_t num_clients, std::ofstream &result_file)
{
    constexpr size_t NUM_REQUESTS = 1000;
    std::vector<std::thread> client_threads;
    std::vector<std::array<uint64_t, NUM_REQUESTS>> client_latencies(num_clients);

    for (size_t client_id = 0; client_id < num_clients; ++client_id)
    {
        client_threads.emplace_back([&, client_id]()
                                    {
            for (size_t i = 0; i < NUM_REQUESTS; ++i) {
                std::string data = "hello, world " + std::to_string(client_id) + "_" + std::to_string(i);
                auto start = std::chrono::high_resolution_clock::now();
                ctrl.propose_to_all_sync(data);
                auto end = std::chrono::high_resolution_clock::now();
                auto latency = std::chrono::duration_cast<std::chrono::microseconds>(end - start).count();
                client_latencies[client_id][i] = latency;
            } });
    }

    for (auto &thread : client_threads)
    {
        thread.join();
    }

    std::vector<uint64_t> all_latencies;
    for (const auto &latencies : client_latencies)
    {
        all_latencies.insert(all_latencies.end(), latencies.begin(), latencies.end());
    }

    std::sort(all_latencies.begin(), all_latencies.end());

    double avg_latency = std::accumulate(all_latencies.begin(), all_latencies.end(), uint64_t(0)) / static_cast<double>(all_latencies.size());
    double p50_latency = all_latencies[static_cast<size_t>(all_latencies.size() * 0.50)];
    double p90_latency = all_latencies[static_cast<size_t>(all_latencies.size() * 0.90)];
    double p99_latency = all_latencies[static_cast<size_t>(all_latencies.size() * 0.99)];

    double total_time = all_latencies.back() / 1e6; 
    double throughput = (num_clients * NUM_REQUESTS) / total_time;

    std::ostringstream output_line;
    output_line << std::setw(12) << num_clients
                << std::setw(13) << std::fixed << std::setprecision(2) << avg_latency
                << std::setw(13) << p50_latency
                << std::setw(13) << p90_latency
                << std::setw(13) << p99_latency
                << std::setw(16) << static_cast<int>(throughput);

    std::cout << output_line.str() << std::endl;
    result_file << output_line.str() << std::endl;
}

int main(int argc, char **argv)
{
    // Parse command-line flags and capture positional arguments
    std::vector<char*> positional_args = absl::ParseCommandLine(argc, argv);

    auto num = absl::GetFlag(FLAGS_num);
    auto binary_path = absl::GetFlag(FLAGS_bin);
    auto fail_type = absl::GetFlag(FLAGS_fail_type);
    auto verbosity = absl::GetFlag(FLAGS_verbosity);

    // Default max_client_count
    size_t max_client_count = 0;

    // Check if a positional argument is provided for max_client_count
    if (positional_args.size() > 1)
    {
        // Convert positional argument to size_t
        try
        {
            max_client_count = std::stoul(positional_args[1]);
        }
        catch (const std::exception &e)
        {
            std::cerr << "Invalid max_client_count value: " << positional_args[1] << std::endl;
            return 1;
        }
    }
    else
    {
        // Set default max client count to 3 if not provided
        max_client_count = 3;
    }

    pgid = getpid();
    struct sigaction sigIntHandler;
    sigIntHandler.sa_handler = signal_handler;
    sigemptyset(&sigIntHandler.sa_mask);
    sigIntHandler.sa_flags = 0;
    sigaction(SIGINT, &sigIntHandler, nullptr);

    std::vector<rafty::Config> configs;
    std::unordered_map<uint64_t, uint64_t> node_tester_ports;
    uint64_t tester_port = 55001;

    auto insts = toolings::ConfigGen::gen_local_instances(num, 50050);
    for (const auto &inst : insts)
    {
        std::map<uint64_t, std::string> peer_addrs;
        for (const auto &peer : insts)
        {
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

    auto logger_name = "multinode";
    auto logger = spdlog::get(logger_name);
    if (!logger)
    {
        logger = spdlog::basic_logger_mt(
            logger_name, fmt::format("logs/{}.log", logger_name), true);
    }
    spdlog::flush_every(std::chrono::seconds(3));

    std::ofstream result_file("result.txt");

    // Print headers once before the loop to both terminal and file
    std::string header = "##################################################################################\n"
                         "# clientCount      latAvg       latP50       latP90       latP99        throughput\n"
                         "#                    (ms)         (ms)         (ms)         (ms)         (ops/sec)\n"
                         "----------------------------------------------------------------------------------";
    std::cout << header << std::endl;
    result_file << header << std::endl;

    // Adjust the loop to match the sample output client counts (1 and 2)
    for (size_t client_count = 1; client_count <= max_client_count; client_count *= 2)
    {
        toolings::RaftTestCtrl ctrl(
            configs, node_tester_ports,
            std::string(node_path), std::string(ctrl_addr), fail_type,
            verbosity, logger);

        run_raft_servers(ctrl);
        measure_throughput(ctrl, client_count, result_file);
        cleanup_raft_servers(ctrl);
    }

    result_file.close();
    return 0;
}
