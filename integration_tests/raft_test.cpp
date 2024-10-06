#include <chrono>
#include <gtest/gtest.h>

#include "absl/flags/flag.h"
#include "absl/flags/parse.h"

#include "common/logger.hpp"
#include "common/utils/net_intercepter.hpp"

#include "spdlog/sinks/basic_file_sink.h"
#include "spdlog/sinks/stdout_sinks.h"
#include "spdlog/spdlog.h"

#include "toolings/config_gen.hpp"
#include "toolings/test_config.hpp"

using namespace toolings;

// ABSL_FLAG(bool, verbose, false, "if enable default logging");
ABSL_FLAG(int, verbosity, 0,
          "Verbosity level: 0 (silent), 1 (display tester message), 2 (display "
          "tester + raft message (file sink only)), 3 (all message, file sink "
          "+ console sink)");

static constexpr std::chrono::milliseconds TIMEOUT(1000);
static constexpr const char* tester_logger_name = "tester";

static void DisableConsoleLogging(spdlog::logger &logger,
                                  bool disable_file_sink = false) {
  // disable console logging
  // file sink won't be affected
  for (auto &sink : logger.sinks()) {
    if (auto console_sink =
            std::dynamic_pointer_cast<spdlog::sinks::stdout_sink_mt>(sink)) {
      console_sink->set_level(spdlog::level::off);
    } else if (auto console_sink = std::dynamic_pointer_cast<
                   spdlog::sinks::stdout_color_sink_mt>(sink)) {
      console_sink->set_level(spdlog::level::off);
    } else if (auto file_sink =
                   std::dynamic_pointer_cast<spdlog::sinks::basic_file_sink_mt>(
                       sink)) {
      if (disable_file_sink)
        file_sink->set_level(spdlog::level::off);
    }
  }
}

static std::shared_ptr<spdlog::logger>
get_or_create_logger(const std::string &logger_name) {
  // Try to get an existing logger
  auto logger = spdlog::get(logger_name);
  // If the logger doesn't exist, create it
  if (!logger) {
    logger = spdlog::stdout_color_mt(logger_name);
  }
  return logger;
}

static std::shared_ptr<spdlog::logger> logger =
    get_or_create_logger(tester_logger_name);

class RaftTest : public ::testing::Test {
protected:
  void SetUp() override {
    int verbosity = absl::GetFlag(FLAGS_verbosity);
    // [[maybe_unused]] auto _ = &rafty::utils::logger::get_instance();
    // if (verbosity < 3) {
    //     DisableConsoleLogging(*spdlog::get("rafty"), false);
    // }
    // if (verbosity < 2) {
    //     DisableConsoleLogging(*spdlog::get("rafty"), true);
    // }
    if (verbosity < 1)
      DisableConsoleLogging(*spdlog::get("tester"));
    this->verbosity = std::max(1, verbosity);
  }

  void TearDown() override {
    // Optionally re-enable if needed
  }

  int verbosity = 0;
};

TEST_F(RaftTest, InitialElectionA) {
  auto local_confs = ConfigGen::gen_local_instances(3, 50051);
  auto r_confs = ConfigGen::gen_raft_configs(local_confs);

  TestConfig cfg(r_confs, verbosity - 1);

  cfg.begin("InitialElectionA");

  // is a leader elected?
  cfg.check_one_leader();
  logger->info("waiting for initial election to finish");

  std::this_thread::sleep_for(std::chrono::milliseconds(350));
  auto term1 = cfg.check_terms();

  ASSERT_TRUE(term1.has_value()) << "Failed to get terms after first election";
  ASSERT_TRUE(term1.value() >= 1)
      << "term is " << term1.value() << ", but should be at least 1";

  // does the leader+term stay the same if there is no network failure?
  logger->info("start to waiting for a while... no network failure - leader "
               "and term should stay the same");
  std::this_thread::sleep_for(2 * TIMEOUT);
  auto term2 = cfg.check_terms();
  ASSERT_TRUE(term2.has_value()) << "Failed to get terms after second election";
  if (term2.value() != term1.value()) {
    GTEST_LOG_(WARNING) << "warning: term changed from " << term1.value()
                        << " to " << term2.value()
                        << ". Potential unstable election.";
  }
  cfg.check_one_leader();
}

TEST_F(RaftTest, ReElectionA) {
  auto servers = 3;
  auto local_confs = toolings::ConfigGen::gen_local_instances(servers, 50051);
  auto r_confs = toolings::ConfigGen::gen_raft_configs(local_confs);

  toolings::TestConfig cfg(r_confs, verbosity - 1);

  cfg.begin("ReElectionA");

  auto leader1 = cfg.check_one_leader();
  EXPECT_TRUE(leader1.has_value()) << "No leader found!";

  logger->info("Disconnect leader - force reelection");
  cfg.disconnect(*leader1);
  cfg.check_one_leader();
  logger->info("Disconnect leader finished - should done election.");

  logger->info("Reconnect leader - should have no reelection");
  cfg.reconnect(*leader1);
  auto leader2 = cfg.check_one_leader();
  EXPECT_TRUE(leader2.has_value()) << "No leader found!";
  logger->info("Reconnect leader finished - should have no election.");

  logger->info("Disconnect two servers - should have no leader.");
  cfg.disconnect((*leader2 + 1) % servers);
  cfg.disconnect(*leader2);
  std::this_thread::sleep_for(2 * TIMEOUT);
  cfg.check_no_leader();
  logger->info("Disconnect two servers finished - should have no leader.");

  logger->info("Reconnect two servers - should trigger one election.");
  cfg.reconnect((*leader2 + 1) % servers);
  cfg.check_one_leader();
  logger->info("Reconnect two servers finished - should trigger one election.");

  cfg.reconnect(*leader2);
  cfg.check_one_leader();
}

int main(int argc, char **argv) {
  ::testing::InitGoogleTest(&argc, argv);
  absl::ParseCommandLine(argc, argv);

  return RUN_ALL_TESTS();
}
