#pragma once

#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include <grpcpp/grpcpp.h>

#include "common/common.hpp"
#include "common/config.hpp"
#include "common/logger.hpp"

#include "common/utils/net_intercepter.hpp"

#include "toolings/msg_queue.hpp"
#include "rafty/impl/raft_handler.hpp"

#include "raft.grpc.pb.h" // it will pick up correct header
                          // when you generate the grpc proto files

using namespace toolings;

namespace rafty {
using RaftServiceStub = std::unique_ptr<raftpb::RaftService::Stub>;
using grpc::Server;

enum class States {
  Follower,
  Candidate,
  Leader
};


class Raft {
public:
  // WARN: do not modify the signature of constructor and destructor
  Raft(const Config &config, MessageQueue<ApplyResult> &ready);
  ~Raft();

  // WARN: do not modify the signature
  // TODO: implement `run`, `propose` and `get_state`
  void run();                                      // lab 1
  State get_state() const;                         // lab 1
  ProposalResult propose(const std::string &data); // lab 2


  void send_heartbeats();
  void become_candidate();
  void become_leader();

  // WARN: do not modify the signature of
  // `start_server`, `stop_server`, `connect_peers`,
  // `is_dead`, and `kill`.
  void start_server();
  void stop_server();
  void connect_peers();
  bool is_dead() const;
  void kill();

private:
  // WARN: do not modify `create_context` and `apply`.

  // invoke `create_context` when creating context for rpc call.
  // args: the id of which raft instance the RPC will go to.
  std::unique_ptr<grpc::ClientContext> create_context(uint64_t to) const;

  // invoke `apply` when the command/proposal is ready to apply.
  void apply(const ApplyResult &result);

protected:
  // WARN: do not modify `mtx`.
  mutable std::mutex mtx;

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
  std::shared_ptr<RaftServiceHandler> raft_service_;

  // logger is available for you to logging information.
  std::unique_ptr<rafty::utils::logger> logger;

  States current_state = States::Follower;
  uint64_t current_term = 0;
  uint64_t voted_for = 0;
  int votes_received = 0;
  int election_timeout_ms = 150;
  int heartbeat_interval_ms = 50;
  std::atomic<bool> is_leader = false;
  std::atomic<bool> received_heartbeat;
  std::chrono::steady_clock::time_point last_heartbeat_time = std::chrono::steady_clock::now();
  std::chrono::milliseconds election_timeout;
  std::chrono::milliseconds get_randomized_election_timeout();
  std::thread heartbeat_thread;

public:
  uint64_t get_current_term() const {
    std::lock_guard<std::mutex> lock(mtx);
    return current_term;
  }

  void set_current_term(uint64_t term) {
    std::lock_guard<std::mutex> lock(mtx);
    current_term = term;
  }

  uint64_t get_voted_for() const {
    std::lock_guard<std::mutex> lock(mtx);
    return voted_for;
  }

  void set_voted_for(uint64_t candidate_id) {
    std::lock_guard<std::mutex> lock(mtx);
    voted_for = candidate_id;
  }

  std::mutex& get_mutex() const {
    return mtx;
  }

  bool get_is_leader() const {
    std::lock_guard<std::mutex> lock(mtx);
    return is_leader;
  }

  void set_is_leader(bool leader) {
    std::lock_guard<std::mutex> lock(mtx);
    is_leader = leader;
  }

  bool get_received_heartbeat() const {
    std::lock_guard<std::mutex> lock(mtx);
    return received_heartbeat;
  }

  void set_received_heartbeat(bool value) {
    std::lock_guard<std::mutex> lock(mtx);
    received_heartbeat = value;
  }

  std::chrono::steady_clock::time_point get_last_heartbeat_time() const {
    std::lock_guard<std::mutex> lock(mtx);
    return last_heartbeat_time;
  }

  void set_last_heartbeat_time(std::chrono::steady_clock::time_point time) {
    std::lock_guard<std::mutex> lock(mtx);
    last_heartbeat_time = time;
  }

  uint64_t get_id() const {
    return id;
  }

  uint64_t get_last_log_index() const {
        // TODO: implement actual log index retrieval
        return 0; // Placeholder value
    }

    uint64_t get_last_log_term() const {
        // TODO: implement actual log term retrieval
        return 0; // Placeholder value
    }

  rafty::utils::logger* get_logger() const {
    return logger.get();
  }
    
};
} // namespace rafty

#include "rafty/impl/raft.ipp"
