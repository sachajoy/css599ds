#pragma once

#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include <grpcpp/grpcpp.h>

#include "common/common.hpp"
#include "common/config.hpp"
#include "common/logger.hpp"

#include "common/utils/net_intercepter.hpp"

#include "rafty/impl/raft_handler.hpp"
#include "toolings/msg_queue.hpp"

#include "raft.grpc.pb.h"

using namespace toolings;

namespace rafty
{
    using RaftServiceStub = std::unique_ptr<raftpb::RaftService::Stub>;
    using grpc::Server;

    enum class States
    {
        Follower,
        Candidate,
        Leader
    };

    class Raft
    {
    public:
        // WARN: do not modify the signature of constructor and destructor
        Raft(const Config &config, MessageQueue<ApplyResult> &ready);
        ~Raft();

        // WARN: do not modify the signature
        // TODO: implement `run`, `propose` and `get_state`
        void run();                                      // lab 1
        State get_state() const;                         // lab 1
        ProposalResult propose(const std::string &data); // lab 2
        ProposalResult propose_sync(const std::string &data);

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
        // WARN: do not modify `mtx`.
        mutable std::mutex mtx; // We will minimize its usage

        // WARN: do not modify `create_context` and `apply`.
        std::unique_ptr<grpc::ClientContext> create_context(uint64_t to) const;
        void apply(const ApplyResult &result);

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
        std::condition_variable commit_cv;

    public:
        std::atomic<States> current_state{States::Follower};
        std::atomic<uint64_t> current_term{0};
        std::atomic<uint64_t> voted_for{0};
        std::atomic<int> votes_received{0};
        int heartbeat_interval_ms = 50;
        std::atomic<bool> is_leader{false};
        std::atomic<bool> received_heartbeat{false};
        std::chrono::steady_clock::time_point last_heartbeat_time;
        std::chrono::milliseconds election_timeout;
        std::chrono::milliseconds get_randomized_election_timeout();

        std::thread raft_thread; // Single background thread
    private:
        std::vector<raftpb::Entry> log;
        std::atomic<int64_t> commit_index{-1};
        std::atomic<int64_t> last_applied{-1};
        std::unordered_map<uint64_t, uint64_t> next_index;
        std::unordered_map<uint64_t, uint64_t> match_index;

        void replicate_logs();
        bool replicate_to_peer(uint64_t peer_id);
        void update_commit_index();
        void apply_committed_entries();
        std::atomic<uint64_t> current_leader_id{0};

        void log_cluster_state(const std::string &event)
        {
            logger->info("=== Cluster State Update: {} ===", event);
            logger->info("Node {} - Term:{}, State:{}, VotedFor:{}, LogSize:{}, Commit:{}, LastApplied:{}",
                         id, current_term.load(),
                         current_state.load() == States::Leader ? "Leader" : (current_state.load() == States::Candidate ? "Candidate" : "Follower"),
                         voted_for.load(), log.size(), commit_index.load(), last_applied.load());
        }

        std::string _get_state () {
            return current_state.load() == States::Leader ? "Leader" : (current_state.load() == States::Candidate ? "Candidate" : "Follower");
        }

    public:
    friend class RaftServiceHandler;
        uint64_t get_current_term() const
        {
            return current_term.load();
        }

        void set_current_term(uint64_t term)
        {
            current_term.store(term);
        }

        uint64_t get_voted_for() const
        {
            return voted_for.load();
        }

        void set_voted_for(uint64_t candidate_id)
        {
            voted_for.store(candidate_id);
        }

        bool get_is_leader() const
        {
            return is_leader.load();
        }

        void set_is_leader(bool leader)
        {
            is_leader.store(leader);
        }

        uint64_t get_id() const
        {
            return id;
        }

        rafty::utils::logger *get_logger() const
        {
            return logger.get();
        }
    };
} // namespace rafty

#include "rafty/impl/raft.ipp"
