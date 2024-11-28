#include <iostream>
#include <memory>

#include "common/utils/rand_gen.hpp"
#include "rafty/impl/raft_handler.hpp"
#include "rafty/raft.hpp"

using rafty::State;

namespace rafty
{

    Raft::Raft(const Config &config, MessageQueue<ApplyResult> &ready)
        : id(config.id),
          listening_addr(config.addr),
          peer_addrs(config.peer_addrs),
          dead(false),
          ready_queue(ready),
          logger(utils::logger::get_logger(id)),
          election_timeout(get_randomized_election_timeout())
    {
        // Initialize indices starting from 0 (dummy entry at index 0)
        commit_index.store(0);
        last_applied.store(0);
        current_leader_id.store(0);

        // Initialize the log with a dummy entry at index 0
        raftpb::Entry dummy_entry;
        dummy_entry.set_term(0);
        log.push_back(dummy_entry);

        last_heartbeat_time = std::chrono::steady_clock::now();
    }

    Raft::~Raft()
    {
        this->kill();
        this->stop_server();
        if (raft_thread.joinable())
        {
            raft_thread.join();
        }
    }

    std::chrono::milliseconds Raft::get_randomized_election_timeout()
    {
        static std::random_device rd;
        static std::mt19937 gen(rd());
        std::uniform_int_distribution<int> dis(150, 300); // Adjusted timeout range
        return std::chrono::milliseconds(dis(gen));
    }

    void Raft::run()
    {
        start_server();
        connect_peers();

        raft_thread = std::thread([this]()
                                  {
        while (!this->is_dead()) {
            auto now = std::chrono::steady_clock::now();

            bool is_leader = (current_state.load() == States::Leader);
            bool should_start_election = false;
            bool should_send_heartbeat = false;

            {
                std::lock_guard<std::mutex> lock(mtx);

                if (!is_leader && now - last_heartbeat_time >= election_timeout) {
                    should_start_election = true;
                }

                if (is_leader && now - last_heartbeat_time >= std::chrono::milliseconds(heartbeat_interval_ms)) {
                    should_send_heartbeat = true;
                    last_heartbeat_time = now; // Update inside the lock
                }
            }

            if (should_start_election) {
                become_candidate();
            }

            if (should_send_heartbeat) {
                send_heartbeats();
            }

            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        } });
    }

    State Raft::get_state() const
    {
        State state;
        state.term = current_term.load();
        state.is_leader = (current_state.load() == States::Leader);
        return state;
    }

    ProposalResult Raft::propose(const std::string &data)
    {
        ProposalResult result;
        result.term = current_term.load();
        result.is_leader = (current_state.load() == States::Leader);

        if (!result.is_leader)
        {
            logger->info("Node {} rejecting proposal: not leader (term {})",
                         id, current_term.load());
            return result;
        }

        raftpb::Entry entry;
        entry.set_term(current_term.load());
        entry.set_command(data);

        {
            std::lock_guard<std::mutex> lock(mtx);

            // Append the new entry to the log
            log.push_back(entry);
            result.index = log.size() - 1; // Indexing starts from 1

            logger->info("Leader {} adding entry at index {}", id, result.index);
            match_index[id] = result.index;
        }

        // Immediately send AppendEntries to replicate the new entry
        send_heartbeats();

        return result;
    }

    ProposalResult Raft::propose_sync(const std::string &data)
{
    ProposalResult result;
    result.term = current_term.load();
    result.is_leader = (current_state.load() == States::Leader);

    if (!result.is_leader)
    {
        logger->info("Node {} rejecting proposal: not leader (term {})",
                     id, current_term.load());
        result.success = false;
        return result;
    }

    uint64_t entry_index;

    {
        std::lock_guard<std::mutex> lock(mtx);

        raftpb::Entry entry;
        entry.set_term(current_term.load());
        entry.set_command(data);

        // Append the new entry to the log
        log.push_back(entry);
        entry_index = log.size() - 1; // Indexing starts from 1
        result.index = entry_index;

        logger->info("Leader {} adding entry at index {}", id, entry_index);
        match_index[id] = entry_index;
    }

    // Immediately send AppendEntries to replicate the new entry
    send_heartbeats();

    {
        std::unique_lock<std::mutex> lock(mtx);
        commit_cv.wait(lock, [this, entry_index]()
        {
            return commit_index.load() >= entry_index || !this->is_leader.load();
        });
    }

    // Check if the entry was committed
    if (commit_index.load() >= entry_index)
    {
        result.success = true;
    }
    else
    {
        result.success = false;
    }

    return result;
}

    void Raft::become_candidate()
    {
        {
            std::lock_guard<std::mutex> lock(mtx);

            // Don't start election if we recently heard from a leader
            auto now = std::chrono::steady_clock::now();
            if (now - last_heartbeat_time < election_timeout)
            {
                return;
            }

            current_term.fetch_add(1);
            current_state.store(States::Candidate);
            voted_for.store(id);
            votes_received.store(1);
            current_leader_id.store(0);
        }

        uint64_t my_term = current_term.load();
        logger->info("Node {} starting election for term {}", id, my_term);

        // Request votes from all peers
        for (const auto &peer : peers_)
        {
            if (peer.first == id)
                continue;

            auto context = create_context(peer.first);
            raftpb::RequestVoteRequest request;
            request.set_term(my_term);
            request.set_candidateid(id);
            request.set_lastlogindex(log.size() - 1);   // Updated indexing
            request.set_lastlogterm(log.back().term()); // Updated indexing

            raftpb::RequestVoteReply reply;
            auto status = peers_[peer.first]->RequestVote(&*context, request, &reply);

            if (!status.ok())
            {
                logger->info("Failed to get vote from {}", peer.first);
                continue;
            }

            if (reply.term() > my_term)
            {
                std::lock_guard<std::mutex> lock(mtx);
                logger->info("Node {} stepping down - higher term {} from {}",
                             id, reply.term(), peer.first);
                current_term.store(reply.term());
                current_state.store(States::Follower);
                voted_for.store(0);
                is_leader.store(false);
                current_leader_id.store(0);
                return;
            }

            if (current_state.load() != States::Candidate ||
                current_term.load() != my_term)
            {
                return; // State changed while waiting for reply
            }

            if (reply.votegranted())
            {
                int votes = votes_received.fetch_add(1) + 1;
                logger->info("Node {} got vote from {} ({} votes)",
                             id, peer.first, votes);
                if (votes > peers_.size() / 2)
                {
                    become_leader();
                    return;
                }
            }
        }
    }

    void Raft::become_leader()
    {
        {
            std::lock_guard<std::mutex> lock(mtx);
            if (current_state.load() != States::Candidate)
            {
                return; // Only candidates can become leaders
            }

            current_state.store(States::Leader);
            is_leader.store(true);
            // Do not reset voted_for here
            current_leader_id.store(id);

            // Initialize nextIndex and matchIndex
            uint64_t last_log_index = log.size() - 1; // Updated indexing
            for (const auto &peer : peers_)
            {
                next_index[peer.first] = last_log_index + 1;
                match_index[peer.first] = 0;
            }
            next_index[id] = last_log_index + 1;
            match_index[id] = last_log_index;
        }

        logger->info("Node {} became leader for term {}", id, current_term.load());
        send_heartbeats(); // Immediate heartbeat to establish leadership
    }

    void Raft::send_heartbeats()
    {
        if (current_state.load() != States::Leader)
        {
            return;
        }

        for (const auto &peer : peers_)
        {
            if (peer.first == id)
                continue;

            replicate_to_peer(peer.first);
        }
    }

    void Raft::replicate_logs()
    {
        if (current_state.load() != States::Leader)
        {
            return;
        }

        logger->info("Leader {} starting replication", id);

        for (const auto &peer : peers_)
        {
            if (peer.first == id)
                continue;

            replicate_to_peer(peer.first);
        }
    }

    bool Raft::replicate_to_peer(uint64_t peer_id)
    {
        if (current_state.load() != States::Leader)
            return false;

        auto context = create_context(peer_id);

        uint64_t next_idx;
        uint64_t prev_index;
        uint64_t prev_term;

        {
            std::lock_guard<std::mutex> lock(mtx);
            next_idx = next_index[peer_id];
            prev_index = next_idx - 1;
            prev_term = (prev_index < log.size()) ? log[prev_index].term() : 0;
        }

        raftpb::AppendEntriesRequest request;
        request.set_term(current_term.load());
        request.set_leaderid(id);
        request.set_prevlogindex(prev_index);
        request.set_prevlogterm(prev_term);
        request.set_leadercommit(commit_index.load());

        // Append new entries starting from nextIndex[peer_id]
        {
            std::lock_guard<std::mutex> lock(mtx);
            for (size_t i = next_idx; i < log.size(); i++)
            {
                *request.add_entries() = log[i];
            }
        }

        // Log whether we're sending entries or just a heartbeat
        if (request.entries_size() > 0)
        {
            logger->info("Leader {} sending entries to {} from index {}",
                         id, peer_id, next_idx);
        }
        else
        {
            logger->info("Leader {} sending heartbeat to {}", id, peer_id);
        }

        raftpb::AppendEntriesReply reply;
        auto status = peers_[peer_id]->AppendEntries(&*context, request, &reply);

        if (!status.ok())
        {
            logger->info("Failed to replicate to {}", peer_id);
            return false;
        }

        if (reply.term() > current_term.load())
        {
            std::lock_guard<std::mutex> lock(mtx);
            logger->info("Node {} stepping down - higher term {} from {}",
                         id, reply.term(), peer_id);
            current_term.store(reply.term());
            current_state.store(States::Follower);
            voted_for.store(0);
            is_leader.store(false);
            current_leader_id.store(0);
            commit_cv.notify_all();
            return false;
        }

        if (reply.success())
        {
            std::lock_guard<std::mutex> lock(mtx);
            // Update nextIndex and matchIndex
            next_index[peer_id] = next_idx + request.entries_size();
            match_index[peer_id] = next_index[peer_id] - 1;
            update_commit_index();
            return true;
        }
        else
        {
            std::lock_guard<std::mutex> lock(mtx);
            // Decrement nextIndex and retry
            if (next_index[peer_id] > 1)
            {
                next_index[peer_id]--;
                logger->info("Decrementing nextIndex for {} to {}", peer_id, next_index[peer_id]);
            }
            return false;
        }
    }

    // void Raft::update_commit_index()
    // {
    //     uint64_t N = commit_index.load() + 1;
    //     uint64_t last_log_index = log.size() - 1;

    //     for (; N <= last_log_index; N++)
    //     {
    //         int count = 1; // Include self
    //         for (const auto &peer : peers_)
    //         {
    //             if (peer.first == id)
    //                 continue;
    //             if (match_index[peer.first] >= N)
    //             {
    //                 count++;
    //             }
    //         }

    //         if (count > peers_.size() / 2 && log[N].term() == current_term.load())
    //         {
    //             commit_index.store(N);
    //             logger->info("Leader {} updated commit index to {}", id, N);
    //         }
    //     }

    //     apply_committed_entries();
    // }

    void Raft::update_commit_index()
{
    uint64_t N = commit_index.load() + 1;
    uint64_t last_log_index = log.size() - 1;

    for (; N <= last_log_index; N++)
    {
        int count = 1; // Include self
        for (const auto &peer : peers_)
        {
            if (peer.first == id)
                continue;
            if (match_index[peer.first] >= N)
            {
                count++;
            }
        }

        if (count > peers_.size() / 2 && log[N].term() == current_term.load())
        {
            commit_index.store(N);
            logger->info("Leader {} updated commit index to {}", id, N);

            // Notify waiting threads that commit_index has been updated
            commit_cv.notify_all();
        }
    }

    apply_committed_entries();
}

    void Raft::apply_committed_entries()
    {
        uint64_t current_last = last_applied.load();
        uint64_t current_commit = commit_index.load();

        while (current_last < current_commit)
        {
            current_last++;

            if (current_last > 0 && current_last < log.size())
            {
                ApplyResult result;
                result.valid = true;
                result.index = current_last;
                result.data = log[current_last].command();
                apply(result);
                logger->info("Node {} applied entry {}", id, current_last);
            }

            last_applied.store(current_last);
        }
    }

    grpc::Status RaftServiceHandler::AppendEntries(
        grpc::ServerContext *context,
        const raftpb::AppendEntriesRequest *request,
        raftpb::AppendEntriesReply *reply)
    {
        std::lock_guard<std::mutex> lock(raft.mtx);

        reply->set_term(raft.current_term.load());
        reply->set_success(false);

        // Reject if term is outdated
        if (request->term() < raft.current_term.load())
        {
            return grpc::Status::OK;
        }

        // If we see a higher term, update our state
        if (request->term() > raft.current_term.load())
        {
            raft.current_term.store(request->term());
            raft.current_state.store(States::Follower);
            raft.voted_for.store(0);
            raft.is_leader.store(false);
            raft.current_leader_id.store(0);
        }

        // Accept leader
        raft.current_leader_id.store(request->leaderid());
        raft.last_heartbeat_time = std::chrono::steady_clock::now();

        // Reset election timeout
        raft.election_timeout = raft.get_randomized_election_timeout();

        // Check log consistency
        uint64_t prev_log_index = request->prevlogindex();
        uint64_t prev_log_term = request->prevlogterm();

        if (prev_log_index >= raft.log.size())
        {
            // Missing entry
            raft.logger->info("Node {} missing entry at index {}", raft.id, prev_log_index);
            return grpc::Status::OK;
        }
        else if (raft.log[prev_log_index].term() != prev_log_term)
        {
            // Term mismatch
            raft.logger->info("Node {} term mismatch at index {} (expected {}, got {})",
                              raft.id, prev_log_index, raft.log[prev_log_index].term(), prev_log_term);
            // Delete conflicting entry and all that follow
            raft.log.resize(prev_log_index);
            return grpc::Status::OK;
        }

        // Append any new entries not already in the log
        uint64_t index = prev_log_index + 1;
        for (const auto &entry : request->entries())
        {
            if (index < raft.log.size())
            {
                // Overwrite conflicting entries
                raft.log[index] = entry;
            }
            else
            {
                // Append new entries
                raft.log.push_back(entry);
            }
            raft.logger->info("Node {} appended entry at index {}", raft.id, index);
            index++;
        }

        // Update commit index if needed
        if (request->leadercommit() > raft.commit_index.load())
        {
            uint64_t new_commit_index = std::min(request->leadercommit(), static_cast<int32_t>(raft.log.size() - 1));
            raft.commit_index.store(new_commit_index);
            raft.apply_committed_entries();
        }

        reply->set_success(true);
        return grpc::Status::OK;
    }

    grpc::Status RaftServiceHandler::RequestVote(
        grpc::ServerContext *context,
        const raftpb::RequestVoteRequest *request,
        raftpb::RequestVoteReply *reply)
    {
        std::lock_guard<std::mutex> lock(raft.mtx);

        reply->set_term(raft.current_term.load());
        reply->set_votegranted(false);

        // Reject if term is older
        if (request->term() < raft.current_term.load())
        {
            return grpc::Status::OK;
        }

        // If we see a higher term, become follower
        if (request->term() > raft.current_term.load())
        {
            raft.current_term.store(request->term());
            raft.current_state.store(States::Follower);
            raft.voted_for.store(0);
            raft.is_leader.store(false);
            raft.current_leader_id.store(0);
        }

        // Check if we have already voted in this term
        if (raft.voted_for.load() == 0 || raft.voted_for.load() == request->candidateid())
        {
            // Check if candidate's log is at least as up-to-date as our log
            uint64_t last_log_index = raft.log.size() - 1;
            uint64_t last_log_term = raft.log.back().term();

            bool up_to_date = (request->lastlogterm() > last_log_term) ||
                              (request->lastlogterm() == last_log_term && request->lastlogindex() >= last_log_index);

            if (up_to_date)
            {
                raft.voted_for.store(request->candidateid());
                reply->set_votegranted(true);
                raft.last_heartbeat_time = std::chrono::steady_clock::now();
                raft.logger->info("Node {} granted vote to {} for term {}",
                                  raft.id, request->candidateid(), request->term());
            }
        }

        return grpc::Status::OK;
    }

    RaftServiceHandler::RaftServiceHandler(Raft &raft_instance) : raft(raft_instance)
    {
        // Constructor implementation
    }
} // namespace rafty
