#include <iostream>
#include <memory>

#include "common/utils/rand_gen.hpp"
#include "rafty/raft.hpp"
#include "rafty/impl/raft_handler.hpp"

using rafty::State;

namespace rafty {

Raft::Raft(const Config &config, MessageQueue<ApplyResult> &ready)
    : id(config.id),
      listening_addr(config.addr),
      peer_addrs(config.peer_addrs),
      dead(false),
      ready_queue(ready),
      logger(utils::logger::get_logger(id)),
      election_timeout(get_randomized_election_timeout()) {
  // Initialize last heartbeat time
  last_heartbeat_time = std::chrono::steady_clock::now();
}

Raft::~Raft() {
  this->kill();
  this->stop_server();
  if (raft_thread.joinable()) {
    raft_thread.join();
  }
}

std::chrono::milliseconds Raft::get_randomized_election_timeout() {
  static std::random_device rd;
  static std::mt19937 gen(rd());
  std::uniform_int_distribution<int> dis(100, 350); 
  return std::chrono::milliseconds(dis(gen));
}

void Raft::run() {
  start_server();
  connect_peers();

  // Start single background thread for Raft logic
  raft_thread = std::thread([this]() {
    while (!this->is_dead()) {
      auto now = std::chrono::steady_clock::now();

      // Election timeout check
      if (current_state.load() != States::Leader &&
          now - last_heartbeat_time >= election_timeout) {
        become_candidate();
      }

      // Send heartbeats if leader
      if (current_state.load() == States::Leader &&
          now - last_heartbeat_time >= std::chrono::milliseconds(heartbeat_interval_ms)) {
        send_heartbeats();
        last_heartbeat_time = now;
      }

      // Sleep for a short duration to prevent busy waiting
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  });
}

State Raft::get_state() const {
  State state;
  state.term = current_term.load();
  state.is_leader = (current_state.load() == States::Leader);
  return state;
}

void Raft::send_heartbeats() {
  // Send AppendEntries RPCs to all followers
  for (const auto &peer : peers_) {
    auto context = this->create_context(peer.first);
    int64_t prev_index = next_index[peer.first] > 0 ? next_index[peer.first] - 1 : -1;
    raftpb::AppendEntriesRequest request;
    request.set_term(current_term.load());
    request.set_leaderid(this->id);
    request.set_prevlogindex(prev_index);
    if (prev_index < log.size())
    {
        request.set_prevlogterm(log[prev_index].term());
        
    }
    request.set_leadercommit(commit_index.load());

    // Send RPC asynchronously
    
      raftpb::AppendEntriesReply reply;

      grpc::Status status = this->peers_[peer.first]->AppendEntries(&*context, request, &reply);

      if (status.ok()) {
        if (reply.term() > current_term.load()) {
          // Our term is outdated
          current_term.store(reply.term());
          current_state.store(States::Follower);
          voted_for.store(0);
          is_leader.store(false);
        }
      } else {
        // Handle RPC failure if necessary
      }

  }
}

void Raft::become_candidate() {
  // Increment term and vote for self
  current_term.fetch_add(1);
  voted_for.store(this->id);
  votes_received.store(1); // Vote for self
  current_state.store(States::Candidate);
  last_heartbeat_time = std::chrono::steady_clock::now();
  election_timeout = get_randomized_election_timeout();

  // Send RequestVote RPCs to all other servers
  for (const auto &peer : peers_) {
    auto context = this->create_context(peer.first);
    raftpb::RequestVoteRequest request;
    request.set_term(current_term.load());
    request.set_candidateid(this->id);
    request.set_lastlogindex(0); // For lab 1, logs are not implemented
    request.set_lastlogterm(0);

    // Send RPC asynchronously
    
      raftpb::RequestVoteReply reply;
      
      grpc::Status status = this->peers_[peer.first]->RequestVote(&*context, request, &reply);

      if (status.ok()) {
        if (reply.term() > current_term.load()) {
          // Our term is outdated
          current_term.store(reply.term());
          current_state.store(States::Follower);
          voted_for.store(0);
          is_leader.store(false);
          return;
        }

        if (current_state.load() != States::Candidate || current_term.load() != request.term()) {
          // No longer candidate or term has changed
          return;
        }

        if (reply.votegranted()) {
          int votes = votes_received.fetch_add(1) + 1;
          if (votes > peers_.size() / 2) {
            become_leader();
          }
        }
      } else {
        // Handle RPC failure if necessary
      }

  }
}

void Raft::become_leader() {
  current_state.store(States::Leader);
  is_leader.store(true);
  voted_for.store(0);
  last_heartbeat_time = std::chrono::steady_clock::now();
  logger->info("Node {} became leader for term {}", id, current_term.load());
  // Start sending heartbeats immediately
  send_heartbeats();
}

RaftServiceHandler::RaftServiceHandler(rafty::Raft &raft_instance) : raft(raft_instance) {}

ProposalResult Raft::propose(const std::string &data)
{
    std::lock_guard<std::mutex> lock(mtx);
    ProposalResult result;
    result.term = current_term.load();
    result.is_leader = (current_state.load() == States::Leader);

    if (!result.is_leader)
    {
        logger->warn("Node {} rejecting proposal: not leader (term {})",
                     id, current_term.load());
        return result;
    }

    // Create new log entry
    raftpb::Entry entry;
    entry.set_term(current_term.load());
    entry.set_command(data);

    result.index = log.size();
    log.push_back(entry);

    logger->info("Leader {} appending new entry at index {}, term {}, data: '{}'",
                 id, result.index, entry.term(), data);

    // Update leader state
    match_index[id] = result.index;

    logger->info("Starting replication for index {} to {} peers",
                 result.index, peers_.size() - 1);
    replicate_logs();

    log_cluster_state("After propose");
    return result;
}

void Raft::replicate_logs()
{
    if (current_state.load() != States::Leader)
    {
        logger->warn("Node {} cannot replicate: not leader", id);
        return;
    }

    logger->info("=== Starting Log Replication ===");
    log_cluster_state("Before replication");

    std::map<uint64_t, bool> replication_status;
    for (const auto &peer : peers_)
    {
        if (peer.first == id)
            continue;

        logger->info("Attempting replication to peer {}", peer.first);
        replication_status[peer.first] = replicate_to_peer(peer.first);
    }

    // Log replication results
    std::string results = "Replication results: ";
    for (const auto &[peer_id, success] : replication_status)
    {
        results += fmt::format("Node {}:{}, ", peer_id, success ? "Success" : "Failed");
    }
    logger->info(results);

    log_cluster_state("After replication");
}

bool Raft::replicate_to_peer(uint64_t peer_id)
{
    int64_t prev_index = next_index[peer_id] > 0 ? next_index[peer_id] - 1 : -1;

    logger->info("Preparing replication to {}: nextIndex={}, prevIndex={}",
                  peer_id, next_index[peer_id], prev_index);

    raftpb::AppendEntriesRequest request;
    request.set_term(current_term.load());
    request.set_leaderid(id);
    request.set_prevlogindex(prev_index);

    if (prev_index < log.size())
    {
        request.set_prevlogterm(log[prev_index].term());
        logger->info("Setting prevLogTerm={} for index {}",
                      log[prev_index].term(), prev_index);
    }

    // Add new entries
    int entries_added = 0;
    for (size_t i = next_index[peer_id]; i < log.size(); i++)
    {
        *request.add_entries() = log[i];
        entries_added++;
        logger->info("Adding entry {} to request: term={}, data='{}'",
                      i, log[i].term(), log[i].command());
    }

    request.set_leadercommit(commit_index.load());

    logger->info("Sending AppendEntries to {}: entries={}, prevIndex={}, commit={}",
                 peer_id, entries_added, prev_index, commit_index.load());

    // Send RPC
    auto context = create_context(peer_id);
    raftpb::AppendEntriesReply reply;

    grpc::Status status = peers_[peer_id]->AppendEntries(&*context, request, &reply);

    if (!status.ok())
    {
        logger->error("AppendEntries RPC to {} failed: {}",
                      peer_id, status.error_message());
        return false;
    }

    if (reply.term() > current_term.load())
    {
        logger->warn("Node {} stepping down: discovered term {} > {}",
                     id, reply.term(), current_term.load());
        current_term.store(reply.term());
        current_state.store(States::Follower);
        voted_for.store(0);
        is_leader.store(false);
        return false;
    }

    if (reply.success())
    {
        if (entries_added > 0)
        {
            match_index[peer_id] = prev_index + entries_added;
            next_index[peer_id] = match_index[peer_id] + 1;
            logger->info("Successfully replicated {} entries to {} (matchIndex={}, nextIndex={})",
                         entries_added, peer_id, match_index[peer_id], next_index[peer_id]);
            update_commit_index();
        }
        return true;
    }
    else
    {
        if (next_index[peer_id] > 0)
        {
            next_index[peer_id]--;
            logger->warn("AppendEntries rejected by {}, decreasing nextIndex to {}",
                         peer_id, next_index[peer_id]);
        }
        return false;
    }
}

void Raft::update_commit_index()
{
    for (uint64_t n = commit_index.load() + 1; n < log.size(); n++)
    {
        if (log[n].term() != current_term.load())
        {
            logger->info("Skipping commit for index {}: term mismatch {} != {}",
                          n, log[n].term(), current_term.load());
            continue;
        }

        int replicas = 1; // Count self
        logger->info("Checking commit for index {}", n);

        for (const auto &peer : peers_)
        {
            if (match_index[peer.first] >= n)
            {
                replicas++;
                logger->info("Peer {} has replicated index {}", peer.first, n);
            }
        }

        logger->info("Index {} has {} replicas (need {})",
                     n, replicas, (peers_.size() / 2) + 1);

        if (replicas > peers_.size() / 2)
        {
            uint64_t old_commit = commit_index.load();
            commit_index.store(n);
            logger->info("Leader {} advancing commit index {} -> {} and apply entries",
                         id, old_commit, n);
            apply_committed_entries();
        }
    }
}

void Raft::apply_committed_entries()
{
    int64_t current_last_applied = last_applied.load();
    int64_t current_commit = commit_index.load();

    logger->info("Checking for entries to apply: lastApplied={}, commitIndex={}",
                  current_last_applied, current_commit);

    while (current_last_applied < current_commit)
    {
        logger->info("Applying entries to state machine");

        current_last_applied++;

        ApplyResult result;
        result.valid = true;
        result.index = current_last_applied;
        result.data = log[current_last_applied].command();

        logger->info("Node {} applying entry {} to state machine: '{}'",
                     id, current_last_applied, result.data);
        apply(result);
        last_applied.store(current_last_applied);
        logger->info("Applied entries to state machine commit: {}, last applied: {}", commit_index.load(), last_applied.load());
    }
}

grpc::Status RaftServiceHandler::AppendEntries(
    grpc::ServerContext *context,
    const raftpb::AppendEntriesRequest *request,
    raftpb::AppendEntriesReply *reply)
{

    reply->set_term(raft.current_term.load());

    // Only log non-heartbeat AppendEntries
    if (request->entries_size() > 0)
    {
        raft.logger->info("Node {} received AppendEntries from {}: prevIndex={}, entries={}, commit={}",
                          raft.id, request->leaderid(), request->prevlogindex(),
                          request->entries_size(), request->leadercommit());
    }

    if (request->term() < raft.current_term.load())
    {
        raft.logger->warn("Node {} rejected AppendEntries: term {} < {}",
                          raft.id, request->term(), raft.current_term.load());
        reply->set_success(false);
        return grpc::Status::OK;
    }

    if (request->term() > raft.current_term.load())
    {
        raft.logger->info("Node {} updating term {} -> {} from leader {}",
                          raft.id, raft.current_term.load(), request->term(), request->leaderid());
        raft.current_term.store(request->term());
        raft.current_state.store(States::Follower);
        raft.voted_for.store(0);
        raft.is_leader.store(false);
    }

    raft.last_heartbeat_time = std::chrono::steady_clock::now();

    // Check log consistency
    if (request->prevlogindex() >= 0)
    {
        if (request->prevlogindex() >= raft.log.size() ||
            (raft.log[request->prevlogindex()].term() != request->prevlogterm()))
        {
            // raft.logger->warn("Node {} log mismatch: prevIndex={}, logSize={}",
            //                   raft.id, request->prevlogindex(), raft.log.size());
            reply->set_success(false);
            return grpc::Status::OK;
        }
    }

    // Process new entries
    if (request->entries_size() > 0)
    {
        raft.logger->info("Node {} processing {} new entries",
                          raft.id, request->entries_size());
    }

    size_t new_index = request->prevlogindex() + 1;

    // Truncate conflicting entries
    if (new_index < raft.log.size())
    {
        raft.logger->info("Node {} truncating log from index {}",
                          raft.id, new_index);
        raft.log.resize(new_index);
    }

    // Append new entries
    for (const auto &entry : request->entries())
    {
        if (new_index >= raft.log.size())
        {
            raft.log.push_back(entry);
            raft.logger->info("Node {} appending new entry at {}: term={}, data='{}'",
                               raft.id, new_index, entry.term(), entry.command());
        }
        new_index++;
    }

    // Update commit index
    if (request->leadercommit() > raft.commit_index.load())
    {
        uint64_t old_commit = raft.commit_index.load();
        raft.commit_index.store(std::min(request->leadercommit(),
                                         static_cast<int32_t>(raft.log.size() - 1)));

        raft.logger->info("Node {} updating commit index {} -> {}",
                          raft.id, old_commit, raft.commit_index.load());

        if (raft.commit_index.load() > old_commit)
        {
            raft.logger->info("Node {}:{} applying the udpates", raft.id, raft._get_state());
                raft.apply_committed_entries();
        }
    }

    reply->set_success(true);
    return grpc::Status::OK;
}
// RequestVote RPC Handler
grpc::Status RaftServiceHandler::RequestVote(grpc::ServerContext *context,
                                             const raftpb::RequestVoteRequest *request,
                                             raftpb::RequestVoteReply *reply) {
  uint64_t req_term = request->term();
  uint64_t current_term = raft.current_term.load();

  if (req_term < current_term) {
    reply->set_term(current_term);
    reply->set_votegranted(false);
    return grpc::Status::OK;
  }

  if (req_term > current_term) {
    raft.current_term.store(req_term);
    raft.current_state.store(States::Follower);
    raft.voted_for.store(0);
    raft.is_leader.store(false);
  }

  uint64_t voted_for = raft.voted_for.load();
  if (voted_for == 0 || voted_for == request->candidateid()) {
    raft.voted_for.store(request->candidateid());
    reply->set_votegranted(true);

    // Reset election timer
    raft.last_heartbeat_time = std::chrono::steady_clock::now();
  } else {
    reply->set_votegranted(false);
  }

  reply->set_term(raft.current_term.load());
  return grpc::Status::OK;
}

} // namespace rafty
