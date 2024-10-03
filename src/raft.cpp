#include <iostream>
#include <memory>

#include "common/utils/rand_gen.hpp"
#include "rafty/raft.hpp"
using rafty::State;

namespace rafty {
Raft::Raft(const Config &config, MessageQueue<ApplyResult> &ready)
    : id(config.id), 
      listening_addr(config.addr), 
      peer_addrs(config.peer_addrs),
      dead(false), 
      ready_queue(ready), 
      logger(utils::logger::get_logger(id))
      // TODO: add more field if desired
{
  // TODO: finish it
}

Raft::~Raft() { this->stop_server(); }

void Raft::run() {
  // TODO: kick off the raft instance
  // Note: this function should be non-blocking

  // lab 1


  // Start thread for handling leader heartbeats
//   std::thread([this] {
//   while (!this->is_dead()) {
//     std::this_thread::sleep_for(std::chrono::milliseconds(heartbeat_interval_ms));

//     std::lock_guard<std::mutex> lock(this->mtx);
//     if (is_leader) {
//       logger->info("Node {}: Sending heartbeats to peers", id);
//       this->send_heartbeats();
//     }
//   }
// }).detach();

  // Start thread for handling election timeouts
  std::thread([this] {
    while (!this->is_dead()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(election_timeout_ms));

        bool should_become_candidate = false;

        {
            // Only lock to check conditions and update state
            std::lock_guard<std::mutex> lock(this->mtx);
            if (!is_leader && !received_heartbeat &&
                std::chrono::steady_clock::now() - last_heartbeat_time >= std::chrono::milliseconds(election_timeout_ms)) {
                // Election timeout occurred, set flag to become candidate
                logger->info("Node {}: Election timeout, becoming candidate", id);
                should_become_candidate = true;
            }

            // Reset heartbeat flag inside lock
            received_heartbeat = false;
        }

        // If the node should become a candidate, call the function outside the lock
        if (should_become_candidate) {
            this->become_candidate();
        }
    }
}).detach();

}

State Raft::get_state() const {
  // TODO: finish it
  // lab 1

  std::lock_guard<std::mutex> lock(mtx);
  State state;
  state.term = current_term;
  state.is_leader = (current_state == States::Leader);
  return state;

}

ProposalResult Raft::propose(const std::string &data) {
  // TODO: finish it
  // lab 2
}

void Raft::send_heartbeats() {
  for (const auto& peer : peers_) {
    auto context = this->create_context(peer.first);
    raftpb::AppendEntriesRequest request;
    request.set_term(this->current_term);
    request.set_leaderid(this->id);

    raftpb::AppendEntriesReply reply;
    grpc::Status status = this->peers_[peer.first]->AppendEntries(&*context, request, &reply);

    if (!status.ok()) {
      logger->warn("Failed to send heartbeat to peer {}", peer.first);
    }
  }
}

void Raft::become_candidate() {
  {
        std::lock_guard<std::mutex> lock(mtx);
        logger->info("Node {}: has become candidate and become candidate function has been called", id);  
        current_state = States::Candidate;
        current_term++;
        voted_for = this->id;
        votes_received = 1;  // Vote for self
        received_heartbeat = false; // Reset received heartbeat
        logger->info("Node {}: has become candidate", id);
    } // Release lock before making RPC calls
    
    // Send RequestVote RPCs to all peers
    for (const auto& peer : peers_) {
        auto context = this->create_context(peer.first);
        raftpb::RequestVoteRequest request;
        request.set_term(current_term);
        request.set_candidateid(this->id);
        logger->info("Node {}: Requesting vote from peer {}", id, peer.first);

        raftpb::RequestVoteReply reply;
        if (!this->peers_[peer.first]) {
    logger->error("Node {}: Peer {} has an invalid gRPC stub. Skipping request.", id, peer.first);
    continue;
}
if (!context) {
    logger->error("Node {}: Failed to create gRPC context for peer {}", id, peer.first);
    continue;
}
        grpc::Status status = this->peers_[peer.first]->RequestVote(&*context, request, &reply);

        if (status.ok() && reply.votegranted()) {
            {
                std::lock_guard<std::mutex> lock(mtx);
                votes_received++;
                if (votes_received > peers_.size() / 2) {
                    become_leader();
                    return; // Exit once the leader is elected
                }
            }
            logger->info("Node {}: Vote granted from peer {}", id, peer.first);
        }
        else {
            logger->warn("Node {}: Vote request to peer {} failed", id, peer.first);
        }
        if (!status.ok()) {
    logger->warn("Node {}: Vote request to peer {} failed with status code: {} and error message: {}",
             id, peer.first, static_cast<int>(status.error_code()), status.error_message());
}
        
    }
}

void Raft::become_leader() {
  {
        std::lock_guard<std::mutex> lock(mtx);
        current_state = States::Leader;
        is_leader = true;
        votes_received = 0; // Reset votes
        logger->info("Server {} has become the leader for term {}", id, current_term);
    }

    // Ensure continuous heartbeats
    send_heartbeats();
}

// TODO: add more functions if desired.

} // namespace rafty
