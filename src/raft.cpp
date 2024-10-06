#include <iostream>
#include <memory>

#include "common/utils/rand_gen.hpp"
#include "rafty/raft.hpp"
#include "rafty/impl/raft_handler.hpp"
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
  // TODO: add more field if desired
  {
    // TODO: finish it
  }

  Raft::~Raft() { this->stop_server(); }

  std::chrono::milliseconds Raft::get_randomized_election_timeout()
  {
    static std::random_device rd;
    static std::mt19937 gen(rd());
    std::uniform_int_distribution<int> dis(150, 300); // Election timeout between 150-300 ms
    return std::chrono::milliseconds(dis(gen));
  }

  void Raft::run()
  {
    // TODO: kick off the raft instance
    // Note: this function should be non-blocking

    // lab 1

    // Start thread for handling election timeouts
    std::thread([this]
                {
        while (!this->is_dead()) {
            std::this_thread::sleep_for(election_timeout);

            bool should_become_candidate = false;

            {
                // std::lock_guard<std::mutex> lock(this->mtx);
                if (!is_leader && !received_heartbeat &&
                    std::chrono::steady_clock::now() - last_heartbeat_time >= election_timeout) {
                    logger->info("Node {}: Election timeout, becoming candidate", id);
                    should_become_candidate = true;
                }

                // Reset heartbeat flag inside lock
                received_heartbeat = false;
            }

            if (should_become_candidate) {
                this->become_candidate();
            }
        } })
        .detach();
  }

  State Raft::get_state() const
  {
    // TODO: finish it
    // lab 1

    // std::lock_guard<std::mutex> lock(mtx);
    State state;
    state.term = current_term;
    state.is_leader = (current_state == States::Leader);
    return state;
  }

  ProposalResult Raft::propose(const std::string &data)
  {
    // TODO: finish it
    // lab 2
  }

  void Raft::send_heartbeats()
  {
    while (is_leader.load())
    {
      {
        std::lock_guard<std::mutex> lock(mtx);
        // Send heartbeats to all peers
        for (const auto &peer : peers_)
        {
          // Assuming send_heartbeat_to_peer is a method that sends a single heartbeat
          auto context = this->create_context(peer.first);
          raftpb::AppendEntriesRequest request;
          request.set_term(this->current_term);
          request.set_leaderid(this->id);
          request.set_prevlogindex(this->get_last_log_index());
          request.set_prevlogterm(this->get_last_log_term());

          raftpb::AppendEntriesReply reply;
          grpc::Status status = this->peers_[peer.first]->AppendEntries(&*context, request, &reply);
          this->logger->info("Node {}: Sending heartbeat to peer {}", id, peer.first);
          if (!status.ok())
          {
            logger->warn("Failed to send heartbeat to peer {}", peer.first);
          }
          else
          {
            if (!reply.success())
            {
              logger->info("Heartbeat successful to peer {}", peer.first);
              this->current_term = reply.term();
              this->is_leader = false;
              break;
            }
            logger->info("Heartbeat sent to peer {}", peer.first);
          }
        }
        // Sleep for the heartbeat interval
        std::this_thread::sleep_for(std::chrono::milliseconds(this->heartbeat_interval_ms));
        if (!this->is_leader)
        {
          return;
        }
      }
    }
  }

  void Raft::become_candidate()
  {
    {
      // std::lock_guard<std::mutex> lock(mtx);
      logger->info("Node {}: Becoming candidate", id);
      current_state = States::Candidate;
      current_term++;
      voted_for = this->id;
      votes_received = 1;         // Vote for self
      received_heartbeat = false; // Reset received heartbeat
    } // Release lock before making RPC calls
    for (const auto &peer : peers_)
    {
      auto context = this->create_context(peer.first);
      raftpb::RequestVoteRequest request;
      request.set_term(current_term);
      request.set_candidateid(this->id);
      request.set_lastlogindex(this->get_last_log_index());
      request.set_lastlogterm(this->get_last_log_term());
      logger->info("Node {}: Requesting vote from peer {}", id, peer.first);

      raftpb::RequestVoteReply reply;
      grpc::Status status = this->peers_[peer.first]->RequestVote(&*context, request, &reply);

      if (status.ok() && reply.votegranted())
      {
        {
          // std::lock_guard<std::mutex> lock(mtx);
          votes_received++;
          if (votes_received > static_cast<int>(peers_.size() / 2))
          {
            become_leader();
            return; // Exit once the leader is elected
          }
        }
        logger->info("Node {}: Vote granted from peer {}", id, peer.first);
      }
      else
      {
        logger->warn("Node {}: Vote request to peer {} failed", id, peer.first);
      }

      if (!status.ok())
      {
        logger->warn("Node {}: Vote request to peer {} failed with status code: {} and error message: {}",
                     id, peer.first, static_cast<int>(status.error_code()), status.error_message());
      }
    }
  }

  void Raft::become_leader()
  {
    {
      // std::lock_guard<std::mutex> lock(mtx);
      current_state = States::Leader;
      is_leader = true;
      votes_received = 0; // Reset votes
      logger->info("Server {} has become the leader for term {}", id, current_term);
    }

    // Ensure continuous heartbeats
    if (!heartbeat_thread.joinable())
    {
      heartbeat_thread = std::thread(&Raft::send_heartbeats, this);
    }
  }

  RaftServiceHandler::RaftServiceHandler(rafty::Raft &raft_instance) : raft(raft_instance) {}

  // AppendEntries RPC Handler (Heartbeat)
  grpc::Status RaftServiceHandler::AppendEntries(grpc::ServerContext *context,
                                                 const raftpb::AppendEntriesRequest *request,
                                                 raftpb::AppendEntriesReply *reply)
  {
    // std::lock_guard<std::mutex> lock(this->raft.get_mutex());

    if (static_cast<uint64_t>(request->term()) >= this->raft.get_current_term())
    {
      this->raft.set_current_term(request->term());
      this->raft.set_is_leader(false);
      this->raft.set_received_heartbeat(true);
      this->raft.set_last_heartbeat_time(std::chrono::steady_clock::now());
      reply->set_success(true);
    }
    else
    {
      reply->set_success(false);
    }

    reply->set_term(this->raft.get_current_term());
    return grpc::Status::OK;
  }

  // RequestVote RPC Handler
  grpc::Status RaftServiceHandler::RequestVote(grpc::ServerContext *context,
                                               const raftpb::RequestVoteRequest *request,
                                               raftpb::RequestVoteReply *reply)
  {
    // std::lock_guard<std::mutex> lock(this->raft.get_mutex());

    this->raft.get_logger()->info("Node {}: Received RequestVote from candidate {} for term {}",
                                  this->raft.get_id(), request->candidateid(), request->term());

    if (static_cast<uint64_t>(request->term()) > this->raft.get_current_term())
    {
      this->raft.get_logger()->info("Node {}: Updating term and granting vote to candidate {}",
                                    this->raft.get_id(), request->candidateid());

      this->raft.set_current_term(request->term());
      this->raft.set_voted_for(request->candidateid());
      reply->set_votegranted(true);
    }
    else if (static_cast<uint64_t>(request->term()) == this->raft.get_current_term() &&
             (this->raft.get_voted_for() == 0 || this->raft.get_voted_for() == static_cast<uint64_t>(request->candidateid())))
    {
      this->raft.set_voted_for(request->candidateid());
      reply->set_votegranted(true);
    }
    else
    {
      reply->set_votegranted(false);
    }

    reply->set_term(this->raft.get_current_term());
    return grpc::Status::OK;
  }

  // Add more functions if needed

} // namespace rafty
