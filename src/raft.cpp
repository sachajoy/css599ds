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

ProposalResult Raft::propose(const std::string &data) {
  // TODO: finish it
  // lab 2
}


void Raft::send_heartbeats() {
  // Send AppendEntries RPCs to all followers
  for (const auto &peer : peers_) {
    auto context = this->create_context(peer.first);
    raftpb::AppendEntriesRequest request;
    request.set_term(current_term.load());
    request.set_leaderid(this->id);
    request.set_prevlogindex(0);
    request.set_prevlogterm(0);
    request.set_leadercommit(0);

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

// AppendEntries RPC Handler (Heartbeat)
grpc::Status RaftServiceHandler::AppendEntries(grpc::ServerContext *context,
                                               const raftpb::AppendEntriesRequest *request,
                                               raftpb::AppendEntriesReply *reply) {
  uint64_t req_term = request->term();
  uint64_t current_term = raft.current_term.load();

  if (req_term < current_term) {
    reply->set_term(current_term);
    reply->set_success(false);
    return grpc::Status::OK;
  }

  if (req_term > current_term) {
    raft.current_term.store(req_term);
    raft.current_state.store(States::Follower);
    raft.voted_for.store(0);
    raft.is_leader.store(false);
  }

  // Reset election timer
  raft.last_heartbeat_time = std::chrono::steady_clock::now();

  reply->set_term(raft.current_term.load());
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
