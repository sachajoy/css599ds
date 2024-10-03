#pragma once

#include "raft.pb.h"
#include "raft.grpc.pb.h"
#include <grpcpp/grpcpp.h>

namespace rafty {

class RaftServiceHandler final : public raftpb::RaftService::Service {
 public:

 explicit RaftServiceHandler(Raft& raft_instance) : raft(raft_instance) {
  raft_instance.get_logger()->info("RaftServiceHandler for node {} created", raft_instance.get_id());
 }

 private:
  Raft& raft; 
  
  // Override the AppendEntries gRPC handler
  grpc::Status AppendEntries(grpc::ServerContext* context,
                             const raftpb::AppendEntriesRequest* request,
                             raftpb::AppendEntriesReply* reply) override {
    // TODO: Implement AppendEntries logic

   std::lock_guard<std::mutex> lock(this->raft.get_mutex());

  if (request->term() >= this->raft.get_current_term()) {
    this->raft.set_current_term(request->term());
    this->raft.set_is_leader(false); // There is a new leader, so this node is not the leader
    this->raft.set_received_heartbeat(true);
    this->raft.set_last_heartbeat_time(std::chrono::steady_clock::now());
    reply->set_success(true);
  } else {
    reply->set_success(false);
  }

  reply->set_term(this->raft.get_current_term());
  return grpc::Status::OK;
  }

  // Override the RequestVote gRPC handler
grpc::Status RequestVote(grpc::ServerContext* context,
                         const raftpb::RequestVoteRequest* request,
                         raftpb::RequestVoteReply* reply) override {
    // Logging the start of the RequestVote function
    this->raft.get_logger()->info("Node {}: Received RequestVote from candidate {} for term {}",
                                  this->raft.get_id(), request->candidateid(), request->term());

    // Locking the mutex to protect shared state
    this->raft.get_logger()->info("Node {}: Attempting to acquire lock in RequestVote", this->raft.get_id());
    std::lock_guard<std::mutex> lock(this->raft.get_mutex());
    this->raft.get_logger()->info("Node {}: Lock acquired in RequestVote", this->raft.get_id());

    // Check if the term of the request is greater than the current term
    if (request->term() > this->raft.get_current_term()) {
        this->raft.get_logger()->info("Node {}: Request term {} is greater than current term {}. Updating term and granting vote to candidate {}",
                                      this->raft.get_id(), request->term(), this->raft.get_current_term(), request->candidateid());

        // Update term and grant vote
        this->raft.set_current_term(request->term());
        this->raft.set_voted_for(request->candidateid());
        reply->set_votegranted(true);
    }
    // Check if the term is equal and grant vote if conditions are met
    else if (request->term() == this->raft.get_current_term() &&
             (this->raft.get_voted_for() == 0 || this->raft.get_voted_for() == request->candidateid())) {
        this->raft.get_logger()->info("Node {}: Request term {} is equal to current term {}. Granting vote to candidate {}",
                                      this->raft.get_id(), request->term(), this->raft.get_current_term(), request->candidateid());

        // Grant vote if not voted yet or voted for the same candidate
        this->raft.set_voted_for(request->candidateid());
        reply->set_votegranted(true);
    }
    // Otherwise, do not grant the vote
    else {
        this->raft.get_logger()->info("Node {}: Request term {} does not meet voting criteria (current term: {}, voted_for: {}). Vote not granted to candidate {}",
                                      this->raft.get_id(), request->term(), this->raft.get_current_term(), this->raft.get_voted_for(), request->candidateid());

        reply->set_votegranted(false);
    }

    // Set the term in the reply
    reply->set_term(this->raft.get_current_term());
    this->raft.get_logger()->info("Node {}: Responding to RequestVote from candidate {} with term {} and voteGranted {}",
                                  this->raft.get_id(), request->candidateid(), reply->term(), reply->votegranted());

    // Return OK status for gRPC
    this->raft.get_logger()->info("Node {}: Returning OK status for RequestVote RPC from candidate {}", this->raft.get_id(), request->candidateid());
    return grpc::Status::OK;
}
};

}  // namespace rafty