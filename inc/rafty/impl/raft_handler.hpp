#pragma once

#include <grpcpp/grpcpp.h>
#include "raft.grpc.pb.h"

namespace rafty {

class Raft;  // Forward declaration

class RaftServiceHandler final : public raftpb::RaftService::Service {
public:
    explicit RaftServiceHandler(Raft& raft_instance);

    grpc::Status AppendEntries(
        grpc::ServerContext* context,
        const raftpb::AppendEntriesRequest* request,
        raftpb::AppendEntriesReply* reply) override;

    grpc::Status RequestVote(
        grpc::ServerContext* context,
        const raftpb::RequestVoteRequest* request,
        raftpb::RequestVoteReply* reply) override;

private:
    Raft& raft; 
};

} // namespace rafty