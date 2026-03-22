#ifndef DISTRIBUTED_RAFT_RPC_H
#define DISTRIBUTED_RAFT_RPC_H

#include "replication_types.h"
#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>

namespace distributed {

// Client-side Raft RPC dispatcher.
//
// Manages one persistent TCP connection per peer, using the framed wire
// protocol defined by RaftMessageType in replication_types.h:
//
//   Request  wire: [ 1-byte RaftMessageType ][ serialized payload ]\n
//   Response wire: [ 1-byte RaftMessageType ][ serialized payload ]\n
//
// Each send* call is a synchronous, blocking request/reply.  Callers that
// want concurrency (e.g. sending RequestVote to N peers in parallel) should
// call from separate threads.  Per-peer send mutexes serialise the
// send+recv cycle, so concurrent calls to the *same* peer (e.g. heartbeat
// thread vs. replicate thread) are safe and will not interleave messages.
//
// This class holds a const reference to the PeerInfo vector (for host/port
// lookup) and manages its own fds independently of LogShipper, so the two
// can coexist during the Phase 2-3 transition before LogShipper is retired
// in Phase 4.
class RaftRPC {
  public:
    explicit RaftRPC(const std::vector<PeerInfo> &peers);
    ~RaftRPC();

    // Attempt (re)connection to all peers that are currently disconnected.
    void connectToPeers();

    // Close all peer connections and mark as stopped.
    void stop();

    size_t peerCount() const { return peers_.size(); }

    // Send a RequestVote RPC to peers_[peer_idx].
    // Returns nullopt on I/O error, timeout, or unexpected reply type.
    std::optional<RequestVoteReply> sendRequestVote(size_t peer_idx, const RequestVoteArgs &args);

    // Send an AppendEntries RPC (log replication or heartbeat) to peers_[peer_idx].
    // Returns nullopt on I/O error, timeout, or unexpected reply type.
    std::optional<AppendEntriesReply> sendAppendEntries(size_t peer_idx, const AppendEntriesArgs &args);

    // Send an InstallSnapshot RPC (full state transfer) to peers_[peer_idx].
    // Returns nullopt on I/O error, timeout, or unexpected reply type.
    std::optional<InstallSnapshotReply> sendInstallSnapshot(size_t peer_idx, const InstallSnapshotArgs &args);

  private:
    const std::vector<PeerInfo> &peers_;
    std::vector<int> peer_fds_; // parallel to peers_; -1 = disconnected
    mutable std::mutex conn_mutex_;
    std::atomic<bool> shutdown_{false};

    // Per-peer send mutexes.  Serialises the send+recv cycle for a given
    // peer so that concurrent callers (heartbeat thread vs. replicate thread)
    // do not interleave messages on the same TCP socket.
    std::vector<std::unique_ptr<std::mutex>> peer_send_mutexes_;

    // Open a new TCP connection to peers_[idx]. Must be called with conn_mutex_ held.
    // Returns true and sets peer_fds_[idx] on success.
    bool ensureConnectedLocked(size_t idx);

    // Close and reset peers_[idx] fd. Must be called with conn_mutex_ held.
    void closePeerLocked(size_t idx);

    // Read from fd until '\n'. Returns the line (without '\n'), or "" on error.
    // No lock needed — each fd is only read by one thread at a time.
    static std::string recvLine(int fd);
};

} // namespace distributed

#endif
