#ifndef DISTRIBUTED_RAFT_NODE_H
#define DISTRIBUTED_RAFT_NODE_H

#include "cluster_persistence.h"
#include "raft_persistence.h"
#include "raft_rpc.h"
#include "replication_types.h"
#include "snapshot.h"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <mutex>
#include <random>
#include <thread>
#include <vector>

namespace distributed {

// Unified Raft state machine.
//
// Phase 3.1: election timeout — when a follower or candidate doesn't hear
// from a leader within a randomised window (150-300 ms), it starts an
// election: increments its term, transitions to CANDIDATE, votes for
// itself, and broadcasts RequestVote to every peer.
//
// The class owns all Raft-persistent and volatile state, the RPC client
// layer, and the inbound listener.  A single raft_mutex_ serialises
// state-machine transitions so there is no in-memory split-brain.

class RaftNode {
  public:
    using ApplyCallback = std::function<void(const LogEntry &)>;

    // Callback to capture the current state-machine state as a KV map.
    // Called by the leader when creating a snapshot for log compaction.
    using SnapshotCreateCallback = std::function<std::map<std::string, std::string>()>;

    // Callback to replace the state-machine state with a snapshot.
    // Called on a follower when it receives an InstallSnapshot RPC.
    using SnapshotInstallCallback = std::function<void(const std::map<std::string, std::string> &)>;

    explicit RaftNode(const ReplicationConfig &config,
                      const std::string &data_dir);
    ~RaftNode();

    void start();
    void stop();

    // --- accessors (thread-safe) -------------------------------------------

    NodeRole role() const;
    uint64_t currentTerm() const;
    int32_t  votedFor() const;
    uint32_t nodeId() const { return config_.node_id; }

    void setApplyCallback(ApplyCallback cb);
    void setSnapshotCallbacks(SnapshotCreateCallback create_cb,
                              SnapshotInstallCallback install_cb);

    // Index of the highest log entry applied to the state machine (thread-safe).
    uint64_t lastApplied() const;

    // Snapshot metadata accessors (thread-safe).
    uint64_t lastSnapshotIndex() const;
    uint64_t lastSnapshotTerm() const;

    // Returns "host:client_port" of the current leader so clients can redirect.
    // Returns "" when this node is the leader or the leader is unknown.
    std::string leaderHostPort() const;

    // Linearizable-read helper: sends a round of empty AppendEntries to all
    // peers and returns true if a majority acknowledged (confirming this node
    // is still the leader).  Returns false immediately if not LEADER or if the
    // node steps down during the round.
    bool verifyLeadership();

    // Append entry to the leader's log and replicate to a majority of peers.
    // Blocks until a quorum acks or replication fails (stepped down, network).
    // Returns true when the entry is committed (commit_index advanced to
    // entry.index).  Must only be called on a LEADER node.
    bool replicate(LogEntry entry);

    // Called by the inbound RPC listener when an AppendEntries arrives.
    // Resets the election timer so the node stays a follower.
    AppendEntriesReply handleAppendEntries(const AppendEntriesArgs &args);

    // Called by the inbound RPC listener when a RequestVote arrives.
    RequestVoteReply handleRequestVote(const RequestVoteArgs &args);

    // Called by the inbound RPC listener when an InstallSnapshot arrives.
    InstallSnapshotReply handleInstallSnapshot(const InstallSnapshotArgs &args);

    // Manually trigger a snapshot at the current last_applied index.
    // Primarily useful for testing.
    void takeSnapshot();

  private:
    // --- configuration -----------------------------------------------------
    ReplicationConfig config_;

    // --- Raft state (protected by raft_mutex_) -----------------------------
    mutable std::mutex raft_mutex_;

    NodeRole            role_{NodeRole::FOLLOWER};
    int32_t             current_leader_id_{-1}; // node_id of known leader; -1 = unknown
    RaftPersistentState persistent_state_;   // current_term, voted_for
    RaftVolatileState   volatile_state_;     // commit_index, last_applied
    RaftLeaderState     leader_state_;       // next_index, match_index

    std::vector<LogEntry> log_;

    // --- snapshot state (protected by raft_mutex_) -------------------------
    uint64_t last_snapshot_index_{0}; // last log entry included in snapshot
    uint64_t last_snapshot_term_{0};  // term of last_snapshot_index_

    // --- persistence -------------------------------------------------------
    RaftPersistence     persistence_;
    ClusterPersistence  cluster_persistence_;
    SnapshotManager     snapshot_manager_;

    // --- RPC client --------------------------------------------------------
    RaftRPC rpc_;

    // --- election timer ----------------------------------------------------
    std::thread        election_thread_;
    std::atomic<bool>  shutdown_{false};
    std::condition_variable election_cv_;
    std::mutex              election_cv_mutex_; // guards the cv wait

    // Monotonic clock time at which the current election timeout expires.
    std::chrono::steady_clock::time_point election_deadline_;

    std::mt19937 rng_;

    static constexpr int kElectionTimeoutMinMs  = 150;
    static constexpr int kElectionTimeoutMaxMs  = 300;
    static constexpr int kHeartbeatIntervalMs   = 50;
    static constexpr int kMaxReplicateRetries   = 10;
    static constexpr uint64_t kSnapshotThreshold = 10000;

    // --- inbound listener --------------------------------------------------
    std::thread listener_thread_;
    int listen_fd_ = -1;

    // Track per-connection threads so stop() can join them (avoids
    // use-after-free from detached threads accessing a destroyed RaftNode).
    std::mutex conn_threads_mutex_;
    std::vector<std::thread> conn_threads_;
    std::vector<int> conn_fds_; // parallel to conn_threads_

    // --- apply thread ------------------------------------------------------
    std::thread apply_thread_;
    std::condition_variable apply_cv_;
    ApplyCallback apply_callback_;
    SnapshotCreateCallback  snapshot_create_cb_;
    SnapshotInstallCallback snapshot_install_cb_;

    // --- internal helpers --------------------------------------------------

    // Pick a new random election deadline from now.
    void resetElectionDeadline();                 // caller must hold raft_mutex_
    void resetElectionDeadlineLocked();           // used when lock already held

    // Election timer loop — runs on election_thread_.
    void electionTimerLoop();

    // Start a new election: increment term, become CANDIDATE, vote for self,
    // broadcast RequestVote RPCs to all peers.
    void startElection();                         // acquires raft_mutex_ internally

    // Transition to follower, updating term if needed.  Caller must hold
    // raft_mutex_.
    void becomeFollowerLocked(uint64_t term);

    // Send empty AppendEntries (heartbeats) to all peers in parallel.
    // Handles step-down if any peer replies with a higher term.
    void sendHeartbeats();

    // Persist current_term and voted_for to disk.  Caller must hold raft_mutex_.
    void persistStateLocked();

    // Inbound RPC listener loop.
    void listenerLoop();
    void handleConnection(int client_fd);
    void dispatchMessage(int client_fd, const std::string &line);

    // Apply loop.
    void applyLoop();

    // Build RequestVoteArgs from current state.  Caller must hold raft_mutex_.
    RequestVoteArgs buildRequestVoteArgsLocked() const;

    // Replicate to a single peer, retrying with backed-up nextIndex on conflict.
    // Increments acks (atomic) when the peer confirms the entry.
    // Must be called without raft_mutex_ held.
    void replicateToPeer(size_t peer_idx, std::atomic<int> &acks);

    // --- snapshot helpers --------------------------------------------------

    // Last log index / term accounting for snapshot state.
    // Caller must hold raft_mutex_.
    uint64_t lastLogIndexLocked() const;
    uint64_t lastLogTermLocked() const;

    // Return the term of the log entry at |index|, checking the snapshot
    // boundary first.  Returns nullopt if the entry has been compacted away
    // and is not the snapshot boundary.  Caller must hold raft_mutex_.
    std::optional<uint64_t> logTermAtLocked(uint64_t index) const;

    // Discard all log entries with index <= snapshot_index.
    // Caller must hold raft_mutex_.
    void compactLogLocked(uint64_t snapshot_index);

    // Send the latest snapshot to a lagging peer.
    // Must be called without raft_mutex_ held.
    void sendSnapshotToPeer(size_t peer_idx);

    // Take a snapshot at the given index/term, persist it, and compact the log.
    // Caller must hold raft_mutex_ and pass the entry's index and term.
    void takeSnapshotLocked(uint64_t index, uint64_t term);
};

} // namespace distributed

#endif
