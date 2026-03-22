#ifndef DISTRIBUTED_REPLICATION_TYPES_H
#define DISTRIBUTED_REPLICATION_TYPES_H

#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

// Raft RPC message type tag — first byte of every framed message on the wire.
// Lets the receiver dispatch to the correct handler before deserializing.
//
// Frame layout (newline-terminated):
//   [ 1-byte RaftMessageType ][ serialized payload ]\n

namespace distributed {

// ── Raft wire protocol ────────────────────────────────────────────────────────

enum class RaftMessageType : uint8_t {
    APPEND_ENTRIES         = 1,
    APPEND_ENTRIES_REPLY   = 2,
    REQUEST_VOTE           = 3,
    REQUEST_VOTE_REPLY     = 4,
    INSTALL_SNAPSHOT        = 5,
    INSTALL_SNAPSHOT_REPLY  = 6,
};

// Prepend a 1-byte type tag to a serialized Raft payload.
inline std::string frameRaftMessage(RaftMessageType type, const std::string &payload) {
    std::string framed;
    framed.reserve(1 + payload.size());
    framed += static_cast<char>(static_cast<uint8_t>(type));
    framed += payload;
    return framed;
}

// Read the type tag from the first byte of a framed message.
inline RaftMessageType peekRaftMessageType(const std::string &framed) {
    return static_cast<RaftMessageType>(static_cast<uint8_t>(framed[0]));
}

// ── Raft node state ───────────────────────────────────────────────────────────

enum class NodeRole : uint8_t { LEADER = 0, FOLLOWER = 1, CANDIDATE = 2 };

enum class ReplicationOp : uint8_t { PUT = 1, DELETE = 2 };

struct LogEntry {
    uint64_t term;
    uint64_t index;
    ReplicationOp op;
    std::string key;
    std::string value;

    std::string serialize() const;
    static LogEntry deserialize(const std::string &data);
};

struct ReplicationMessage {
    uint64_t term;
    uint64_t leader_commit;
    std::vector<LogEntry> entries;

    std::string serialize() const;
    static ReplicationMessage deserialize(const std::string &data);
};

struct PeerInfo {
    uint32_t node_id = 0;
    std::string host;
    uint16_t port;        // replication port (Raft RPC)
    uint16_t client_port; // client-facing port (TcpServer)
    int socket_fd = -1;
    bool connected = false;
};

// Read semantics for GET requests served by TcpServer.
//   STALE        — serve directly from the local engine; fast but may return
//                  a slightly stale value if the node is a replica.
//   LINEARIZABLE — leader sends a heartbeat round before serving; confirms it
//                  is still the leader, satisfying linearizability.
enum class ReadConsistency : uint8_t { STALE = 0, LINEARIZABLE = 1 };

struct ReplicationConfig {
    uint32_t node_id;
    NodeRole role;
    std::string host;
    uint16_t replication_port; // Raft RPC listener
    uint16_t client_port = 0;  // TcpServer listener
    ReadConsistency read_consistency = ReadConsistency::STALE;
    std::vector<PeerInfo> peers;
};

// Raft §5.1 — Persistent state on all servers.
// Must be written to stable storage before responding to any RPC.
struct RaftPersistentState {
    uint64_t current_term = 0; // Latest term this server has seen (monotonically increasing)
    int32_t voted_for = -1;    // node_id voted for in current term; -1 means no vote cast
    // The replicated log ([]LogEntry) is owned by the node directly, not here,
    // because its entries are large and accessed frequently.
};

// Raft §5.1 — Volatile state on all servers.
// Reinitialized to 0 on restart.
struct RaftVolatileState {
    uint64_t commit_index = 0; // Index of highest log entry known to be committed
    uint64_t last_applied = 0; // Index of highest log entry applied to the state machine
};

// Raft §5.1 — Volatile state on leaders only.
// Reinitialized after every election. Keyed by peer node_id.
struct RaftLeaderState {
    // next_index[peer]: index of the next log entry to send to that peer.
    // Initialized to leader's (last log index + 1) after election.
    std::unordered_map<uint32_t, uint64_t> next_index;

    // match_index[peer]: index of the highest log entry known to be replicated on that peer.
    // Initialized to 0, advances monotonically.
    std::unordered_map<uint32_t, uint64_t> match_index;
};

// ── Raft §5.2 — RequestVote RPC ──────────────────────────────────────────────

// Sent by a CANDIDATE to gather votes.
struct RequestVoteArgs {
    uint64_t term;           // candidate's current term
    uint32_t candidate_id;   // node_id of the candidate requesting the vote
    uint64_t last_log_index; // index of candidate's last log entry
    uint64_t last_log_term;  // term  of candidate's last log entry

    std::string serialize() const;
    static RequestVoteArgs deserialize(const std::string &data);
};

// Response from a potential voter.
struct RequestVoteReply {
    uint64_t term;       // receiver's current term (so candidate can update itself)
    bool vote_granted;   // true when the candidate received this node's vote

    std::string serialize() const;
    static RequestVoteReply deserialize(const std::string &data);
};

// ── Raft §5.3 — AppendEntries RPC ────────────────────────────────────────────

// Sent by the LEADER for log replication and as a heartbeat (entries empty).
struct AppendEntriesArgs {
    uint64_t term;           // leader's current term
    uint32_t leader_id;      // so followers can redirect clients
    uint64_t prev_log_index; // index of log entry immediately preceding new ones
    uint64_t prev_log_term;  // term  of prev_log_index entry
    std::vector<LogEntry> entries; // empty for heartbeat
    uint64_t leader_commit;  // leader's commitIndex

    std::string serialize() const;
    static AppendEntriesArgs deserialize(const std::string &data);
};

// Response from a follower.
// conflict_index / conflict_term implement the fast backup optimisation from
// the extended Raft paper: when success==false the leader can skip backward by
// an entire conflicting term rather than one entry at a time.
struct AppendEntriesReply {
    uint64_t term;           // receiver's current term (so leader can step down)
    bool success;            // true if follower's log matched prevLogIndex/prevLogTerm
    uint64_t conflict_index; // first index of the conflicting term (0 when success==true)
    uint64_t conflict_term;  // term of the conflicting entry       (0 when success==true)

    std::string serialize() const;
    static AppendEntriesReply deserialize(const std::string &data);
};

// ── Raft §7 — InstallSnapshot RPC ────────────────────────────────────────────

// Sent by the LEADER to bring a far-behind follower up to date by
// transferring a point-in-time snapshot of the state machine.  Once
// installed, the follower discards its entire log up through
// last_included_index and resumes normal replication from there.

struct InstallSnapshotArgs {
    uint64_t term;                 // leader's current term
    uint32_t leader_id;            // so follower can redirect clients
    uint64_t last_included_index;  // the snapshot replaces all entries up through and including this index
    uint64_t last_included_term;   // term of last_included_index
    std::string data;              // serialized snapshot (all KV pairs)

    std::string serialize() const;
    static InstallSnapshotArgs deserialize(const std::string &data);
};

// Response from a follower that received (or rejected) a snapshot.
struct InstallSnapshotReply {
    uint64_t term;  // receiver's current term, for leader to update itself

    std::string serialize() const;
    static InstallSnapshotReply deserialize(const std::string &data);
};

} // namespace distributed

#endif
