#ifndef DISTRIBUTED_REPLICATION_TYPES_H
#define DISTRIBUTED_REPLICATION_TYPES_H

#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

namespace distributed {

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
    std::string host;
    uint16_t port;
    int socket_fd = -1;
    bool connected = false;
};

struct ReplicationConfig {
    uint32_t node_id;
    NodeRole role;
    std::string host;
    uint16_t replication_port;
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

} // namespace distributed

#endif
