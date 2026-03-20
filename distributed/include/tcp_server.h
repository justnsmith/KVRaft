#ifndef DISTRIBUTED_TCP_SERVER_H
#define DISTRIBUTED_TCP_SERVER_H

#include "raft_node.h"
#include "replication_types.h"
#include <atomic>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace distributed {

// TcpServer — client-facing gateway for the distributed KV store.
//
// Listens on config.client_port for plain-text commands, dispatches them
// through the RaftNode, and returns responses to the client.
//
// Wire protocol (newline-terminated lines):
//
//   Request:
//     GET <key>\n
//     PUT <key> <value>\n      (value is the rest of the line)
//     DELETE <key>\n
//
//   Response:
//     +<value>\n               GET hit
//     +OK\n                    PUT / DELETE committed
//     -ERR NOT_FOUND\n         GET miss
//     -ERR NOT_LEADER <host>:<port>\n   write (or linearizable read) on a follower
//     -ERR REPLICATION_FAILED\n         leader could not commit (stepped down, etc.)
//     -ERR <message>\n         other errors
//
// Role semantics:
//   LEADER  — writes go through RaftNode::replicate(); reads are served from
//             the local engine (STALE) or after a heartbeat round (LINEARIZABLE).
//   FOLLOWER — writes are rejected with NOT_LEADER; stale reads are served
//              from the local engine; linearizable reads are rejected with
//              NOT_LEADER so the client can retry against the leader.
//   CANDIDATE — all requests are rejected with NOT_LEADER (leader unknown).

class TcpServer {
  public:
    // get_fn — called to serve a read from the local engine.
    //   Returns the value string on hit, std::nullopt on miss.
    using GetFn = std::function<std::optional<std::string>(const std::string &key)>;

    TcpServer(RaftNode &raft, GetFn get_fn, const ReplicationConfig &config);
    ~TcpServer();

    // Bind the listen socket and start the accept loop.  Throws std::runtime_error
    // if the socket cannot be bound.
    void start();

    // Signal shutdown, close the listen socket, and wait for the accept thread.
    // Active connection threads are given up to ~1 s to notice the close.
    void stop();

  private:
    RaftNode       &raft_;
    GetFn           get_fn_;
    uint16_t        client_port_;
    ReadConsistency read_consistency_;

    int                      listen_fd_{-1};
    std::atomic<bool>        shutdown_{false};
    std::thread              accept_thread_;

    // Track open connection fds so stop() can close them.
    std::mutex               conn_mutex_;
    std::vector<int>         conn_fds_;

    void acceptLoop();
    void handleConnection(int client_fd);

    // Remove fd from conn_fds_ after the connection is done.
    void unregisterConn(int client_fd);

    // Parse and execute one command line; return the response string.
    std::string dispatch(const std::string &line);
};

} // namespace distributed

#endif
