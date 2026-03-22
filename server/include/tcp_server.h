#ifndef TCP_SERVER_H
#define TCP_SERVER_H
#include "engine.h"
#include "metrics_server.h"
#include "protocol.h"
#include "replication_types.h"
#include "raft_node.h"
#include <atomic>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <vector>

namespace kv {

class ThreadPool {
  public:
    explicit ThreadPool(size_t num_threads);
    ~ThreadPool();
    void submit(std::function<void()> task);
    void shutdown();
    size_t queueSize() const;

  private:
    void workerLoop();
    std::vector<std::thread> workers_;
    std::queue<std::function<void()>> tasks_;
    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::atomic<bool> shutdown_{false};
};

// Per-peer configuration — maps a peer node to both its Raft RPC port and the
// client-facing port the TcpServer listens on (used for NOT_LEADER redirects).
struct PeerConfig {
    uint32_t    node_id          = 0;
    std::string host;
    uint16_t    replication_port = 0; // Raft RPC listener
    uint16_t    client_port      = 0; // Client-facing TcpServer port
};

struct ServerConfig {
    std::string host             = "127.0.0.1";
    uint16_t    port             = 9000;   // client-facing port
    int         num_threads      = 4;
    std::string data_dir         = "data";
    size_t      cache_size       = 1000;
    int         accept_timeout_ms = 1000;
    size_t      max_connections  = 1000;

    uint32_t    node_id          = 0;
    uint16_t    replication_port = 0;
    uint16_t    metrics_port     = 9090; // Prometheus metrics HTTP port
    distributed::ReadConsistency read_consistency = distributed::ReadConsistency::STALE;

    std::vector<PeerConfig> peers;
};

class TcpServer {
  public:
    explicit TcpServer(const ServerConfig &config);
    ~TcpServer();

    void run();
    void shutdown();
    StorageEngine &engine();
    size_t activeConnections() const;

  private:
    void acceptLoop();
    void handleClient(int client_fd);
    Response executeCommand(const Request &req);
    void applyLogEntry(const distributed::LogEntry &entry);
    static void setSocketTimeout(int fd, int timeout_ms);

    ServerConfig config_;
    std::unique_ptr<StorageEngine> engine_;
    std::unique_ptr<ThreadPool> thread_pool_;

    // Unified Raft node — handles leader election, log replication, and
    // heartbeats.  Replaces the old separate Leader / Follower instances.
    std::unique_ptr<distributed::RaftNode> raft_node_;

    // Prometheus metrics HTTP server (serves /metrics endpoint).
    std::unique_ptr<metrics::MetricsServer> metrics_server_;

    int server_fd_ = -1;
    std::atomic<bool> running_{false};
    std::atomic<size_t> active_connections_{0};
};

} // namespace kv
#endif
