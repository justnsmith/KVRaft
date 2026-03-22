#include "tcp_server.h"
#include "cluster_persistence.h"
#include "connection_handler.h"
#include "metrics.h"
#include "metrics_server.h"
#include "replication_types.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <stdexcept>

namespace kv {

// ── ThreadPool ───────────────────────────────────────────────────────────────

ThreadPool::ThreadPool(size_t num_threads) {
    workers_.reserve(num_threads);
    for (size_t i = 0; i < num_threads; ++i)
        workers_.emplace_back(&ThreadPool::workerLoop, this);
}

ThreadPool::~ThreadPool() { shutdown(); }

void ThreadPool::submit(std::function<void()> task) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (shutdown_.load()) {
            std::cerr << "[ThreadPool] Cannot submit task, pool is shutdown" << std::endl;
            return;
        }
        tasks_.push(std::move(task));
    }
    cv_.notify_one();
}

void ThreadPool::shutdown() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (shutdown_.exchange(true)) return;
    }
    cv_.notify_all();
    for (auto &w : workers_)
        if (w.joinable()) w.join();
}

// cppcheck-suppress unusedFunction
size_t ThreadPool::queueSize() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return tasks_.size();
}

void ThreadPool::workerLoop() {
    while (true) {
        std::function<void()> task;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            cv_.wait(lock, [this] { return shutdown_.load() || !tasks_.empty(); });
            if (shutdown_.load() && tasks_.empty()) return;
            if (!tasks_.empty()) {
                task = std::move(tasks_.front());
                tasks_.pop();
            }
        }
        if (task) {
            try { task(); }
            catch (const std::exception &e) {
                std::cerr << "[ThreadPool] Task exception: " << e.what() << std::endl;
            } catch (...) {
                std::cerr << "[ThreadPool] Unknown task exception" << std::endl;
            }
        }
    }
}

// ── TcpServer ────────────────────────────────────────────────────────────────

TcpServer::TcpServer(const ServerConfig &config)
    : config_(config),
      thread_pool_(std::make_unique<ThreadPool>(config.num_threads)) {

    // Ensure data directory exists.
    std::filesystem::create_directories(config_.data_dir);

    // Initialize storage engine.
    engine_ = std::make_unique<StorageEngine>(config_.data_dir, config_.cache_size);
    std::cout << "[Server] Storage engine initialized: " << config_.data_dir << std::endl;

    // Build distributed::ReplicationConfig from ServerConfig.
    if (config_.node_id > 0 && config_.replication_port > 0) {
        distributed::ReplicationConfig repl;
        repl.node_id          = config_.node_id;
        repl.host             = config_.host;
        repl.replication_port = config_.replication_port;
        repl.client_port      = config_.port;
        repl.read_consistency = config_.read_consistency;

        // If no peers were supplied in the config file, try the persisted list.
        std::vector<PeerConfig> peer_source = config_.peers;
        if (peer_source.empty()) {
            distributed::ClusterPersistence cp(config_.data_dir);
            auto loaded = cp.load();
            if (!loaded.empty()) {
                std::cout << "[Server] No peers in config; using persisted peer list ("
                          << loaded.size() << " peer(s))" << std::endl;
                for (const auto &p : loaded) {
                    PeerConfig pc;
                    pc.node_id          = p.node_id;
                    pc.host             = p.host;
                    pc.replication_port = p.port;
                    pc.client_port      = p.client_port;
                    peer_source.push_back(pc);
                }
            }
        }

        for (const auto &p : peer_source) {
            distributed::PeerInfo pi;
            pi.node_id      = p.node_id;
            pi.host         = p.host;
            pi.port         = p.replication_port;
            pi.client_port  = p.client_port;
            pi.socket_fd    = -1;
            pi.connected    = false;
            repl.peers.push_back(pi);
            std::cout << "[Server] Peer " << p.node_id << ": "
                      << p.host << "  repl=" << p.replication_port
                      << "  client=" << p.client_port << std::endl;
        }

        raft_node_ = std::make_unique<distributed::RaftNode>(repl, config_.data_dir);
        raft_node_->setApplyCallback(
            [this](const distributed::LogEntry &e) { applyLogEntry(e); });
        raft_node_->setSnapshotCallbacks(
            [this]() { return engine_->createSnapshot(); },
            [this](const std::map<std::string, std::string> &data) { engine_->installSnapshot(data); });

        std::cout << "[Server] RaftNode initialized (node_id=" << config_.node_id << ")" << std::endl;
    } else {
        std::cout << "[Server] Running in standalone mode (no node_id / replication_port)" << std::endl;
    }
}

TcpServer::~TcpServer() { shutdown(); }

void TcpServer::setSocketTimeout(int fd, int timeout_ms) {
    struct timeval tv;
    tv.tv_sec  = timeout_ms / 1000;
    tv.tv_usec = (timeout_ms % 1000) * 1000;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
}

// cppcheck-suppress unusedFunction
StorageEngine &TcpServer::engine() { return *engine_; }

// cppcheck-suppress unusedFunction
size_t TcpServer::activeConnections() const { return active_connections_.load(); }

void TcpServer::run() {
    server_fd_ = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd_ < 0)
        throw std::runtime_error("Failed to create socket: " + std::string(strerror(errno)));

    int opt = 1;
    setsockopt(server_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    setSocketTimeout(server_fd_, config_.accept_timeout_ms);

    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(config_.port);
    if (inet_pton(AF_INET, config_.host.c_str(), &addr.sin_addr) <= 0) {
        close(server_fd_);
        throw std::runtime_error("Invalid address: " + config_.host);
    }
    if (bind(server_fd_, reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)) < 0) {
        close(server_fd_);
        throw std::runtime_error("Failed to bind: " + std::string(strerror(errno)));
    }
    if (listen(server_fd_, SOMAXCONN) < 0) {
        close(server_fd_);
        throw std::runtime_error("Failed to listen: " + std::string(strerror(errno)));
    }

    running_.store(true);
    std::cout << "[Server] Listening on " << config_.host << ":" << config_.port << std::endl;

    if (raft_node_) raft_node_->start();

    // Start Prometheus metrics HTTP server.
    metrics_server_ = std::make_unique<metrics::MetricsServer>(config_.metrics_port);
    metrics_server_->start();

    std::cout << "[Server] Ready to accept connections" << std::endl;
    acceptLoop();
}

void TcpServer::shutdown() {
    if (!running_.exchange(false)) return;

    std::cout << "[Server] Shutting down..." << std::endl;

    if (metrics_server_) metrics_server_->stop();
    if (raft_node_) raft_node_->stop();

    if (server_fd_ >= 0) {
        ::shutdown(server_fd_, SHUT_RDWR);
        close(server_fd_);
        server_fd_ = -1;
    }
    if (thread_pool_) thread_pool_->shutdown();

    std::cout << "[Server] Shutdown complete" << std::endl;
}

void TcpServer::acceptLoop() {
    while (running_.load()) {
        struct sockaddr_in client_addr{};
        socklen_t client_len = sizeof(client_addr);
        int client_fd = accept(server_fd_,
                               reinterpret_cast<struct sockaddr *>(&client_addr), &client_len);
        if (client_fd < 0) {
            if (!running_.load()) break;
            if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) continue;
            std::cerr << "[Server] Accept failed: " << strerror(errno) << std::endl;
            continue;
        }

        if (active_connections_.load() >= config_.max_connections) {
            std::cerr << "[Server] Connection limit reached" << std::endl;
            close(client_fd);
            continue;
        }

        setSocketTimeout(client_fd, 30000);
        active_connections_++;
        metrics::Registry::instance().connections_total.inc();
        metrics::Registry::instance().connections_active.inc();
        thread_pool_->submit([this, client_fd]() {
            try { handleClient(client_fd); }
            catch (const std::exception &e) {
                std::cerr << "[Server] Client handler exception: " << e.what() << std::endl;
            }
            close(client_fd);
            active_connections_--;
            metrics::Registry::instance().connections_active.dec();
        });
    }
}

void TcpServer::handleClient(int client_fd) {
    auto executor = [this](const Request &req) { return executeCommand(req); };
    ConnectionHandler handler(client_fd, executor);
    handler.run();
}

Response TcpServer::executeCommand(const Request &req) {
    try {
        // ── writes ────────────────────────────────────────────────────────────
        if (req.type == CommandType::PUT || req.type == CommandType::DELETE) {
            auto &reg = metrics::Registry::instance();
            bool is_put = (req.type == CommandType::PUT);
            auto &latency = is_put ? reg.cmd_put_latency : reg.cmd_delete_latency;
            auto &counter = is_put ? reg.cmd_put_total : reg.cmd_delete_total;
            auto &errors  = is_put ? reg.cmd_put_errors : reg.cmd_delete_errors;
            metrics::ScopedTimer timer(latency, &counter);

            if (!raft_node_) {
                // Standalone mode: apply directly.
                if (is_put) {
                    if (!engine_->put(req.key, req.value)) { errors.inc(); return Response::error("STORE_FAILED"); }
                    return Response::ok("STORED");
                } else {
                    if (!engine_->del(req.key)) { errors.inc(); return Response::error("DELETE_FAILED"); }
                    return Response::ok("DELETED");
                }
            }

            if (raft_node_->role() != distributed::NodeRole::LEADER) {
                errors.inc();
                std::string lhp = raft_node_->leaderHostPort();
                std::string msg = lhp.empty() ? "NOT_LEADER unknown" : "NOT_LEADER " + lhp;
                return Response::error(msg);
            }

            distributed::LogEntry entry;
            entry.op    = is_put ? distributed::ReplicationOp::PUT
                                 : distributed::ReplicationOp::DELETE;
            entry.key   = req.key;
            entry.value = req.value;

            if (!raft_node_->replicate(std::move(entry))) {
                errors.inc();
                return Response::error("REPLICATION_FAILED");
            }

            return Response::ok(is_put ? "STORED" : "DELETED");
        }

        // ── reads ─────────────────────────────────────────────────────────────
        if (req.type == CommandType::GET || req.type == CommandType::SCAN) {
            auto &reg = metrics::Registry::instance();
            bool is_get = (req.type == CommandType::GET);
            auto &latency = is_get ? reg.cmd_get_latency : reg.cmd_scan_latency;
            auto &counter = is_get ? reg.cmd_get_total : reg.cmd_scan_total;
            auto &errors  = is_get ? reg.cmd_get_errors : reg.cmd_scan_errors;
            metrics::ScopedTimer timer(latency, &counter);

            if (raft_node_ && config_.read_consistency == distributed::ReadConsistency::LINEARIZABLE) {
                if (raft_node_->role() != distributed::NodeRole::LEADER) {
                    errors.inc();
                    std::string lhp = raft_node_->leaderHostPort();
                    std::string msg = lhp.empty() ? "NOT_LEADER unknown" : "NOT_LEADER " + lhp;
                    return Response::error(msg);
                }
                if (!raft_node_->verifyLeadership()) {
                    errors.inc();
                    std::string lhp = raft_node_->leaderHostPort();
                    std::string msg = lhp.empty() ? "NOT_LEADER unknown" : "NOT_LEADER " + lhp;
                    return Response::error(msg);
                }
            }

            if (is_get) {
                Entry entry;
                bool found = engine_->get(req.key, entry);
                if (found && entry.type == EntryType::PUT)
                    return Response::okWithValue(entry.value);
                return Response::notFound();
            }

            // SCAN: req.key = startKey, req.value = endKey
            auto data = engine_->scan(req.key, req.value);
            std::vector<std::pair<std::string, std::string>> entries(data.begin(), data.end());
            return Response::scanResult(entries);
        }

        // ── other commands ────────────────────────────────────────────────────
        switch (req.type) {
        case CommandType::PING:
            return Response::ok("PONG");

        case CommandType::QUIT:
            return Response::ok("BYE");

        case CommandType::STATUS: {
            std::string s = "Node ID: " + std::to_string(config_.node_id) + "\n";
            if (raft_node_) {
                auto role = raft_node_->role();
                s += "Role: ";
                switch (role) {
                case distributed::NodeRole::LEADER:    s += "LEADER\n";    break;
                case distributed::NodeRole::FOLLOWER:  s += "FOLLOWER\n";  break;
                case distributed::NodeRole::CANDIDATE: s += "CANDIDATE\n"; break;
                }
                s += "Term: "         + std::to_string(raft_node_->currentTerm()) + "\n";
                s += "Last Applied: " + std::to_string(raft_node_->lastApplied()) + "\n";
            } else {
                s += "Role: STANDALONE\n";
            }
            s += "Active Connections: " + std::to_string(active_connections_.load());
            return Response::okWithValue(s);
        }

        default:
            return Response::error("UNKNOWN_COMMAND");
        }
    } catch (const std::exception &e) {
        std::cerr << "[Server] Command error: " << e.what() << std::endl;
        return Response::error("INTERNAL_ERROR");
    }
}

void TcpServer::applyLogEntry(const distributed::LogEntry &entry) {
    std::cout << "[Server] Applying entry index=" << entry.index
              << " op=" << (entry.op == distributed::ReplicationOp::PUT ? "PUT" : "DELETE")
              << " key=" << entry.key << std::endl;
    try {
        if (entry.op == distributed::ReplicationOp::PUT)
            engine_->put(entry.key, entry.value);
        else
            engine_->del(entry.key);
    } catch (const std::exception &e) {
        std::cerr << "[Server] Failed to apply entry: " << e.what() << std::endl;
    }
}

} // namespace kv
