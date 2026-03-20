#include "../include/tcp_server.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <iostream>
#include <sstream>
#include <stdexcept>

namespace distributed {

// ── helpers ─────────────────────────────────────────────────────────────────

// Read one '\n'-terminated line from fd into out.
// Returns false on EOF or error.
static bool readLine(int fd, std::string &out) {
    out.clear();
    char ch;
    while (true) {
        ssize_t n = recv(fd, &ch, 1, 0);
        if (n <= 0) return false;
        if (ch == '\n') return true;
        if (ch != '\r') out += ch;
    }
}

// Send a response line (appends '\n').
static void sendLine(int fd, const std::string &line) {
    std::string msg = line + "\n";
    send(fd, msg.c_str(), msg.size(), 0);
}

// Split a line into tokens on spaces (max_tokens limits splitting;
// the last token captures the rest of the line including spaces).
static std::vector<std::string> tokenize(const std::string &line, int max_tokens) {
    std::vector<std::string> tokens;
    std::istringstream ss(line);
    std::string tok;
    while ((int)tokens.size() < max_tokens - 1 && ss >> tok) {
        tokens.push_back(tok);
    }
    // Remainder of line becomes the last token (preserves spaces in values).
    std::string rest;
    if (std::getline(ss, rest)) {
        // Trim leading space that getline left after the last >> extraction.
        if (!rest.empty() && rest[0] == ' ') rest.erase(0, 1);
        if (!rest.empty()) tokens.push_back(rest);
    }
    return tokens;
}

// ── TcpServer ────────────────────────────────────────────────────────────────

TcpServer::TcpServer(RaftNode &raft, GetFn get_fn, const ReplicationConfig &config)
    : raft_(raft),
      get_fn_(std::move(get_fn)),
      client_port_(config.client_port),
      read_consistency_(config.read_consistency) {}

TcpServer::~TcpServer() { stop(); }

void TcpServer::start() {
    listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) throw std::runtime_error("TcpServer: socket() failed");

    int opt = 1;
    setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port        = htons(client_port_);

    if (bind(listen_fd_, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) < 0)
        throw std::runtime_error("TcpServer: bind() failed on port "
                                 + std::to_string(client_port_) + ": " + strerror(errno));

    if (listen(listen_fd_, /*backlog=*/64) < 0)
        throw std::runtime_error("TcpServer: listen() failed");

    accept_thread_ = std::thread(&TcpServer::acceptLoop, this);
    std::cout << "[TcpServer] Listening on port " << client_port_ << std::endl;
}

void TcpServer::stop() {
    if (shutdown_.exchange(true)) return;  // already stopped

    // Unblock accept().
    if (listen_fd_ >= 0) {
        ::shutdown(listen_fd_, SHUT_RDWR);
        close(listen_fd_);
        listen_fd_ = -1;
    }

    // Close all open client connections so their threads notice EOF.
    {
        std::lock_guard<std::mutex> lk(conn_mutex_);
        for (int fd : conn_fds_) {
            ::shutdown(fd, SHUT_RDWR);
            close(fd);
        }
        conn_fds_.clear();
    }

    if (accept_thread_.joinable()) accept_thread_.join();
}

void TcpServer::acceptLoop() {
    while (!shutdown_) {
        sockaddr_in peer_addr{};
        socklen_t   peer_len = sizeof(peer_addr);
        int client_fd = accept(listen_fd_,
                               reinterpret_cast<sockaddr *>(&peer_addr), &peer_len);
        if (client_fd < 0) {
            if (!shutdown_) {
                std::cerr << "[TcpServer] accept() error: " << strerror(errno) << std::endl;
            }
            break;
        }

        {
            std::lock_guard<std::mutex> lk(conn_mutex_);
            conn_fds_.push_back(client_fd);
        }

        // Spawn a detached thread for this connection.
        std::thread([this, client_fd] {
            handleConnection(client_fd);
            unregisterConn(client_fd);
            close(client_fd);
        }).detach();
    }
}

void TcpServer::handleConnection(int client_fd) {
    std::string line;
    while (!shutdown_ && readLine(client_fd, line)) {
        if (line.empty()) continue;
        std::string response = dispatch(line);
        sendLine(client_fd, response);
    }
}

void TcpServer::unregisterConn(int client_fd) {
    std::lock_guard<std::mutex> lk(conn_mutex_);
    conn_fds_.erase(std::remove(conn_fds_.begin(), conn_fds_.end(), client_fd),
                    conn_fds_.end());
}

std::string TcpServer::dispatch(const std::string &line) {
    // Tokenize: GET needs 1 arg, PUT needs 2 (key + rest-of-line for value),
    // DELETE needs 1 arg.
    auto tokens = tokenize(line, 3);
    if (tokens.empty()) return "-ERR empty command";

    const std::string &cmd = tokens[0];

    // ── GET ──────────────────────────────────────────────────────────────────
    if (cmd == "GET") {
        if (tokens.size() < 2) return "-ERR GET requires a key";
        const std::string &key = tokens[1];

        NodeRole role = raft_.role();

        if (read_consistency_ == ReadConsistency::LINEARIZABLE) {
            // Only a confirmed leader may serve a linearizable read.
            if (role != NodeRole::LEADER) {
                std::string lhp = raft_.leaderHostPort();
                if (!lhp.empty()) return "-ERR NOT_LEADER " + lhp;
                return "-ERR NOT_LEADER unknown";
            }
            // Confirm we are still the leader before reading.
            if (!raft_.verifyLeadership()) {
                std::string lhp = raft_.leaderHostPort();
                if (!lhp.empty()) return "-ERR NOT_LEADER " + lhp;
                return "-ERR NOT_LEADER unknown";
            }
        }
        // STALE reads are served from the local engine on any role.

        auto val = get_fn_(key);
        if (!val) return "-ERR NOT_FOUND";
        return "+" + *val;
    }

    // ── PUT ──────────────────────────────────────────────────────────────────
    if (cmd == "PUT") {
        if (tokens.size() < 3) return "-ERR PUT requires a key and value";
        const std::string &key   = tokens[1];
        const std::string &value = tokens[2];

        if (raft_.role() != NodeRole::LEADER) {
            std::string lhp = raft_.leaderHostPort();
            if (!lhp.empty()) return "-ERR NOT_LEADER " + lhp;
            return "-ERR NOT_LEADER unknown";
        }

        LogEntry entry;
        entry.op    = ReplicationOp::PUT;
        entry.key   = key;
        entry.value = value;

        if (!raft_.replicate(std::move(entry))) return "-ERR REPLICATION_FAILED";
        return "+OK";
    }

    // ── DELETE ───────────────────────────────────────────────────────────────
    if (cmd == "DELETE") {
        if (tokens.size() < 2) return "-ERR DELETE requires a key";
        const std::string &key = tokens[1];

        if (raft_.role() != NodeRole::LEADER) {
            std::string lhp = raft_.leaderHostPort();
            if (!lhp.empty()) return "-ERR NOT_LEADER " + lhp;
            return "-ERR NOT_LEADER unknown";
        }

        LogEntry entry;
        entry.op  = ReplicationOp::DELETE;
        entry.key = key;

        if (!raft_.replicate(std::move(entry))) return "-ERR REPLICATION_FAILED";
        return "+OK";
    }

    return "-ERR unknown command '" + cmd + "'";
}

} // namespace distributed
