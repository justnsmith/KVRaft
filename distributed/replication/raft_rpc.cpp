#include "raft_rpc.h"
#include <arpa/inet.h>
#include <cstring>
#include <iostream>
#include <netdb.h>
#include <sys/socket.h>
#include <unistd.h>

namespace distributed {

RaftRPC::RaftRPC(const std::vector<PeerInfo> &peers) : peers_(peers), peer_fds_(peers.size(), -1) {
    peer_send_mutexes_.reserve(peers.size());
    for (size_t i = 0; i < peers.size(); ++i) {
        peer_send_mutexes_.push_back(std::make_unique<std::mutex>());
    }
}

RaftRPC::~RaftRPC() {
    stop();
}

void RaftRPC::stop() {
    shutdown_ = true;
    std::lock_guard<std::mutex> lock(conn_mutex_);
    for (size_t i = 0; i < peer_fds_.size(); ++i) {
        closePeerLocked(i);
    }
}

void RaftRPC::connectToPeers() {
    std::lock_guard<std::mutex> lock(conn_mutex_);
    for (size_t i = 0; i < peers_.size(); ++i) {
        if (peer_fds_[i] >= 0) {
            continue; // already connected
        }
        ensureConnectedLocked(i);
    }
}

bool RaftRPC::ensureConnectedLocked(size_t idx) {
    const PeerInfo &peer = peers_[idx];

    int sock = ::socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        std::cerr << "[RaftRPC] Failed to create socket for " << peer.host << ":" << peer.port
                  << " — " << strerror(errno) << std::endl;
        return false;
    }

    // Match the 1-second send/recv timeout used by LogShipper so that a
    // slow or dead peer doesn't block an election or heartbeat indefinitely.
    struct timeval timeout{1, 0};
    setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
    setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));

    struct addrinfo hints{}, *result;
    hints.ai_family   = AF_INET;
    hints.ai_socktype = SOCK_STREAM;

    std::string port_str = std::to_string(peer.port);
    int status = getaddrinfo(peer.host.c_str(), port_str.c_str(), &hints, &result);
    if (status != 0) {
        std::cerr << "[RaftRPC] getaddrinfo failed for " << peer.host << ": " << gai_strerror(status) << std::endl;
        ::close(sock);
        return false;
    }

    if (::connect(sock, result->ai_addr, result->ai_addrlen) < 0) {
        std::cerr << "[RaftRPC] Connect failed to " << peer.host << ":" << peer.port
                  << " — " << strerror(errno) << std::endl;
        freeaddrinfo(result);
        ::close(sock);
        return false;
    }

    freeaddrinfo(result);
    peer_fds_[idx] = sock;
    std::cout << "[RaftRPC] Connected to " << peer.host << ":" << peer.port
              << " (fd=" << sock << ")" << std::endl;
    return true;
}

void RaftRPC::closePeerLocked(size_t idx) {
    if (peer_fds_[idx] >= 0) {
        ::close(peer_fds_[idx]);
        peer_fds_[idx] = -1;
    }
}

// ── Send helpers ──────────────────────────────────────────────────────────────

// Read one '\n'-terminated line from fd. Returns "" on any error.
std::string RaftRPC::recvLine(int fd) {
    std::string result;
    char byte;
    while (true) {
        ssize_t n = ::recv(fd, &byte, 1, 0);
        if (n <= 0)
            return "";
        if (byte == '\n')
            return result;
        result += byte;
    }
}

// ── Public RPC methods ────────────────────────────────────────────────────────

std::optional<RequestVoteReply> RaftRPC::sendRequestVote(size_t peer_idx, const RequestVoteArgs &args) {
    if (peer_idx >= peers_.size())
        return std::nullopt;

    // Per-peer send mutex: serialises the send+recv cycle so that concurrent
    // callers (heartbeat thread vs replicate thread) do not interleave
    // messages on the same TCP socket.
    std::lock_guard<std::mutex> send_lock(*peer_send_mutexes_[peer_idx]);

    // Grab (or open) the fd under lock, then release before blocking I/O.
    int fd;
    {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        if (peer_fds_[peer_idx] < 0 && !ensureConnectedLocked(peer_idx))
            return std::nullopt;
        fd = peer_fds_[peer_idx];
    }

    std::string msg = frameRaftMessage(RaftMessageType::REQUEST_VOTE, args.serialize()) + "\n";
    if (::send(fd, msg.data(), msg.size(), 0) <= 0) {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        closePeerLocked(peer_idx);
        return std::nullopt;
    }

    std::string reply_line = recvLine(fd);
    if (reply_line.empty() || peekRaftMessageType(reply_line) != RaftMessageType::REQUEST_VOTE_REPLY) {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        closePeerLocked(peer_idx);
        return std::nullopt;
    }

    try {
        return RequestVoteReply::deserialize(reply_line.substr(1));
    } catch (const std::exception &) {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        closePeerLocked(peer_idx);
        return std::nullopt;
    }
}

std::optional<AppendEntriesReply> RaftRPC::sendAppendEntries(size_t peer_idx, const AppendEntriesArgs &args) {
    if (peer_idx >= peers_.size())
        return std::nullopt;

    std::lock_guard<std::mutex> send_lock(*peer_send_mutexes_[peer_idx]);

    int fd;
    {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        if (peer_fds_[peer_idx] < 0 && !ensureConnectedLocked(peer_idx))
            return std::nullopt;
        fd = peer_fds_[peer_idx];
    }

    std::string msg = frameRaftMessage(RaftMessageType::APPEND_ENTRIES, args.serialize()) + "\n";
    if (::send(fd, msg.data(), msg.size(), 0) <= 0) {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        closePeerLocked(peer_idx);
        return std::nullopt;
    }

    std::string reply_line = recvLine(fd);
    if (reply_line.empty() || peekRaftMessageType(reply_line) != RaftMessageType::APPEND_ENTRIES_REPLY) {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        closePeerLocked(peer_idx);
        return std::nullopt;
    }

    try {
        return AppendEntriesReply::deserialize(reply_line.substr(1));
    } catch (const std::exception &) {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        closePeerLocked(peer_idx);
        return std::nullopt;
    }
}

std::optional<InstallSnapshotReply> RaftRPC::sendInstallSnapshot(size_t peer_idx, const InstallSnapshotArgs &args) {
    if (peer_idx >= peers_.size())
        return std::nullopt;

    std::lock_guard<std::mutex> send_lock(*peer_send_mutexes_[peer_idx]);

    int fd;
    {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        if (peer_fds_[peer_idx] < 0 && !ensureConnectedLocked(peer_idx))
            return std::nullopt;
        fd = peer_fds_[peer_idx];
    }

    std::string msg = frameRaftMessage(RaftMessageType::INSTALL_SNAPSHOT, args.serialize()) + "\n";

    // InstallSnapshot payloads can be large — send in a loop to handle
    // partial writes from the kernel.
    size_t total_sent = 0;
    while (total_sent < msg.size()) {
        ssize_t n = ::send(fd, msg.data() + total_sent, msg.size() - total_sent, 0);
        if (n <= 0) {
            std::lock_guard<std::mutex> lock(conn_mutex_);
            closePeerLocked(peer_idx);
            return std::nullopt;
        }
        total_sent += static_cast<size_t>(n);
    }

    std::string reply_line = recvLine(fd);
    if (reply_line.empty() || peekRaftMessageType(reply_line) != RaftMessageType::INSTALL_SNAPSHOT_REPLY) {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        closePeerLocked(peer_idx);
        return std::nullopt;
    }

    try {
        return InstallSnapshotReply::deserialize(reply_line.substr(1));
    } catch (const std::exception &) {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        closePeerLocked(peer_idx);
        return std::nullopt;
    }
}

} // namespace distributed
