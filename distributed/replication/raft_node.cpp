#include "raft_node.h"
#include <arpa/inet.h>
#include <cstring>
#include <iostream>
#include <sys/socket.h>
#include <unistd.h>

namespace distributed {

// ── construction / destruction ──────────────────────────────────────────────

RaftNode::RaftNode(const ReplicationConfig &config, const std::string &data_dir)
    : config_(config),
      persistence_(data_dir),
      rpc_(config.peers),
      rng_(std::random_device{}()) {

    // Restore persisted term/vote from the last run (or zero state on first boot).
    persistent_state_ = persistence_.load();

    std::cout << "[RaftNode " << config_.node_id << "] Initialized"
              << " term=" << persistent_state_.current_term
              << " votedFor=" << persistent_state_.voted_for
              << std::endl;
}

RaftNode::~RaftNode() {
    stop();
}

// ── public API ──────────────────────────────────────────────────────────────

void RaftNode::start() {
    // Connect outbound RPC channels to peers.
    rpc_.connectToPeers();

    // Set the first election deadline before spawning the timer thread.
    {
        std::lock_guard<std::mutex> lk(raft_mutex_);
        resetElectionDeadlineLocked();
    }

    // Open inbound listener socket.
    listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
        throw std::runtime_error("[RaftNode] Failed to create listener socket");
    }

    int opt = 1;
    setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(config_.replication_port);
    inet_pton(AF_INET, config_.host.c_str(), &addr.sin_addr);

    if (bind(listen_fd_, reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)) < 0) {
        close(listen_fd_);
        throw std::runtime_error("[RaftNode] Failed to bind replication port");
    }

    if (listen(listen_fd_, SOMAXCONN) < 0) {
        close(listen_fd_);
        throw std::runtime_error("[RaftNode] Failed to listen");
    }

    // Spawn threads.
    listener_thread_ = std::thread(&RaftNode::listenerLoop, this);
    election_thread_ = std::thread(&RaftNode::electionTimerLoop, this);
    apply_thread_    = std::thread(&RaftNode::applyLoop, this);

    std::cout << "[RaftNode " << config_.node_id << "] Started on "
              << config_.host << ":" << config_.replication_port << std::endl;
}

void RaftNode::stop() {
    shutdown_ = true;
    election_cv_.notify_all();
    apply_cv_.notify_all();

    if (listen_fd_ >= 0) {
        ::shutdown(listen_fd_, SHUT_RDWR);
        close(listen_fd_);
        listen_fd_ = -1;
    }

    rpc_.stop();

    if (listener_thread_.joinable())  listener_thread_.join();
    if (election_thread_.joinable())  election_thread_.join();
    if (apply_thread_.joinable())     apply_thread_.join();

    std::cout << "[RaftNode " << config_.node_id << "] Stopped" << std::endl;
}

// ── accessors ───────────────────────────────────────────────────────────────

NodeRole RaftNode::role() const {
    std::lock_guard<std::mutex> lk(raft_mutex_);
    return role_;
}

uint64_t RaftNode::currentTerm() const {
    std::lock_guard<std::mutex> lk(raft_mutex_);
    return persistent_state_.current_term;
}

int32_t RaftNode::votedFor() const {
    std::lock_guard<std::mutex> lk(raft_mutex_);
    return persistent_state_.voted_for;
}

void RaftNode::setApplyCallback(ApplyCallback cb) {
    apply_callback_ = std::move(cb);
}

// ── election timer ──────────────────────────────────────────────────────────

void RaftNode::resetElectionDeadlineLocked() {
    std::uniform_int_distribution<int> dist(kElectionTimeoutMinMs, kElectionTimeoutMaxMs);
    int timeout_ms = dist(rng_);
    election_deadline_ = std::chrono::steady_clock::now()
                       + std::chrono::milliseconds(timeout_ms);
}

void RaftNode::resetElectionDeadline() {
    std::lock_guard<std::mutex> lk(raft_mutex_);
    resetElectionDeadlineLocked();
}

void RaftNode::electionTimerLoop() {
    std::cout << "[RaftNode " << config_.node_id << "] Election timer started" << std::endl;

    while (!shutdown_) {
        // Determine current deadline.
        std::chrono::steady_clock::time_point deadline;
        NodeRole current_role;
        {
            std::lock_guard<std::mutex> lk(raft_mutex_);
            deadline = election_deadline_;
            current_role = role_;
        }

        // Leaders send periodic heartbeats instead of watching an election timer.
        if (current_role == NodeRole::LEADER) {
            sendHeartbeats();
            std::unique_lock<std::mutex> lk(election_cv_mutex_);
            election_cv_.wait_for(lk, std::chrono::milliseconds(kHeartbeatIntervalMs),
                                  [this] { return shutdown_.load(); });
            continue;
        }

        // Sleep until the deadline or until woken (e.g. by a heartbeat reset).
        {
            std::unique_lock<std::mutex> lk(election_cv_mutex_);
            election_cv_.wait_until(lk, deadline, [this] { return shutdown_.load(); });
        }

        if (shutdown_) break;

        // Check whether the deadline actually expired (vs spurious / reset wake).
        bool timed_out = false;
        {
            std::lock_guard<std::mutex> lk(raft_mutex_);
            if (std::chrono::steady_clock::now() >= election_deadline_
                && role_ != NodeRole::LEADER) {
                timed_out = true;
            }
        }

        if (timed_out) {
            startElection();
        }
    }

    std::cout << "[RaftNode " << config_.node_id << "] Election timer exiting" << std::endl;
}

// ── election ────────────────────────────────────────────────────────────────

void RaftNode::startElection() {
    RequestVoteArgs vote_args;
    uint64_t new_term;

    // Phase 1: transition to CANDIDATE under lock.
    {
        std::lock_guard<std::mutex> lk(raft_mutex_);

        persistent_state_.current_term++;
        new_term = persistent_state_.current_term;

        role_ = NodeRole::CANDIDATE;
        persistent_state_.voted_for = static_cast<int32_t>(config_.node_id);
        persistStateLocked();

        // Reset election timeout for this election round (in case of split vote).
        resetElectionDeadlineLocked();

        vote_args = buildRequestVoteArgsLocked();
    }

    std::cout << "[RaftNode " << config_.node_id << "] Starting election for term "
              << new_term << std::endl;

    // Phase 2: broadcast RequestVote RPCs to all peers (outside of lock).
    //
    // We send in parallel by spawning a thread per peer.  Each thread calls
    // the synchronous sendRequestVote and records its result.

    size_t peer_count = rpc_.peerCount();
    std::vector<std::thread> vote_threads;
    std::vector<std::optional<RequestVoteReply>> replies(peer_count);

    for (size_t i = 0; i < peer_count; ++i) {
        vote_threads.emplace_back([this, i, &vote_args, &replies] {
            replies[i] = rpc_.sendRequestVote(i, vote_args);
        });
    }

    for (auto &t : vote_threads) {
        t.join();
    }

    // Phase 3: tally votes.
    //
    // We already voted for ourselves, so start at 1.
    int votes_received = 1;
    int majority = static_cast<int>(peer_count + 1) / 2 + 1; // ⌊N/2⌋ + 1

    {
        std::lock_guard<std::mutex> lk(raft_mutex_);

        // If our state changed while RPCs were in flight, abort.
        if (role_ != NodeRole::CANDIDATE
            || persistent_state_.current_term != new_term) {
            return;
        }

        for (size_t i = 0; i < peer_count; ++i) {
            if (!replies[i]) continue;

            // If any peer has a higher term, step down immediately.
            if (replies[i]->term > persistent_state_.current_term) {
                becomeFollowerLocked(replies[i]->term);
                return;
            }

            if (replies[i]->vote_granted) {
                votes_received++;
            }
        }

        if (votes_received >= majority) {
            // Won the election — transition to LEADER.
            role_ = NodeRole::LEADER;

            // Initialise leader volatile state (Raft §5.3).
            // nextIndex[peer] = last log index + 1 (optimistic).
            // matchIndex[peer] = 0 (nothing confirmed yet).
            uint64_t last_log_index = log_.empty() ? 0 : log_.back().index;
            leader_state_ = {};
            for (const auto &peer : config_.peers) {
                leader_state_.next_index[peer.port]  = last_log_index + 1;
                leader_state_.match_index[peer.port] = 0;
            }

            std::cout << "[RaftNode " << config_.node_id << "] Won election for term "
                      << persistent_state_.current_term
                      << " (" << votes_received << "/" << (peer_count + 1) << " votes)"
                      << std::endl;
        } else {
            std::cout << "[RaftNode " << config_.node_id << "] Election for term "
                      << new_term << " inconclusive ("
                      << votes_received << "/" << (peer_count + 1) << " votes)"
                      << std::endl;
            // Election timer will fire again with a fresh random timeout
            // (already reset above), triggering a new election if no leader
            // emerges in the meantime.
            return;
        }
    }

    // Send initial heartbeats immediately (outside the lock) to establish
    // authority and prevent other nodes from starting elections.
    sendHeartbeats();

    // Wake the election timer thread so it switches to the leader heartbeat
    // cadence instead of waiting for a stale election deadline.
    election_cv_.notify_all();
}

RequestVoteArgs RaftNode::buildRequestVoteArgsLocked() const {
    uint64_t last_log_index = log_.empty() ? 0 : log_.back().index;
    uint64_t last_log_term  = log_.empty() ? 0 : log_.back().term;

    return RequestVoteArgs{
        persistent_state_.current_term,
        config_.node_id,
        last_log_index,
        last_log_term,
    };
}

// ── state transitions ───────────────────────────────────────────────────────

void RaftNode::becomeFollowerLocked(uint64_t term) {
    persistent_state_.current_term = term;
    persistent_state_.voted_for    = -1;
    role_ = NodeRole::FOLLOWER;
    persistStateLocked();
    resetElectionDeadlineLocked();
    election_cv_.notify_all();

    std::cout << "[RaftNode " << config_.node_id << "] Stepped down to FOLLOWER, term "
              << term << std::endl;
}

void RaftNode::persistStateLocked() {
    persistence_.save(persistent_state_);
}

void RaftNode::sendHeartbeats() {
    // Build the heartbeat (empty AppendEntries) under lock.
    AppendEntriesArgs heartbeat;
    {
        std::lock_guard<std::mutex> lk(raft_mutex_);
        if (role_ != NodeRole::LEADER) return;

        uint64_t last_log_index = log_.empty() ? 0 : log_.back().index;
        uint64_t last_log_term  = log_.empty() ? 0 : log_.back().term;

        heartbeat.term            = persistent_state_.current_term;
        heartbeat.leader_id       = config_.node_id;
        heartbeat.prev_log_index  = last_log_index;
        heartbeat.prev_log_term   = last_log_term;
        heartbeat.leader_commit   = volatile_state_.commit_index;
        // entries is empty — this is a heartbeat.
    }

    // Send to all peers in parallel.
    size_t peer_count = rpc_.peerCount();
    std::vector<std::thread> threads;
    std::vector<std::optional<AppendEntriesReply>> replies(peer_count);

    for (size_t i = 0; i < peer_count; ++i) {
        threads.emplace_back([this, i, &heartbeat, &replies] {
            replies[i] = rpc_.sendAppendEntries(i, heartbeat);
        });
    }

    for (auto &t : threads) {
        t.join();
    }

    // Check replies — step down if any peer has a higher term.
    {
        std::lock_guard<std::mutex> lk(raft_mutex_);
        if (role_ != NodeRole::LEADER) return;

        for (size_t i = 0; i < peer_count; ++i) {
            if (replies[i] && replies[i]->term > persistent_state_.current_term) {
                becomeFollowerLocked(replies[i]->term);
                return;
            }
        }
    }
}

// ── inbound RPC handlers ────────────────────────────────────────────────────

AppendEntriesReply RaftNode::handleAppendEntries(const AppendEntriesArgs &args) {
    std::lock_guard<std::mutex> lk(raft_mutex_);

    // Any valid AppendEntries from a current or newer term resets the
    // election timer — this is the core mechanism that prevents unnecessary
    // elections while a leader is alive.

    if (args.term < persistent_state_.current_term) {
        return {persistent_state_.current_term, false, 0, 0};
    }

    // If we see a term ≥ ours, revert to follower (handles candidates
    // that discover the real leader, and followers that were partitioned).
    if (args.term > persistent_state_.current_term || role_ != NodeRole::FOLLOWER) {
        becomeFollowerLocked(args.term);
    }

    // Reset election timer — the leader is alive.
    resetElectionDeadlineLocked();
    election_cv_.notify_all();

    // TODO (Phase 4): log consistency check, append entries, advance commit.
    // For now, accept heartbeats and return success.
    return {persistent_state_.current_term, true, 0, 0};
}

RequestVoteReply RaftNode::handleRequestVote(const RequestVoteArgs &args) {
    std::lock_guard<std::mutex> lk(raft_mutex_);

    // Raft §5.1: If the candidate's term is newer, step down unconditionally.
    if (args.term > persistent_state_.current_term) {
        becomeFollowerLocked(args.term);
    }

    // Raft §5.1: Reject if the candidate's term is stale.
    if (args.term < persistent_state_.current_term) {
        return {persistent_state_.current_term, false};
    }

    // Raft §5.2: Grant vote only if we haven't already voted for someone
    // else in this term.
    bool can_vote = (persistent_state_.voted_for == -1
                     || persistent_state_.voted_for == static_cast<int32_t>(args.candidate_id));
    if (!can_vote) {
        return {persistent_state_.current_term, false};
    }

    // Raft §5.4 Safety: the candidate's log must be at least as up-to-date
    // as ours.  "Up-to-date" is defined as:
    //   1. Higher last log term wins, OR
    //   2. Same last log term → higher last log index wins.
    uint64_t my_last_log_term  = log_.empty() ? 0 : log_.back().term;
    uint64_t my_last_log_index = log_.empty() ? 0 : log_.back().index;

    bool candidate_log_ok =
        (args.last_log_term > my_last_log_term)
        || (args.last_log_term == my_last_log_term
            && args.last_log_index >= my_last_log_index);

    if (!candidate_log_ok) {
        return {persistent_state_.current_term, false};
    }

    // All checks passed — grant the vote.
    persistent_state_.voted_for = static_cast<int32_t>(args.candidate_id);
    persistStateLocked();

    // Reset election timer: granting a vote means we trust the candidate
    // to become leader, so we shouldn't start our own election.
    resetElectionDeadlineLocked();
    election_cv_.notify_all();

    return {persistent_state_.current_term, true};
}

// ── inbound listener (mirrors Follower::listenerLoop) ───────────────────────

void RaftNode::listenerLoop() {
    while (!shutdown_) {
        struct sockaddr_in peer_addr{};
        socklen_t peer_len = sizeof(peer_addr);

        int peer_fd = accept(listen_fd_,
                             reinterpret_cast<struct sockaddr *>(&peer_addr),
                             &peer_len);
        if (peer_fd < 0) {
            if (shutdown_) break;
            continue;
        }

        handleConnection(peer_fd);
        close(peer_fd);
    }
}

void RaftNode::handleConnection(int client_fd) {
    std::string buffer;
    char read_buf[4096];

    while (!shutdown_) {
        ssize_t n = recv(client_fd, read_buf, sizeof(read_buf), 0);
        if (n <= 0) break;

        buffer.append(read_buf, n);

        size_t pos;
        while ((pos = buffer.find('\n')) != std::string::npos) {
            std::string line = buffer.substr(0, pos);
            buffer.erase(0, pos + 1);
            if (line.empty()) continue;
            dispatchMessage(client_fd, line);
        }
    }
}

void RaftNode::dispatchMessage(int client_fd, const std::string &line) {
    auto first_byte = static_cast<uint8_t>(line[0]);

    if (first_byte < 1 || first_byte > 4) {
        std::cerr << "[RaftNode] Unknown message type: " << static_cast<int>(first_byte) << std::endl;
        return;
    }

    std::string payload = line.substr(1);

    switch (static_cast<RaftMessageType>(first_byte)) {

    case RaftMessageType::REQUEST_VOTE: {
        try {
            auto args  = RequestVoteArgs::deserialize(payload);
            auto reply = handleRequestVote(args);
            std::string resp = frameRaftMessage(RaftMessageType::REQUEST_VOTE_REPLY,
                                                reply.serialize()) + "\n";
            send(client_fd, resp.c_str(), resp.size(), 0);
        } catch (const std::exception &e) {
            std::cerr << "[RaftNode] RequestVote parse error: " << e.what() << std::endl;
        }
        break;
    }

    case RaftMessageType::APPEND_ENTRIES: {
        try {
            auto args  = AppendEntriesArgs::deserialize(payload);
            auto reply = handleAppendEntries(args);
            std::string resp = frameRaftMessage(RaftMessageType::APPEND_ENTRIES_REPLY,
                                                reply.serialize()) + "\n";
            send(client_fd, resp.c_str(), resp.size(), 0);
        } catch (const std::exception &e) {
            std::cerr << "[RaftNode] AppendEntries parse error: " << e.what() << std::endl;
        }
        break;
    }

    default:
        std::cerr << "[RaftNode] Unexpected inbound Raft reply type: "
                  << static_cast<int>(first_byte) << std::endl;
        break;
    }
}

// ── apply loop ──────────────────────────────────────────────────────────────

void RaftNode::applyLoop() {
    while (!shutdown_) {
        std::unique_lock<std::mutex> lk(raft_mutex_);
        apply_cv_.wait(lk, [this] {
            return shutdown_.load()
                || volatile_state_.commit_index > volatile_state_.last_applied;
        });

        if (shutdown_) break;

        while (volatile_state_.last_applied < volatile_state_.commit_index) {
            uint64_t next = volatile_state_.last_applied + 1;

            auto it = std::find_if(log_.begin(), log_.end(),
                                   [next](const LogEntry &e) { return e.index == next; });
            if (it == log_.end()) break;

            if (apply_callback_) {
                LogEntry entry = *it; // copy under lock
                lk.unlock();
                apply_callback_(entry);
                lk.lock();
                volatile_state_.last_applied = next;
            } else {
                break;
            }
        }
    }
}

} // namespace distributed
