#include "raft_node.h"
#include "metrics.h"
#include <algorithm>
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
      cluster_persistence_(data_dir),
      snapshot_manager_(data_dir),
      rpc_(config_.peers),   // bind to the owned copy, not the constructor parameter
      rng_(std::random_device{}()) {

    // Restore persisted term/vote from the last run (or zero state on first boot).
    persistent_state_ = persistence_.load();

    // Restore snapshot metadata so the node knows where log compaction ended.
    auto snap_meta = snapshot_manager_.loadMetadata();
    if (snap_meta) {
        last_snapshot_index_ = snap_meta->last_included_index;
        last_snapshot_term_  = snap_meta->last_included_term;
        // Volatile state starts at the snapshot point — entries before it
        // are already applied and compacted.
        volatile_state_.last_applied = last_snapshot_index_;
        volatile_state_.commit_index = last_snapshot_index_;
    }

    std::cout << "[RaftNode " << config_.node_id << "] Initialized"
              << " term=" << persistent_state_.current_term
              << " votedFor=" << persistent_state_.voted_for
              << " snapshotIndex=" << last_snapshot_index_
              << std::endl;
}

RaftNode::~RaftNode() {
    stop();
}

// ── public API ──────────────────────────────────────────────────────────────

void RaftNode::start() {
    // Persist peer list so a restarted node can rejoin without manual config.
    cluster_persistence_.save(config_.peers);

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

    // Close all accepted connection fds to unblock recv() in handleConnection
    // threads, then join them.  This prevents use-after-free when the RaftNode
    // is destroyed while connection threads are still running.
    {
        std::lock_guard<std::mutex> lk(conn_threads_mutex_);
        for (int fd : conn_fds_) {
            ::shutdown(fd, SHUT_RDWR);
        }
        for (auto &t : conn_threads_) {
            if (t.joinable()) t.join();
        }
        conn_threads_.clear();
        conn_fds_.clear();
    }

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

void RaftNode::setSnapshotCallbacks(SnapshotCreateCallback create_cb,
                                     SnapshotInstallCallback install_cb) {
    snapshot_create_cb_  = std::move(create_cb);
    snapshot_install_cb_ = std::move(install_cb);
}

std::string RaftNode::leaderHostPort() const {
    std::lock_guard<std::mutex> lk(raft_mutex_);
    if (current_leader_id_ < 0) return "";
    auto lid = static_cast<uint32_t>(current_leader_id_);
    if (lid == config_.node_id) return "";  // we are the leader
    for (const auto &p : config_.peers) {
        if (p.node_id == lid) {
            return p.host + ":" + std::to_string(p.client_port);
        }
    }
    return "";
}

bool RaftNode::verifyLeadership() {
    size_t peer_count = rpc_.peerCount();
    std::vector<AppendEntriesArgs> args(peer_count);

    {
        std::lock_guard<std::mutex> lk(raft_mutex_);
        if (role_ != NodeRole::LEADER) return false;

        for (size_t i = 0; i < peer_count; ++i) {
            uint32_t peer_port = config_.peers[i].port;
            uint64_t next_idx  = leader_state_.next_index[peer_port];

            args[i].term         = persistent_state_.current_term;
            args[i].leader_id    = config_.node_id;
            args[i].leader_commit = volatile_state_.commit_index;

            if (next_idx > 1) {
                uint64_t prev_idx = next_idx - 1;
                auto prev_term = logTermAtLocked(prev_idx);
                if (prev_term) {
                    args[i].prev_log_index = prev_idx;
                    args[i].prev_log_term  = *prev_term;
                }
            }
            // No entries — pure heartbeat for leadership confirmation.
        }
    }

    std::vector<std::optional<AppendEntriesReply>> replies(peer_count);
    std::vector<std::thread> threads;
    for (size_t i = 0; i < peer_count; ++i) {
        threads.emplace_back([this, i, &args, &replies] {
            replies[i] = rpc_.sendAppendEntries(i, args[i]);
        });
    }
    for (auto &t : threads) t.join();

    std::lock_guard<std::mutex> lk(raft_mutex_);
    if (role_ != NodeRole::LEADER) return false;

    int acks = 1;  // count self
    for (size_t i = 0; i < peer_count; ++i) {
        if (!replies[i]) continue;
        if (replies[i]->term > persistent_state_.current_term) {
            becomeFollowerLocked(replies[i]->term);
            return false;
        }
        if (replies[i]->success) ++acks;
    }

    int majority = static_cast<int>(peer_count + 1) / 2 + 1;
    return role_ == NodeRole::LEADER && acks >= majority;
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

    metrics::Registry::instance().raft_elections_started.inc();
    metrics::Registry::instance().raft_term.set(static_cast<int64_t>(new_term));
    metrics::Registry::instance().raft_role.set(1); // candidate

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
            current_leader_id_ = static_cast<int32_t>(config_.node_id);

            // Initialise leader volatile state (Raft §5.3).
            // nextIndex[peer] = last log index + 1 (optimistic).
            // matchIndex[peer] = 0 (nothing confirmed yet).
            uint64_t last_log_index = lastLogIndexLocked();
            leader_state_ = {};
            for (const auto &peer : config_.peers) {
                leader_state_.next_index[peer.port]  = last_log_index + 1;
                leader_state_.match_index[peer.port] = 0;
            }

            metrics::Registry::instance().raft_elections_won.inc();
            metrics::Registry::instance().raft_leader_changes.inc();
            metrics::Registry::instance().raft_role.set(2); // leader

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
    return RequestVoteArgs{
        persistent_state_.current_term,
        config_.node_id,
        lastLogIndexLocked(),
        lastLogTermLocked(),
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

    metrics::Registry::instance().raft_term.set(static_cast<int64_t>(term));
    metrics::Registry::instance().raft_role.set(0); // follower

    std::cout << "[RaftNode " << config_.node_id << "] Stepped down to FOLLOWER, term "
              << term << std::endl;
}

void RaftNode::persistStateLocked() {
    persistence_.save(persistent_state_);
}

void RaftNode::sendHeartbeats() {
    auto hb_start = std::chrono::steady_clock::now();
    {
        std::lock_guard<std::mutex> lk(raft_mutex_);
        if (role_ != NodeRole::LEADER) return;
    }

    // Send a per-peer AppendEntries in parallel.
    //
    // Each peer gets args built from its own next_index:
    //   • Caught-up peer  → empty entries (true heartbeat, prevents election).
    //   • Laggard peer    → missing entries included (passive log catchup).
    //   • Far-behind peer → InstallSnapshot sent instead.
    //
    // We do at most one round per heartbeat tick (no retry loop).  If a peer
    // rejects, next_index is backed up by one step and the following tick
    // retries automatically.
    size_t peer_count = rpc_.peerCount();
    std::vector<std::thread> threads;
    std::vector<std::optional<AppendEntriesReply>> replies(peer_count);
    std::vector<AppendEntriesArgs> per_peer_args(peer_count);
    std::vector<uint64_t> last_sent_index(peer_count, 0);
    std::vector<bool> needs_snapshot(peer_count, false);

    // Build per-peer args under lock, then release before the network calls.
    {
        std::lock_guard<std::mutex> lk(raft_mutex_);
        if (role_ != NodeRole::LEADER) return;

        for (size_t i = 0; i < peer_count; ++i) {
            uint32_t peer_port = config_.peers[i].port;
            uint64_t next_idx  = leader_state_.next_index[peer_port];

            // If the peer needs entries we've already compacted, send snapshot.
            if (last_snapshot_index_ > 0 && next_idx <= last_snapshot_index_) {
                needs_snapshot[i] = true;
                continue;
            }

            auto &args        = per_peer_args[i];
            args.term         = persistent_state_.current_term;
            args.leader_id    = config_.node_id;
            args.leader_commit = volatile_state_.commit_index;

            // prev_log_index / prev_log_term from this peer's next_index.
            if (next_idx > 1) {
                uint64_t prev_idx = next_idx - 1;
                auto prev_term = logTermAtLocked(prev_idx);
                if (prev_term) {
                    args.prev_log_index = prev_idx;
                    args.prev_log_term  = *prev_term;
                }
            }

            // Include any entries the peer hasn't confirmed yet.
            for (const auto &e : log_) {
                if (e.index >= next_idx) {
                    args.entries.push_back(e);
                }
            }

            if (!args.entries.empty()) {
                last_sent_index[i] = args.entries.back().index;
            }
        }
    }

    for (size_t i = 0; i < peer_count; ++i) {
        if (needs_snapshot[i]) {
            threads.emplace_back([this, i] {
                sendSnapshotToPeer(i);
            });
        } else {
            threads.emplace_back([this, i, &per_peer_args, &replies] {
                replies[i] = rpc_.sendAppendEntries(i, per_peer_args[i]);
            });
        }
    }
    for (auto &t : threads) t.join();

    {
        auto hb_elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - hb_start).count();
        metrics::Registry::instance().raft_heartbeats_sent.inc();
        metrics::Registry::instance().raft_heartbeat_latency.observe(
            static_cast<uint64_t>(hb_elapsed));
    }

    // Process replies under lock (only for peers that got AppendEntries).
    {
        std::lock_guard<std::mutex> lk(raft_mutex_);
        if (role_ != NodeRole::LEADER) return;

        for (size_t i = 0; i < peer_count; ++i) {
            if (needs_snapshot[i] || !replies[i]) continue;

            // Step down if any peer has a higher term.
            if (replies[i]->term > persistent_state_.current_term) {
                becomeFollowerLocked(replies[i]->term);
                return;
            }

            uint32_t peer_port = config_.peers[i].port;

            if (replies[i]->success) {
                if (last_sent_index[i] > 0) {
                    leader_state_.match_index[peer_port] =
                        std::max(leader_state_.match_index[peer_port], last_sent_index[i]);
                    leader_state_.next_index[peer_port] = last_sent_index[i] + 1;
                }
            } else {
                // Single-step fast backup — full retry on the next heartbeat tick.
                if (replies[i]->conflict_term > 0) {
                    uint64_t last_idx_of_term = 0;
                    for (const auto &e : log_) {
                        if (e.term == replies[i]->conflict_term) last_idx_of_term = e.index;
                    }
                    leader_state_.next_index[peer_port] = (last_idx_of_term > 0)
                        ? last_idx_of_term + 1
                        : replies[i]->conflict_index;
                } else if (replies[i]->conflict_index > 0) {
                    leader_state_.next_index[peer_port] = replies[i]->conflict_index;
                } else {
                    if (leader_state_.next_index[peer_port] > 1)
                        leader_state_.next_index[peer_port]--;
                }
                if (leader_state_.next_index[peer_port] < 1)
                    leader_state_.next_index[peer_port] = 1;
            }
        }
    }
}

// ── log replication (leader side) ───────────────────────────────────────────

bool RaftNode::replicate(LogEntry entry) {
    auto repl_start = std::chrono::steady_clock::now();
    uint64_t entry_index;
    uint64_t entry_term;

    // Phase 1: append entry to own log under lock.
    {
        std::lock_guard<std::mutex> lk(raft_mutex_);
        if (role_ != NodeRole::LEADER) return false;

        entry.term  = persistent_state_.current_term;
        entry.index = lastLogIndexLocked() + 1;
        log_.push_back(entry);

        entry_index = entry.index;
        entry_term  = entry.term;
    }

    std::cout << "[RaftNode " << config_.node_id << "] Replicating entry index="
              << entry_index << " term=" << entry_term << std::endl;

    // Phase 2+3: send AppendEntries to all peers and check majority.
    // Retry the send phase (without re-appending) so that connections can
    // stabilise on slow CI runners.
    size_t peer_count = rpc_.peerCount();
    int majority = static_cast<int>(peer_count + 1) / 2 + 1;

    for (int round = 0; round < kMaxReplicateRetries; ++round) {
        // Phase 2: send AppendEntries to all peers in parallel.
        std::atomic<int> acks{1}; // leader already has the entry

        std::vector<std::thread> threads;
        threads.reserve(peer_count);
        for (size_t i = 0; i < peer_count; ++i) {
            threads.emplace_back([this, i, &acks] {
                replicateToPeer(i, acks);
            });
        }
        for (auto &t : threads) t.join();

        // Phase 3: commit if majority acked.
        {
            std::lock_guard<std::mutex> lk(raft_mutex_);

            // Check we're still leader in the same term.
            if (role_ != NodeRole::LEADER
                || persistent_state_.current_term != entry_term) {
                return false;
            }

            // Count peers whose match_index already covers this entry (e.g. the
            // heartbeat thread may have replicated it before our replicateToPeer
            // threads ran, so they sent an empty AppendEntries and didn't bump acks).
            int confirmed = acks.load();
            for (const auto &peer : config_.peers) {
                if (leader_state_.match_index[peer.port] >= entry_index) {
                    confirmed++;
                }
            }
            // De-duplicate: replicateToPeer may have incremented acks AND updated
            // match_index for the same peer, so cap at cluster size.
            if (confirmed > static_cast<int>(peer_count + 1))
                confirmed = static_cast<int>(peer_count + 1);

            if (confirmed >= majority) {
                // §5.4.2 Safety: only commit entries from the current term.
                if (entry_index > volatile_state_.commit_index) {
                    auto it = std::find_if(log_.begin(), log_.end(),
                                           [entry_index](const LogEntry &e) { return e.index == entry_index; });
                    if (it != log_.end() && it->term == persistent_state_.current_term) {
                        volatile_state_.commit_index = entry_index;
                        apply_cv_.notify_all();

                        std::cout << "[RaftNode " << config_.node_id << "] Committed index="
                                  << entry_index << " (" << confirmed << "/"
                                  << (peer_count + 1) << " acks)" << std::endl;
                    }
                }

                {
                    auto repl_elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now() - repl_start).count();
                    metrics::Registry::instance().raft_entries_committed.inc();
                    metrics::Registry::instance().raft_replication_latency.observe(
                        static_cast<uint64_t>(repl_elapsed));
                }
                return volatile_state_.commit_index >= entry_index;
            }

            std::cout << "[RaftNode " << config_.node_id << "] Replication round " << round
                      << " failed: " << confirmed << "/" << (peer_count + 1)
                      << " acks, retrying..." << std::endl;
        }

        // Brief pause before retrying to let connections stabilise.
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    std::cout << "[RaftNode " << config_.node_id << "] Replication failed after "
              << kMaxReplicateRetries << " rounds for index=" << entry_index << std::endl;
    return false;
}

void RaftNode::replicateToPeer(size_t peer_idx, std::atomic<int> &acks) {
    // Retry loop: back up nextIndex on rejection (§5.3 log consistency).
    for (int attempt = 0; attempt < kMaxReplicateRetries; ++attempt) {
        AppendEntriesArgs args;
        uint64_t last_sent_index = 0;
        bool need_snapshot = false;

        {
            std::lock_guard<std::mutex> lk(raft_mutex_);
            if (role_ != NodeRole::LEADER) return;

            uint32_t peer_port = config_.peers[peer_idx].port;
            uint64_t next_idx  = leader_state_.next_index[peer_port];

            // If peer is too far behind, send snapshot instead.
            if (last_snapshot_index_ > 0 && next_idx <= last_snapshot_index_) {
                need_snapshot = true;
            } else {

            args.term         = persistent_state_.current_term;
            args.leader_id    = config_.node_id;
            args.leader_commit = volatile_state_.commit_index;

            // Populate prev_log_index / prev_log_term.
            if (next_idx > 1) {
                uint64_t prev_idx = next_idx - 1;
                auto prev_term = logTermAtLocked(prev_idx);
                if (prev_term) {
                    args.prev_log_index = prev_idx;
                    args.prev_log_term  = *prev_term;
                }
            }

            // Collect all entries from next_idx onward.
            for (const auto &e : log_) {
                if (e.index >= next_idx) {
                    args.entries.push_back(e);
                }
            }

            if (!args.entries.empty()) {
                last_sent_index = args.entries.back().index;
            }

            } // end else (not need_snapshot)
        }

        if (need_snapshot) {
            sendSnapshotToPeer(peer_idx);
            // After snapshot install, peer's next_index is updated.
            // Re-check on next iteration whether normal replication can proceed.
            continue;
        }

        auto reply = rpc_.sendAppendEntries(peer_idx, args);
        if (!reply) return; // network error — give up on this peer for this round

        std::lock_guard<std::mutex> lk(raft_mutex_);
        if (role_ != NodeRole::LEADER) return;

        // Step down if any peer has a higher term.
        if (reply->term > persistent_state_.current_term) {
            becomeFollowerLocked(reply->term);
            return;
        }

        uint32_t peer_port = config_.peers[peer_idx].port;

        if (reply->success) {
            if (last_sent_index > 0) {
                // Advance match_index and next_index for this peer.
                leader_state_.match_index[peer_port] =
                    std::max(leader_state_.match_index[peer_port], last_sent_index);
                leader_state_.next_index[peer_port] = last_sent_index + 1;
                acks++;
            }
            return;
        }

        // Failure — fast backup using conflict info from the follower (§5.3).
        if (reply->conflict_term > 0) {
            // Find the last entry in our log with the conflicting term.
            uint64_t last_idx_of_term = 0;
            for (const auto &e : log_) {
                if (e.term == reply->conflict_term) last_idx_of_term = e.index;
            }
            if (last_idx_of_term > 0) {
                // We have the conflicting term: jump past it.
                leader_state_.next_index[peer_port] = last_idx_of_term + 1;
            } else {
                // We don't have that term: jump to the follower's conflict_index.
                leader_state_.next_index[peer_port] = reply->conflict_index;
            }
        } else if (reply->conflict_index > 0) {
            leader_state_.next_index[peer_port] = reply->conflict_index;
        } else {
            // No conflict hint — decrement one at a time (slow fallback).
            if (leader_state_.next_index[peer_port] > 1) {
                leader_state_.next_index[peer_port]--;
            }
        }

        // Ensure nextIndex never goes below 1.
        if (leader_state_.next_index[peer_port] < 1) {
            leader_state_.next_index[peer_port] = 1;
        }
    }

    std::cerr << "[RaftNode " << config_.node_id << "] Peer " << peer_idx
              << " replication exhausted retries" << std::endl;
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

    // Record who the current leader is (used for client redirect responses).
    current_leader_id_ = static_cast<int32_t>(args.leader_id);

    // Reset election timer — the leader is alive.
    resetElectionDeadlineLocked();
    election_cv_.notify_all();

    // §5.3 Log consistency check: verify prev_log_index/prev_log_term.
    if (args.prev_log_index > 0) {
        if (args.prev_log_index < last_snapshot_index_) {
            // The entry is within our snapshot — already committed and applied.
            // Trust that it's consistent (committed entries match across the
            // cluster by the Log Matching Property).
        } else if (args.prev_log_index == last_snapshot_index_) {
            // At the snapshot boundary — verify term.
            if (args.prev_log_term != last_snapshot_term_) {
                return {persistent_state_.current_term, false,
                        last_snapshot_index_ + 1, last_snapshot_term_};
            }
        } else {
            // prev_log_index is beyond the snapshot — look in our log.
            auto it = std::find_if(log_.begin(), log_.end(),
                                   [&](const LogEntry &e) { return e.index == args.prev_log_index; });

            if (it == log_.end()) {
                // We don't have the expected preceding entry at all.
                uint64_t conflict_index = lastLogIndexLocked() + 1;
                return {persistent_state_.current_term, false, conflict_index, 0};
            }

            if (it->term != args.prev_log_term) {
                // Term mismatch — fast backup.
                uint64_t conflict_term  = it->term;
                uint64_t conflict_index = it->index;
                for (auto jt = log_.begin(); jt != it; ++jt) {
                    if (jt->term == conflict_term) {
                        conflict_index = jt->index;
                        break;
                    }
                }
                log_.erase(it, log_.end());
                return {persistent_state_.current_term, false, conflict_index, conflict_term};
            }
        }
    }

    // §5.3 Merge incoming entries into the local log.
    // Skip entries that are already covered by the snapshot.
    for (size_t i = 0; i < args.entries.size(); ++i) {
        const auto &new_entry = args.entries[i];

        // Entries within the snapshot are already applied — skip them.
        if (new_entry.index <= last_snapshot_index_) continue;

        auto it = std::find_if(log_.begin(), log_.end(),
                               [&](const LogEntry &e) { return e.index == new_entry.index; });
        if (it != log_.end()) {
            if (it->term != new_entry.term) {
                // Conflict: truncate from here and append all remaining new entries.
                log_.erase(it, log_.end());
                for (size_t j = i; j < args.entries.size(); ++j) {
                    if (args.entries[j].index > last_snapshot_index_)
                        log_.push_back(args.entries[j]);
                }
                break;
            }
            // Same index and term — already have this entry, keep scanning.
        } else {
            // Gap reached: append this entry and all that follow.
            for (size_t j = i; j < args.entries.size(); ++j) {
                if (args.entries[j].index > last_snapshot_index_)
                    log_.push_back(args.entries[j]);
            }
            break;
        }
    }

    // §5.3 Advance commit index if the leader has committed further than us.
    if (args.leader_commit > volatile_state_.commit_index) {
        uint64_t last_new_index = lastLogIndexLocked();
        volatile_state_.commit_index = std::min(args.leader_commit, last_new_index);
        apply_cv_.notify_all();
    }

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
    uint64_t my_last_log_term  = lastLogTermLocked();
    uint64_t my_last_log_index = lastLogIndexLocked();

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

        // Spawn one thread per peer connection so that slow or concurrent
        // peers do not block each other.  Tracked (not detached) so that
        // stop() can join them before the RaftNode is destroyed.
        {
            std::lock_guard<std::mutex> lk(conn_threads_mutex_);
            conn_fds_.push_back(peer_fd);
            conn_threads_.emplace_back([this, peer_fd] {
                handleConnection(peer_fd);
                ::close(peer_fd);
            });
        }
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

    if (first_byte < 1 || first_byte > 6) {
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

    case RaftMessageType::INSTALL_SNAPSHOT: {
        try {
            auto args  = InstallSnapshotArgs::deserialize(payload);
            auto reply = handleInstallSnapshot(args);
            std::string resp = frameRaftMessage(RaftMessageType::INSTALL_SNAPSHOT_REPLY,
                                                reply.serialize()) + "\n";
            send(client_fd, resp.c_str(), resp.size(), 0);
        } catch (const std::exception &e) {
            std::cerr << "[RaftNode] InstallSnapshot parse error: " << e.what() << std::endl;
        }
        break;
    }

    default:
        std::cerr << "[RaftNode] Unexpected inbound Raft reply type: "
                  << static_cast<int>(first_byte) << std::endl;
        break;
    }
}

// ── accessors ───────────────────────────────────────────────────────────────

uint64_t RaftNode::lastApplied() const {
    std::lock_guard<std::mutex> lk(raft_mutex_);
    return volatile_state_.last_applied;
}

uint64_t RaftNode::lastSnapshotIndex() const {
    std::lock_guard<std::mutex> lk(raft_mutex_);
    return last_snapshot_index_;
}

uint64_t RaftNode::lastSnapshotTerm() const {
    std::lock_guard<std::mutex> lk(raft_mutex_);
    return last_snapshot_term_;
}

// ── apply loop ──────────────────────────────────────────────────────────────
//
// Runs on apply_thread_.  Waits until commit_index advances past last_applied,
// then drains the delta — applying each entry to the state machine via
// apply_callback_ — before sleeping again.
//
// Invariant maintained: last_applied is only incremented after apply_callback_
// returns successfully, so a crashed/restarted node will re-apply from the
// correct point.

void RaftNode::applyLoop() {
    while (!shutdown_) {
        std::unique_lock<std::mutex> lk(raft_mutex_);

        // Wait until there is committed work AND a callback to deliver it to.
        // Including apply_callback_ in the predicate prevents a busy-spin when
        // the callback hasn't been registered yet (e.g. during startup races).
        apply_cv_.wait(lk, [this] {
            return shutdown_.load()
                || (apply_callback_
                    && volatile_state_.commit_index > volatile_state_.last_applied);
        });

        if (shutdown_) break;

        while (apply_callback_
               && volatile_state_.last_applied < volatile_state_.commit_index) {
            uint64_t next = volatile_state_.last_applied + 1;

            auto it = std::find_if(log_.begin(), log_.end(),
                                   [next](const LogEntry &e) { return e.index == next; });
            if (it == log_.end()) {
                // Entry not yet in log (shouldn't happen under normal Raft, but be safe).
                break;
            }

            LogEntry entry = *it; // copy while holding the lock
            lk.unlock();
            apply_callback_(entry); // call engine without holding raft_mutex_
            lk.lock();

            volatile_state_.last_applied = next;

            std::cout << "[RaftNode " << config_.node_id << "] Applied index="
                      << next << " op=" << static_cast<int>(entry.op)
                      << " key=" << entry.key << std::endl;

            // §7 Log compaction: trigger a snapshot when enough entries have
            // accumulated since the last snapshot.
            if (snapshot_create_cb_
                && volatile_state_.last_applied - last_snapshot_index_ >= kSnapshotThreshold) {
                takeSnapshotLocked(next, entry.term);
            }
        }
    }
}

// ── snapshot helpers ─────────────────────────────────────────────────────────

uint64_t RaftNode::lastLogIndexLocked() const {
    return log_.empty() ? last_snapshot_index_ : log_.back().index;
}

uint64_t RaftNode::lastLogTermLocked() const {
    return log_.empty() ? last_snapshot_term_ : log_.back().term;
}

std::optional<uint64_t> RaftNode::logTermAtLocked(uint64_t index) const {
    if (index == 0) return uint64_t(0);
    if (index == last_snapshot_index_) return last_snapshot_term_;
    if (index < last_snapshot_index_) return std::nullopt; // compacted away
    auto it = std::find_if(log_.begin(), log_.end(),
                           [index](const LogEntry &e) { return e.index == index; });
    if (it != log_.end()) return it->term;
    return std::nullopt;
}

void RaftNode::compactLogLocked(uint64_t snapshot_index) {
    // Remove all entries with index <= snapshot_index.
    auto it = std::find_if(log_.begin(), log_.end(),
                           [snapshot_index](const LogEntry &e) { return e.index > snapshot_index; });
    if (it != log_.begin()) {
        log_.erase(log_.begin(), it);
    }
}

void RaftNode::takeSnapshotLocked(uint64_t index, uint64_t term) {
    if (!snapshot_create_cb_) return;
    if (index <= last_snapshot_index_) return; // already snapshotted past this

    std::cout << "[RaftNode " << config_.node_id << "] Taking snapshot at index="
              << index << " term=" << term << std::endl;

    // Capture the state machine — callback invoked without holding the lock
    // would be ideal, but applyLoop already holds raft_mutex_.  Since the
    // callback just reads the engine (scan), and the engine uses its own
    // internal locking, this is safe.
    auto pairs = snapshot_create_cb_();
    auto blob  = SnapshotManager::serializeData(pairs);

    snapshot_manager_.save(index, term, blob);

    last_snapshot_index_ = index;
    last_snapshot_term_  = term;
    compactLogLocked(index);

    metrics::Registry::instance().raft_snapshots_taken.inc();

    std::cout << "[RaftNode " << config_.node_id << "] Snapshot complete, log size="
              << log_.size() << std::endl;
}

void RaftNode::takeSnapshot() {
    std::lock_guard<std::mutex> lk(raft_mutex_);
    if (volatile_state_.last_applied == 0) return;

    // Find the term of last_applied.
    uint64_t index = volatile_state_.last_applied;
    auto term_opt  = logTermAtLocked(index);
    uint64_t term  = term_opt.value_or(last_snapshot_term_);

    takeSnapshotLocked(index, term);
}

void RaftNode::sendSnapshotToPeer(size_t peer_idx) {
    InstallSnapshotArgs args;

    {
        std::lock_guard<std::mutex> lk(raft_mutex_);
        if (role_ != NodeRole::LEADER) return;
        if (last_snapshot_index_ == 0) return; // no snapshot to send

        args.term                = persistent_state_.current_term;
        args.leader_id           = config_.node_id;
        args.last_included_index = last_snapshot_index_;
        args.last_included_term  = last_snapshot_term_;
    }

    // Load snapshot data from disk (outside lock).
    auto data = snapshot_manager_.loadData();
    if (!data) {
        std::cerr << "[RaftNode " << config_.node_id
                  << "] No snapshot data on disk for peer " << peer_idx << std::endl;
        return;
    }
    args.data = std::move(*data);

    std::cout << "[RaftNode " << config_.node_id << "] Sending snapshot to peer "
              << peer_idx << " (index=" << args.last_included_index
              << ", " << args.data.size() << " bytes)" << std::endl;

    auto reply = rpc_.sendInstallSnapshot(peer_idx, args);
    if (!reply) return;

    std::lock_guard<std::mutex> lk(raft_mutex_);
    if (role_ != NodeRole::LEADER) return;

    if (reply->term > persistent_state_.current_term) {
        becomeFollowerLocked(reply->term);
        return;
    }

    // Update peer's replication state past the snapshot.
    uint32_t peer_port = config_.peers[peer_idx].port;
    leader_state_.next_index[peer_port]  = last_snapshot_index_ + 1;
    leader_state_.match_index[peer_port] = last_snapshot_index_;

    std::cout << "[RaftNode " << config_.node_id << "] Peer " << peer_idx
              << " snapshot installed, next_index=" << (last_snapshot_index_ + 1) << std::endl;
}

InstallSnapshotReply RaftNode::handleInstallSnapshot(const InstallSnapshotArgs &args) {
    std::lock_guard<std::mutex> lk(raft_mutex_);

    // Reject if the sender's term is stale.
    if (args.term < persistent_state_.current_term) {
        return {persistent_state_.current_term};
    }

    // Step down if the term is higher.
    if (args.term > persistent_state_.current_term || role_ != NodeRole::FOLLOWER) {
        becomeFollowerLocked(args.term);
    }

    current_leader_id_ = static_cast<int32_t>(args.leader_id);
    resetElectionDeadlineLocked();
    election_cv_.notify_all();

    // If we already have a snapshot at or past this index, skip.
    if (args.last_included_index <= last_snapshot_index_) {
        return {persistent_state_.current_term};
    }

    std::cout << "[RaftNode " << config_.node_id << "] Received snapshot index="
              << args.last_included_index << " term=" << args.last_included_term
              << " (" << args.data.size() << " bytes)" << std::endl;

    // Install snapshot into the state machine.
    if (snapshot_install_cb_) {
        auto pairs = SnapshotManager::deserializeData(args.data);
        snapshot_install_cb_(pairs);
    }

    // Save snapshot to disk.
    snapshot_manager_.save(args.last_included_index, args.last_included_term, args.data);

    // Update Raft state.
    last_snapshot_index_ = args.last_included_index;
    last_snapshot_term_  = args.last_included_term;

    // Discard the entire log — all entries are superseded by the snapshot.
    log_.clear();

    // Advance volatile state to the snapshot point.
    volatile_state_.last_applied = args.last_included_index;
    if (volatile_state_.commit_index < args.last_included_index) {
        volatile_state_.commit_index = args.last_included_index;
    }

    std::cout << "[RaftNode " << config_.node_id << "] Snapshot installed, last_applied="
              << volatile_state_.last_applied << std::endl;

    return {persistent_state_.current_term};
}

} // namespace distributed
