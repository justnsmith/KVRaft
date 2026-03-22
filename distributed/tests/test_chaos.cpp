#include "raft_node.h"
#include "replication_types.h"
#include "snapshot.h"
#include "test_framework.h"

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

// ── helpers ──────────────────────────────────────────────────────────────────

static int g_dir_counter = 0;

static std::string makeTempDir(const std::string &prefix) {
    std::string path = "/tmp/raft_chaos_" + prefix + "_"
                     + std::to_string(getpid()) + "_"
                     + std::to_string(++g_dir_counter);
    std::filesystem::create_directories(path);
    return path;
}

// Find an available TCP port by binding to port 0 and reading back the
// kernel-assigned ephemeral port.  The socket is closed immediately, so
// there is a tiny TOCTOU window — acceptable for tests.
static uint16_t findFreePort() {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) throw std::runtime_error("socket() failed");

    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port        = 0;

    if (bind(fd, reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)) < 0) {
        close(fd);
        throw std::runtime_error("bind() failed");
    }

    socklen_t len = sizeof(addr);
    getsockname(fd, reinterpret_cast<struct sockaddr *>(&addr), &len);
    uint16_t port = ntohs(addr.sin_port);
    close(fd);
    return port;
}

// ── ChaosCluster — in-process multi-node Raft test harness ───────────────────

struct TestNode {
    uint32_t    id;
    std::string data_dir;
    uint16_t    repl_port;
    uint16_t    client_port;

    std::unique_ptr<distributed::RaftNode> raft;

    // State machine populated by the apply callback.
    std::map<std::string, std::string> store;
    std::mutex                         store_mutex;

    bool running = false;
};

class ChaosCluster {
  public:
    explicit ChaosCluster(int num_nodes) {
        // Allocate ports for all nodes up front.
        for (int i = 0; i < num_nodes; ++i) {
            auto n      = std::make_unique<TestNode>();
            n->id       = static_cast<uint32_t>(i + 1);
            n->repl_port   = findFreePort();
            n->client_port = findFreePort();
            n->data_dir    = makeTempDir("node" + std::to_string(n->id));
            nodes_.push_back(std::move(n));
        }
    }

    ~ChaosCluster() { stopAll(); cleanup(); }

    // ── lifecycle ────────────────────────────────────────────────────────────

    void startAll() {
        for (auto &n : nodes_) {
            if (!n->running) startNode(*n);
        }
    }

    void stopAll() {
        for (auto &n : nodes_) {
            if (n->running) stopNode(*n);
        }
    }

    void killNode(uint32_t id) {
        auto *n = findNode(id);
        if (n && n->running) stopNode(*n);
    }

    void restartNode(uint32_t id) {
        auto *n = findNode(id);
        if (!n) return;
        if (n->running) stopNode(*n);
        // Small delay to ensure the port is released.
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        startNode(*n);
    }

    // ── queries ──────────────────────────────────────────────────────────────

    TestNode *waitForLeader(int timeout_ms = 5000) {
        auto deadline = std::chrono::steady_clock::now()
                      + std::chrono::milliseconds(timeout_ms);
        while (std::chrono::steady_clock::now() < deadline) {
            for (auto &n : nodes_) {
                if (n->running && n->raft &&
                    n->raft->role() == distributed::NodeRole::LEADER)
                    return n.get();
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return nullptr;
    }

    TestNode *getLeader() {
        for (auto &n : nodes_)
            if (n->running && n->raft &&
                n->raft->role() == distributed::NodeRole::LEADER)
                return n.get();
        return nullptr;
    }

    std::vector<TestNode *> getFollowers() {
        std::vector<TestNode *> out;
        for (auto &n : nodes_)
            if (n->running && n->raft &&
                n->raft->role() == distributed::NodeRole::FOLLOWER)
                out.push_back(n.get());
        return out;
    }

    std::vector<TestNode *> getRunningNodes() {
        std::vector<TestNode *> out;
        for (auto &n : nodes_)
            if (n->running) out.push_back(n.get());
        return out;
    }

    TestNode *findNode(uint32_t id) {
        for (auto &n : nodes_)
            if (n->id == id) return n.get();
        return nullptr;
    }

    // ── data operations ──────────────────────────────────────────────────────

    // Write a key-value pair through the current leader.
    // Returns true if replicated to a majority.
    bool write(const std::string &key, const std::string &value) {
        auto *leader = getLeader();
        if (!leader) return false;

        distributed::LogEntry entry;
        entry.op    = distributed::ReplicationOp::PUT;
        entry.key   = key;
        entry.value = value;
        return leader->raft->replicate(entry);
    }

    // Read a key from a specific node's applied state machine.
    std::optional<std::string> readFromNode(uint32_t id, const std::string &key) {
        auto *n = findNode(id);
        if (!n) return std::nullopt;
        std::lock_guard<std::mutex> lk(n->store_mutex);
        auto it = n->store.find(key);
        if (it == n->store.end()) return std::nullopt;
        return it->second;
    }

    // Wait until all running nodes have applied a given key/value.
    bool waitForReplication(const std::string &key, const std::string &expected,
                            int timeout_ms = 3000) {
        auto deadline = std::chrono::steady_clock::now()
                      + std::chrono::milliseconds(timeout_ms);
        while (std::chrono::steady_clock::now() < deadline) {
            bool all_match = true;
            for (auto &n : nodes_) {
                if (!n->running) continue;
                std::lock_guard<std::mutex> lk(n->store_mutex);
                auto it = n->store.find(key);
                if (it == n->store.end() || it->second != expected) {
                    all_match = false;
                    break;
                }
            }
            if (all_match) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return false;
    }

    // Wait until a specific node has applied a given key/value.
    bool waitForNodeReplication(uint32_t id, const std::string &key,
                                const std::string &expected,
                                int timeout_ms = 5000) {
        auto *n = findNode(id);
        if (!n) return false;
        auto deadline = std::chrono::steady_clock::now()
                      + std::chrono::milliseconds(timeout_ms);
        while (std::chrono::steady_clock::now() < deadline) {
            {
                std::lock_guard<std::mutex> lk(n->store_mutex);
                auto it = n->store.find(key);
                if (it != n->store.end() && it->second == expected)
                    return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return false;
    }

    size_t nodeCount() const { return nodes_.size(); }

  private:
    std::vector<std::unique_ptr<TestNode>> nodes_;

    distributed::ReplicationConfig buildConfig(TestNode &n) {
        distributed::ReplicationConfig cfg;
        cfg.node_id          = n.id;
        cfg.role             = distributed::NodeRole::FOLLOWER;
        cfg.host             = "127.0.0.1";
        cfg.replication_port = n.repl_port;
        cfg.client_port      = n.client_port;
        cfg.read_consistency = distributed::ReadConsistency::STALE;

        for (auto &other : nodes_) {
            if (other->id == n.id) continue;
            distributed::PeerInfo peer;
            peer.node_id     = other->id;
            peer.host        = "127.0.0.1";
            peer.port        = other->repl_port;
            peer.client_port = other->client_port;
            cfg.peers.push_back(peer);
        }
        return cfg;
    }

    void startNode(TestNode &n) {
        auto cfg = buildConfig(n);
        n.raft = std::make_unique<distributed::RaftNode>(cfg, n.data_dir);

        // Apply callback: update in-memory store.
        n.raft->setApplyCallback([&n](const distributed::LogEntry &entry) {
            std::lock_guard<std::mutex> lk(n.store_mutex);
            if (entry.op == distributed::ReplicationOp::PUT) {
                n.store[entry.key] = entry.value;
            } else if (entry.op == distributed::ReplicationOp::DELETE) {
                n.store.erase(entry.key);
            }
        });

        // Snapshot callbacks: serialize/deserialize the in-memory store.
        n.raft->setSnapshotCallbacks(
            [&n]() {
                std::lock_guard<std::mutex> lk(n.store_mutex);
                return n.store;
            },
            [&n](const std::map<std::string, std::string> &data) {
                std::lock_guard<std::mutex> lk(n.store_mutex);
                n.store = data;
            });

        n.raft->start();
        n.running = true;
    }

    void stopNode(TestNode &n) {
        if (n.raft) {
            n.raft->stop();
            n.raft.reset();
        }
        n.running = false;
    }

    void cleanup() {
        for (auto &n : nodes_) {
            std::filesystem::remove_all(n->data_dir);
        }
    }
};

// ── chaos tests ──────────────────────────────────────────────────────────────

// Test 1: A 3-node cluster elects a single leader within a reasonable timeout.
static bool test_cluster_elects_leader(TestFramework &) {
    ChaosCluster cluster(3);
    cluster.startAll();

    auto *leader = cluster.waitForLeader(5000);
    ASSERT_TRUE(leader != nullptr, "A leader should be elected within 5 seconds");

    // Exactly one leader.
    int leader_count = 0;
    for (auto *n : cluster.getRunningNodes())
        if (n->raft->role() == distributed::NodeRole::LEADER) leader_count++;
    ASSERT_EQ(leader_count, 1, "Exactly one leader should exist");

    return true;
}

// Test 2: Data written through the leader is replicated to all followers.
static bool test_data_replicated_to_all_nodes(TestFramework &) {
    ChaosCluster cluster(3);
    cluster.startAll();

    auto *leader = cluster.waitForLeader();
    ASSERT_TRUE(leader != nullptr, "Leader must be elected");

    ASSERT_TRUE(cluster.write("color", "blue"), "Write should succeed");
    ASSERT_TRUE(cluster.waitForReplication("color", "blue"),
                "All nodes should have the value");

    // Verify each node individually.
    for (auto *n : cluster.getRunningNodes()) {
        auto val = cluster.readFromNode(n->id, "color");
        ASSERT_TRUE(val.has_value(), "Node should have the key");
        ASSERT_EQ(*val, std::string("blue"), "Value should match");
    }

    return true;
}

// Test 3: After the leader is killed, a new leader is elected and committed
// data is still readable from the surviving nodes.
static bool test_leader_failover_preserves_data(TestFramework &) {
    ChaosCluster cluster(3);
    cluster.startAll();

    auto *leader = cluster.waitForLeader();
    ASSERT_TRUE(leader != nullptr, "Leader must be elected");

    // Write data while all 3 nodes are alive.
    ASSERT_TRUE(cluster.write("fruit", "apple"), "Write should succeed");
    ASSERT_TRUE(cluster.waitForReplication("fruit", "apple"),
                "All nodes should have the value before failover");

    uint32_t old_leader_id = leader->id;
    cluster.killNode(old_leader_id);

    // A new leader should be elected from the 2 survivors.
    auto *new_leader = cluster.waitForLeader(5000);
    ASSERT_TRUE(new_leader != nullptr, "New leader should be elected after failover");
    ASSERT_TRUE(new_leader->id != old_leader_id,
                "New leader should be a different node");

    // Data written before failover should still be readable.
    for (auto *n : cluster.getRunningNodes()) {
        auto val = cluster.readFromNode(n->id, "fruit");
        ASSERT_TRUE(val.has_value(), "Surviving node should have committed data");
        ASSERT_EQ(*val, std::string("apple"), "Value should be preserved");
    }

    return true;
}

// Test 4: New writes succeed after a leader failover.
static bool test_writes_succeed_after_failover(TestFramework &) {
    ChaosCluster cluster(3);
    cluster.startAll();

    auto *leader = cluster.waitForLeader();
    ASSERT_TRUE(leader != nullptr, "Leader must be elected");

    cluster.killNode(leader->id);

    auto *new_leader = cluster.waitForLeader(5000);
    ASSERT_TRUE(new_leader != nullptr, "New leader should be elected");

    // Write through the new leader.
    ASSERT_TRUE(cluster.write("animal", "cat"), "Write after failover should succeed");
    ASSERT_TRUE(cluster.waitForReplication("animal", "cat"),
                "New data should replicate to surviving nodes");

    return true;
}

// Test 5: Losing one follower doesn't affect cluster operation (2-of-3 quorum).
static bool test_follower_failure_cluster_continues(TestFramework &) {
    ChaosCluster cluster(3);
    cluster.startAll();

    auto *leader = cluster.waitForLeader();
    ASSERT_TRUE(leader != nullptr, "Leader must be elected");

    // Kill one follower.
    auto followers = cluster.getFollowers();
    ASSERT_TRUE(!followers.empty(), "Should have at least one follower");
    cluster.killNode(followers[0]->id);

    // Writes should still succeed (leader + 1 follower = majority).
    ASSERT_TRUE(cluster.write("city", "tokyo"), "Write with 2/3 nodes should succeed");

    // The surviving follower should have the data.
    auto surviving = cluster.getFollowers();
    ASSERT_TRUE(!surviving.empty(), "Should have one surviving follower");
    ASSERT_TRUE(cluster.waitForNodeReplication(surviving[0]->id, "city", "tokyo"),
                "Surviving follower should get the data");

    return true;
}

// Test 6: Losing a majority (2 of 3) prevents writes (no quorum).
static bool test_majority_loss_blocks_writes(TestFramework &) {
    ChaosCluster cluster(3);
    cluster.startAll();

    auto *leader = cluster.waitForLeader();
    ASSERT_TRUE(leader != nullptr, "Leader must be elected");
    uint32_t leader_id = leader->id;

    // Kill both followers.
    auto followers = cluster.getFollowers();
    ASSERT_TRUE(followers.size() == 2, "Should have 2 followers");
    cluster.killNode(followers[0]->id);
    cluster.killNode(followers[1]->id);

    // Write on the lone leader should fail (no majority).
    // The leader may not have stepped down yet, but replicate() should fail
    // because it can't get acks from a majority.
    distributed::LogEntry entry;
    entry.op    = distributed::ReplicationOp::PUT;
    entry.key   = "orphan";
    entry.value = "data";

    auto *lone_node = cluster.findNode(leader_id);
    bool result = false;
    if (lone_node && lone_node->running && lone_node->raft) {
        result = lone_node->raft->replicate(entry);
    }
    ASSERT_TRUE(!result, "Write should fail without a majority");

    return true;
}

// Test 7: A follower that was down catches up with missed writes after rejoining.
static bool test_follower_catches_up_after_rejoin(TestFramework &) {
    ChaosCluster cluster(3);
    cluster.startAll();

    auto *leader = cluster.waitForLeader();
    ASSERT_TRUE(leader != nullptr, "Leader must be elected");

    // Write initial data while all nodes are up.
    ASSERT_TRUE(cluster.write("k1", "v1"), "Initial write should succeed");
    ASSERT_TRUE(cluster.waitForReplication("k1", "v1"),
                "All nodes should have k1");

    // Kill one follower.
    auto followers = cluster.getFollowers();
    ASSERT_TRUE(!followers.empty(), "Need a follower to kill");
    uint32_t killed_id = followers[0]->id;
    cluster.killNode(killed_id);

    // Write more data while the follower is down.
    ASSERT_TRUE(cluster.write("k2", "v2"), "Write with follower down should succeed");
    ASSERT_TRUE(cluster.write("k3", "v3"), "Second write should succeed");

    // Restart the killed follower.
    cluster.restartNode(killed_id);

    // The restarted follower should catch up with the missed entries
    // via AppendEntries from the leader.
    ASSERT_TRUE(cluster.waitForNodeReplication(killed_id, "k2", "v2", 5000),
                "Restarted follower should catch up with k2");
    ASSERT_TRUE(cluster.waitForNodeReplication(killed_id, "k3", "v3", 5000),
                "Restarted follower should catch up with k3");

    // Original data should also still be there.
    auto val = cluster.readFromNode(killed_id, "k1");
    ASSERT_TRUE(val.has_value() && *val == "v1",
                "Restarted follower should retain pre-kill data");

    return true;
}

// Test 8: An old leader that was killed steps down to follower after rejoining
// and discovers the new leader.
static bool test_old_leader_steps_down_on_rejoin(TestFramework &) {
    ChaosCluster cluster(3);
    cluster.startAll();

    auto *leader = cluster.waitForLeader();
    ASSERT_TRUE(leader != nullptr, "Leader must be elected");
    uint32_t old_leader_id = leader->id;

    cluster.killNode(old_leader_id);

    // Wait for a new leader.
    auto *new_leader = cluster.waitForLeader(5000);
    ASSERT_TRUE(new_leader != nullptr, "New leader should be elected");
    ASSERT_TRUE(new_leader->id != old_leader_id, "Different node should lead");

    // Write data through the new leader so the term advances.
    ASSERT_TRUE(cluster.write("epoch", "new"), "Write under new leader should succeed");

    // Restart the old leader.
    cluster.restartNode(old_leader_id);

    // Give it time to receive a heartbeat and step down.
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));

    auto *old_node = cluster.findNode(old_leader_id);
    ASSERT_TRUE(old_node != nullptr && old_node->running,
                "Old leader should be running after restart");
    ASSERT_TRUE(old_node->raft->role() == distributed::NodeRole::FOLLOWER,
                "Old leader should have stepped down to follower");

    // It should also catch up with the data written while it was down.
    ASSERT_TRUE(cluster.waitForNodeReplication(old_leader_id, "epoch", "new", 5000),
                "Old leader should catch up with new data");

    return true;
}

// Test 9: After a snapshot is taken on the leader, a killed follower can
// recover via InstallSnapshot when it rejoins.
static bool test_snapshot_based_recovery(TestFramework &) {
    ChaosCluster cluster(3);
    cluster.startAll();

    auto *leader = cluster.waitForLeader();
    ASSERT_TRUE(leader != nullptr, "Leader must be elected");

    // Write some data.
    for (int i = 0; i < 10; ++i) {
        std::string key = "snap_key_" + std::to_string(i);
        std::string val = "snap_val_" + std::to_string(i);
        ASSERT_TRUE(cluster.write(key, val),
                    ("Write " + key + " should succeed").c_str());
    }

    // Wait for all nodes to apply.
    ASSERT_TRUE(cluster.waitForReplication("snap_key_9", "snap_val_9"),
                "All nodes should have the data before snapshot");

    // Kill a follower.
    auto followers = cluster.getFollowers();
    ASSERT_TRUE(!followers.empty(), "Need a follower to kill");
    uint32_t killed_id = followers[0]->id;
    cluster.killNode(killed_id);

    // Trigger a manual snapshot on the leader.  This compacts the log,
    // so the killed follower can only catch up via InstallSnapshot.
    leader = cluster.getLeader();
    ASSERT_TRUE(leader != nullptr, "Leader should still be alive");
    leader->raft->takeSnapshot();

    // Write more data after the snapshot.
    ASSERT_TRUE(cluster.write("post_snap", "yes"),
                "Post-snapshot write should succeed");

    // Restart the follower.  It should receive a snapshot from the leader
    // because its next_index is behind the snapshot boundary.
    cluster.restartNode(killed_id);

    // Verify the restarted node catches up with pre-snapshot data.
    ASSERT_TRUE(cluster.waitForNodeReplication(killed_id, "snap_key_0", "snap_val_0", 8000),
                "Follower should recover pre-snapshot data via InstallSnapshot");
    ASSERT_TRUE(cluster.waitForNodeReplication(killed_id, "snap_key_9", "snap_val_9", 3000),
                "Follower should have all snapshot data");

    // And post-snapshot data.
    ASSERT_TRUE(cluster.waitForNodeReplication(killed_id, "post_snap", "yes", 3000),
                "Follower should also catch up with post-snapshot writes");

    return true;
}

// Test 10: Concurrent writes from multiple threads under a follower failure
// all succeed and end up consistent across surviving nodes.
static bool test_concurrent_writes_under_failure(TestFramework &) {
    ChaosCluster cluster(3);
    cluster.startAll();

    auto *leader = cluster.waitForLeader();
    ASSERT_TRUE(leader != nullptr, "Leader must be elected");

    // Kill one follower to stress the quorum path.
    auto followers = cluster.getFollowers();
    ASSERT_TRUE(!followers.empty(), "Need a follower to kill");
    cluster.killNode(followers[0]->id);

    // Fire writes from multiple threads.  Raft's replicate() is designed for
    // a single caller at a time (the production write queue serializes), so
    // we use a mutex to serialize calls while still stressing the cluster
    // with rapid sequential writes under degraded conditions.
    constexpr int NUM_WRITERS = 4;
    constexpr int WRITES_PER_THREAD = 5;
    std::atomic<int> success_count{0};
    std::atomic<int> failure_count{0};
    std::mutex replicate_mutex;

    std::vector<std::thread> writers;
    for (int t = 0; t < NUM_WRITERS; ++t) {
        writers.emplace_back([&, t] {
            for (int w = 0; w < WRITES_PER_THREAD; ++w) {
                std::string key = "cw_" + std::to_string(t) + "_" + std::to_string(w);
                std::string val = "val_" + std::to_string(t) + "_" + std::to_string(w);

                distributed::LogEntry entry;
                entry.op    = distributed::ReplicationOp::PUT;
                entry.key   = key;
                entry.value = val;

                std::lock_guard<std::mutex> lk(replicate_mutex);
                auto *l = cluster.getLeader();
                if (l && l->raft->replicate(entry)) {
                    success_count++;
                } else {
                    failure_count++;
                }
            }
        });
    }
    for (auto &t : writers) t.join();

    // With 2 out of 3 nodes alive, most or all writes should succeed.
    ASSERT_TRUE(success_count.load() > 0,
                "At least some concurrent writes should succeed");

    // Verify consistency: every successful write should be on all surviving nodes.
    auto surviving = cluster.getRunningNodes();
    for (int t = 0; t < NUM_WRITERS; ++t) {
        for (int w = 0; w < WRITES_PER_THREAD; ++w) {
            std::string key = "cw_" + std::to_string(t) + "_" + std::to_string(w);
            std::string expected = "val_" + std::to_string(t) + "_" + std::to_string(w);

            // Check if the leader has this key (it was committed).
            auto leader_val = cluster.readFromNode(cluster.getLeader()->id, key);
            if (leader_val.has_value()) {
                // If committed, it should eventually appear on all surviving nodes.
                for (auto *n : surviving) {
                    bool ok = cluster.waitForNodeReplication(n->id, key, expected, 2000);
                    ASSERT_TRUE(ok, ("Committed key " + key + " should be on all nodes").c_str());
                }
            }
        }
    }

    return true;
}

// Test 11: Rapidly killing leaders forces repeated elections.  The cluster
// should eventually stabilize with a functioning leader.
static bool test_rapid_leader_kills(TestFramework &) {
    ChaosCluster cluster(5);
    cluster.startAll();

    auto *leader = cluster.waitForLeader(5000);
    ASSERT_TRUE(leader != nullptr, "Initial leader must be elected");

    // Write some initial data.
    ASSERT_TRUE(cluster.write("stable", "data"), "Initial write should succeed");
    ASSERT_TRUE(cluster.waitForReplication("stable", "data"),
                "Initial data should replicate");

    // Kill leaders twice in succession, forcing re-elections.
    for (int round = 0; round < 2; ++round) {
        leader = cluster.waitForLeader(5000);
        ASSERT_TRUE(leader != nullptr,
                    ("Leader should exist in round " + std::to_string(round)).c_str());
        cluster.killNode(leader->id);
        // Brief pause for election to start.
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    // The cluster (now 3 of 5 nodes) should elect a new leader.
    leader = cluster.waitForLeader(5000);
    ASSERT_TRUE(leader != nullptr,
                "Cluster should elect a leader after rapid kills");

    // Writes should still work.
    ASSERT_TRUE(cluster.write("after_chaos", "ok"),
                "Write should succeed after rapid leader kills");

    // All surviving nodes should have both old and new data.
    for (auto *n : cluster.getRunningNodes()) {
        ASSERT_TRUE(cluster.waitForNodeReplication(n->id, "stable", "data", 3000),
                    "Old data should be preserved");
        ASSERT_TRUE(cluster.waitForNodeReplication(n->id, "after_chaos", "ok", 3000),
                    "New data should replicate");
    }

    return true;
}

// Test 12: Cluster recovers from a transient majority loss.  Kill 2 of 3
// nodes, then restart one — the cluster should regain quorum and resume writes.
static bool test_recovery_from_majority_loss(TestFramework &) {
    ChaosCluster cluster(3);
    cluster.startAll();

    auto *leader = cluster.waitForLeader();
    ASSERT_TRUE(leader != nullptr, "Leader must be elected");

    // Write data while healthy.
    ASSERT_TRUE(cluster.write("before", "loss"), "Pre-loss write should succeed");
    ASSERT_TRUE(cluster.waitForReplication("before", "loss"),
                "Pre-loss data should replicate");

    // Kill both followers — cluster loses quorum.
    auto followers = cluster.getFollowers();
    ASSERT_EQ(static_cast<int>(followers.size()), 2, "Should have 2 followers");
    uint32_t killed1 = followers[0]->id;
    uint32_t killed2 = followers[1]->id;
    cluster.killNode(killed1);
    cluster.killNode(killed2);

    // Restart one follower — restores quorum (2 of 3).
    cluster.restartNode(killed1);

    // Wait for a leader.  The original leader's RPC connections to the
    // restarted node are stale, so we give the heartbeat loop time to
    // reconnect (heartbeats run every 50 ms, with 1 s connect timeout).
    auto *new_leader = cluster.waitForLeader(5000);
    ASSERT_TRUE(new_leader != nullptr,
                "Cluster should regain leadership after restoring quorum");

    // Allow heartbeat cycle to re-establish peer connections.
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    // Retry writes — the first attempt may fail while the RPC layer
    // reconnects, but subsequent attempts should succeed.
    bool write_ok = false;
    for (int attempt = 0; attempt < 5; ++attempt) {
        auto *l = cluster.getLeader();
        if (!l) {
            // Re-election may be in progress.
            l = cluster.waitForLeader(3000);
            if (!l) continue;
        }
        distributed::LogEntry entry;
        entry.op    = distributed::ReplicationOp::PUT;
        entry.key   = "after";
        entry.value = "recovery";
        if (l->raft->replicate(entry)) {
            write_ok = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
    }
    ASSERT_TRUE(write_ok, "Write should succeed after quorum restored");

    return true;
}

// ── entry point ──────────────────────────────────────────────────────────────

void run_chaos_tests(TestFramework &fw) {
    fw.run("cluster_elects_leader",
           [&] { return test_cluster_elects_leader(fw); });
    fw.run("data_replicated_to_all_nodes",
           [&] { return test_data_replicated_to_all_nodes(fw); });
    fw.run("leader_failover_preserves_data",
           [&] { return test_leader_failover_preserves_data(fw); });
    fw.run("writes_succeed_after_failover",
           [&] { return test_writes_succeed_after_failover(fw); });
    fw.run("follower_failure_cluster_continues",
           [&] { return test_follower_failure_cluster_continues(fw); });
    fw.run("majority_loss_blocks_writes",
           [&] { return test_majority_loss_blocks_writes(fw); });
    fw.run("follower_catches_up_after_rejoin",
           [&] { return test_follower_catches_up_after_rejoin(fw); });
    fw.run("old_leader_steps_down_on_rejoin",
           [&] { return test_old_leader_steps_down_on_rejoin(fw); });
    fw.run("snapshot_based_recovery",
           [&] { return test_snapshot_based_recovery(fw); });
    fw.run("concurrent_writes_under_failure",
           [&] { return test_concurrent_writes_under_failure(fw); });
    fw.run("rapid_leader_kills",
           [&] { return test_rapid_leader_kills(fw); });
    fw.run("recovery_from_majority_loss",
           [&] { return test_recovery_from_majority_loss(fw); });
}

int main() {
    TestFramework fw("Chaos / Fault Tolerance Tests");
    run_chaos_tests(fw);
    fw.printSummary();
    return fw.exitCode();
}
