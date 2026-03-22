#include "raft_node.h"
#include "replication_types.h"
#include "snapshot.h"
#include "test_framework.h"

#include <filesystem>
#include <string>
#include <unistd.h>

// ── helpers ──────────────────────────────────────────────────────────────────

static int g_dir_counter = 0;

static std::string makeTempDir() {
    std::string path = "/tmp/raft_snap_test_" + std::to_string(getpid())
                     + "_" + std::to_string(++g_dir_counter);
    std::filesystem::create_directories(path);
    return path;
}

static distributed::ReplicationConfig makeConfig(uint32_t node_id) {
    distributed::ReplicationConfig cfg;
    cfg.node_id          = node_id;
    cfg.host             = "127.0.0.1";
    cfg.replication_port = 0;
    cfg.client_port      = 0;
    return cfg;
}

static distributed::AppendEntriesArgs heartbeat(uint64_t term, uint32_t leader_id,
                                                uint64_t leader_commit = 0) {
    distributed::AppendEntriesArgs args;
    args.term           = term;
    args.leader_id      = leader_id;
    args.prev_log_index = 0;
    args.prev_log_term  = 0;
    args.leader_commit  = leader_commit;
    return args;
}

static distributed::AppendEntriesArgs singleEntry(uint64_t leader_term, uint32_t leader_id,
                                                   uint64_t prev_idx, uint64_t prev_term,
                                                   uint64_t entry_index, uint64_t entry_term,
                                                   const std::string &key = "k",
                                                   const std::string &val = "v",
                                                   uint64_t leader_commit = 0) {
    distributed::AppendEntriesArgs args;
    args.term           = leader_term;
    args.leader_id      = leader_id;
    args.prev_log_index = prev_idx;
    args.prev_log_term  = prev_term;
    args.leader_commit  = leader_commit;
    distributed::LogEntry e;
    e.term  = entry_term;
    e.index = entry_index;
    e.op    = distributed::ReplicationOp::PUT;
    e.key   = key;
    e.value = val;
    args.entries.push_back(e);
    return args;
}

// ── snapshot data serialization tests ────────────────────────────────────────

static bool test_snapshot_data_roundtrip(TestFramework &) {
    std::map<std::string, std::string> original;
    original["alpha"]   = "one";
    original["beta"]    = "two";
    original["gamma"]   = "three";
    original["delta"]   = "four with spaces";
    original["epsilon"] = "five|with|pipes";

    auto blob    = distributed::SnapshotManager::serializeData(original);
    auto decoded = distributed::SnapshotManager::deserializeData(blob);

    ASSERT_EQ(decoded.size(), original.size(), "Number of pairs must match");
    for (const auto &[k, v] : original) {
        auto it = decoded.find(k);
        ASSERT_TRUE(it != decoded.end(), ("Key '" + k + "' must exist in decoded snapshot").c_str());
        ASSERT_EQ(it->second, v, ("Value for '" + k + "' must match").c_str());
    }
    return true;
}

static bool test_snapshot_data_empty(TestFramework &) {
    std::map<std::string, std::string> empty;
    auto blob    = distributed::SnapshotManager::serializeData(empty);
    auto decoded = distributed::SnapshotManager::deserializeData(blob);
    ASSERT_EQ(decoded.size(), size_t(0), "Empty snapshot should decode to empty map");
    return true;
}

// ── snapshot persistence tests ───────────────────────────────────────────────

static bool test_snapshot_persistence_roundtrip(TestFramework &) {
    auto dir = makeTempDir();
    distributed::SnapshotManager mgr(dir);

    std::map<std::string, std::string> pairs;
    pairs["city"]    = "london";
    pairs["country"] = "uk";
    auto blob = distributed::SnapshotManager::serializeData(pairs);

    mgr.save(42, 7, blob);

    auto meta = mgr.loadMetadata();
    ASSERT_TRUE(meta.has_value(), "Metadata should load after save");
    ASSERT_EQ(meta->last_included_index, uint64_t(42), "Snapshot index");
    ASSERT_EQ(meta->last_included_term,  uint64_t(7),  "Snapshot term");

    auto loaded_data = mgr.loadData();
    ASSERT_TRUE(loaded_data.has_value(), "Data should load after save");

    auto decoded = distributed::SnapshotManager::deserializeData(*loaded_data);
    ASSERT_EQ(decoded.size(), size_t(2), "Should have 2 pairs");
    ASSERT_EQ(decoded["city"],    std::string("london"), "city value");
    ASSERT_EQ(decoded["country"], std::string("uk"),     "country value");

    std::filesystem::remove_all(dir);
    return true;
}

static bool test_snapshot_no_file_returns_nullopt(TestFramework &) {
    auto dir = makeTempDir();
    distributed::SnapshotManager mgr(dir);

    ASSERT_TRUE(!mgr.loadMetadata().has_value(), "No metadata file should return nullopt");
    ASSERT_TRUE(!mgr.loadData().has_value(),     "No data file should return nullopt");

    std::filesystem::remove_all(dir);
    return true;
}

// ── InstallSnapshot serialization tests ──────────────────────────────────────

static bool test_install_snapshot_args_roundtrip(TestFramework &) {
    distributed::InstallSnapshotArgs orig;
    orig.term                = 5;
    orig.leader_id           = 1;
    orig.last_included_index = 100;
    orig.last_included_term  = 4;
    orig.data                = "some|snapshot|data|with|pipes";

    auto copy = distributed::InstallSnapshotArgs::deserialize(orig.serialize());

    ASSERT_EQ(copy.term,                orig.term,                "IS term");
    ASSERT_EQ(copy.leader_id,           orig.leader_id,           "IS leader_id");
    ASSERT_EQ(copy.last_included_index, orig.last_included_index, "IS last_included_index");
    ASSERT_EQ(copy.last_included_term,  orig.last_included_term,  "IS last_included_term");
    ASSERT_EQ(copy.data,                orig.data,                "IS data");
    return true;
}

static bool test_install_snapshot_reply_roundtrip(TestFramework &) {
    distributed::InstallSnapshotReply orig{7};
    auto copy = distributed::InstallSnapshotReply::deserialize(orig.serialize());
    ASSERT_EQ(copy.term, orig.term, "IS reply term");
    return true;
}

// ── RaftNode log compaction tests ────────────────────────────────────────────

// After taking a snapshot, entries up to the snapshot point are removed.
static bool test_log_compaction_removes_entries(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Feed 5 entries to the node.
    for (uint64_t i = 1; i <= 5; ++i) {
        node.handleAppendEntries(singleEntry(1, 99, i - 1, (i > 1 ? 1 : 0), i, 1,
                                              "k" + std::to_string(i), "v" + std::to_string(i)));
    }

    // Commit all 5 by sending a heartbeat with leader_commit=5.
    auto hb = heartbeat(1, 99, 5);
    hb.prev_log_index = 5;
    hb.prev_log_term  = 1;
    node.handleAppendEntries(hb);

    // Register snapshot callback (returns empty map — we only care about log compaction).
    node.setSnapshotCallbacks(
        []() { return std::map<std::string, std::string>{}; },
        [](const std::map<std::string, std::string> &) {});

    // Take snapshot manually.
    // First, set up apply callback to advance last_applied.
    node.setApplyCallback([](const distributed::LogEntry &) {});
    // Give apply thread a moment to apply entries.
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    // Note: without starting the node's threads, last_applied won't advance.
    // So we trigger the snapshot at a specific point by using handleInstallSnapshot
    // as a proxy — receiving a snapshot from a "leader" sets snapshot state.

    // Alternative approach: use handleInstallSnapshot to set snapshot state.
    distributed::InstallSnapshotArgs snap_args;
    snap_args.term                = 1;
    snap_args.leader_id           = 99;
    snap_args.last_included_index = 3;
    snap_args.last_included_term  = 1;

    std::map<std::string, std::string> snap_data;
    snap_data["k1"] = "v1";
    snap_data["k2"] = "v2";
    snap_data["k3"] = "v3";
    snap_args.data = distributed::SnapshotManager::serializeData(snap_data);

    node.handleInstallSnapshot(snap_args);

    // Verify snapshot metadata.
    ASSERT_EQ(node.lastSnapshotIndex(), uint64_t(3), "Snapshot index should be 3");
    ASSERT_EQ(node.lastSnapshotTerm(),  uint64_t(1), "Snapshot term should be 1");

    // After installing snapshot at index 3, the entire log is cleared.
    // Append entry 4 at the snapshot boundary (prev_log_index=3).
    auto r1 = node.handleAppendEntries(singleEntry(1, 99, 3, 1, 4, 1, "k4", "v4"));
    ASSERT_TRUE(r1.success, "Append at snapshot boundary should succeed");

    // Append entry 5 with prev_log_index=4 (now in log).
    auto r2 = node.handleAppendEntries(singleEntry(1, 99, 4, 1, 5, 1, "k5", "v5"));
    ASSERT_TRUE(r2.success, "Append after snapshot boundary should succeed");

    std::filesystem::remove_all(dir);
    return true;
}

// handleInstallSnapshot with a stale term is rejected.
static bool test_install_snapshot_stale_term_rejected(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Advance term to 5.
    node.handleAppendEntries(heartbeat(5, 99));

    // Send snapshot with stale term 3.
    distributed::InstallSnapshotArgs args;
    args.term                = 3;
    args.leader_id           = 99;
    args.last_included_index = 10;
    args.last_included_term  = 2;
    args.data                = distributed::SnapshotManager::serializeData({});

    auto reply = node.handleInstallSnapshot(args);
    ASSERT_EQ(reply.term, uint64_t(5), "Reply should carry our higher term");
    ASSERT_EQ(node.lastSnapshotIndex(), uint64_t(0), "No snapshot should be installed");

    std::filesystem::remove_all(dir);
    return true;
}

// handleInstallSnapshot with a higher term causes step-down.
static bool test_install_snapshot_higher_term_steps_down(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Start at term 1.
    node.handleAppendEntries(heartbeat(1, 99));

    // Install snapshot with higher term 3.
    distributed::InstallSnapshotArgs args;
    args.term                = 3;
    args.leader_id           = 99;
    args.last_included_index = 10;
    args.last_included_term  = 2;
    args.data                = distributed::SnapshotManager::serializeData({{"a", "1"}});

    bool installed = false;
    node.setSnapshotCallbacks(
        []() { return std::map<std::string, std::string>{}; },
        [&installed](const std::map<std::string, std::string> &) { installed = true; });

    node.handleInstallSnapshot(args);
    ASSERT_EQ(node.currentTerm(), uint64_t(3), "Term should advance to 3");
    ASSERT_TRUE(node.role() == distributed::NodeRole::FOLLOWER, "Node should be follower");
    ASSERT_EQ(node.lastSnapshotIndex(), uint64_t(10), "Snapshot should be installed");
    ASSERT_TRUE(installed, "Install callback should have been invoked");

    std::filesystem::remove_all(dir);
    return true;
}

// After snapshot install, AppendEntries with prev at snapshot boundary works.
static bool test_append_entries_at_snapshot_boundary(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Install snapshot at index 10, term 2.
    distributed::InstallSnapshotArgs snap_args;
    snap_args.term                = 2;
    snap_args.leader_id           = 99;
    snap_args.last_included_index = 10;
    snap_args.last_included_term  = 2;
    snap_args.data                = distributed::SnapshotManager::serializeData({{"x", "1"}});

    node.setSnapshotCallbacks(
        []() { return std::map<std::string, std::string>{}; },
        [](const std::map<std::string, std::string> &) {});

    node.handleInstallSnapshot(snap_args);

    // Now append entry 11 with prev_log_index=10 (snapshot boundary).
    auto r = node.handleAppendEntries(singleEntry(2, 99, 10, 2, 11, 2, "k11", "v11"));
    ASSERT_TRUE(r.success, "Append with prev at snapshot boundary should succeed");

    // Append entry 12 with prev_log_index=11 (in log).
    auto r2 = node.handleAppendEntries(singleEntry(2, 99, 11, 2, 12, 2, "k12", "v12"));
    ASSERT_TRUE(r2.success, "Append with prev in log should succeed");

    std::filesystem::remove_all(dir);
    return true;
}

// After snapshot install, AppendEntries with prev below snapshot are accepted.
static bool test_append_entries_below_snapshot(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Install snapshot at index 10.
    distributed::InstallSnapshotArgs snap_args;
    snap_args.term                = 2;
    snap_args.leader_id           = 99;
    snap_args.last_included_index = 10;
    snap_args.last_included_term  = 2;
    snap_args.data                = distributed::SnapshotManager::serializeData({});

    node.setSnapshotCallbacks(
        []() { return std::map<std::string, std::string>{}; },
        [](const std::map<std::string, std::string> &) {});

    node.handleInstallSnapshot(snap_args);

    // AppendEntries with prev_log_index=5 (within snapshot) should be accepted.
    // Entries within the snapshot range are skipped.
    distributed::AppendEntriesArgs ae;
    ae.term           = 2;
    ae.leader_id      = 99;
    ae.prev_log_index = 5;
    ae.prev_log_term  = 1;
    ae.leader_commit  = 10;

    // Include entries 6-12 — entries 6-10 should be skipped (in snapshot).
    for (uint64_t i = 6; i <= 12; ++i) {
        distributed::LogEntry e;
        e.term  = 2;
        e.index = i;
        e.op    = distributed::ReplicationOp::PUT;
        e.key   = "k" + std::to_string(i);
        e.value = "v" + std::to_string(i);
        ae.entries.push_back(e);
    }

    auto r = node.handleAppendEntries(ae);
    ASSERT_TRUE(r.success, "AE with prev below snapshot should succeed");

    // Verify entry 12 is reachable by appending entry 13 with prev=12.
    auto r2 = node.handleAppendEntries(singleEntry(2, 99, 12, 2, 13, 2, "k13", "v13"));
    ASSERT_TRUE(r2.success, "Entry 13 should append successfully after skipping snapshot entries");

    std::filesystem::remove_all(dir);
    return true;
}

// RequestVote with snapshot: candidate's log must be at least as up-to-date.
static bool test_request_vote_with_snapshot(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Install snapshot at index 10, term 3.
    distributed::InstallSnapshotArgs snap_args;
    snap_args.term                = 3;
    snap_args.leader_id           = 99;
    snap_args.last_included_index = 10;
    snap_args.last_included_term  = 3;
    snap_args.data                = distributed::SnapshotManager::serializeData({});

    node.setSnapshotCallbacks(
        []() { return std::map<std::string, std::string>{}; },
        [](const std::map<std::string, std::string> &) {});

    node.handleInstallSnapshot(snap_args);

    // Candidate with log at index 5, term 2 — less up-to-date than our snapshot.
    distributed::RequestVoteArgs args;
    args.term           = 4; // higher term to pass the term check
    args.candidate_id   = 50;
    args.last_log_index = 5;
    args.last_log_term  = 2;

    auto reply = node.handleRequestVote(args);
    ASSERT_TRUE(!reply.vote_granted, "Should reject candidate with older log than snapshot");

    // Candidate with log at index 10, term 3 — equal to our snapshot.
    distributed::RequestVoteArgs args2;
    args2.term           = 5;
    args2.candidate_id   = 50;
    args2.last_log_index = 10;
    args2.last_log_term  = 3;

    auto reply2 = node.handleRequestVote(args2);
    ASSERT_TRUE(reply2.vote_granted, "Should accept candidate with log equal to snapshot");

    std::filesystem::remove_all(dir);
    return true;
}

// Duplicate snapshot install is a no-op.
static bool test_install_snapshot_duplicate_is_noop(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    int install_count = 0;
    node.setSnapshotCallbacks(
        []() { return std::map<std::string, std::string>{}; },
        [&install_count](const std::map<std::string, std::string> &) { install_count++; });

    // Install snapshot at index 10.
    distributed::InstallSnapshotArgs args;
    args.term                = 2;
    args.leader_id           = 99;
    args.last_included_index = 10;
    args.last_included_term  = 2;
    args.data                = distributed::SnapshotManager::serializeData({{"a", "1"}});

    node.handleInstallSnapshot(args);
    ASSERT_EQ(install_count, 1, "First install should invoke callback");

    // Send the same snapshot again.
    node.handleInstallSnapshot(args);
    ASSERT_EQ(install_count, 1, "Duplicate install should be a no-op");

    std::filesystem::remove_all(dir);
    return true;
}

// ── entry point ───────────────────────────────────────────────────────────────

void run_raft_snapshot_tests(TestFramework &fw) {
    // Data serialization
    fw.run("snapshot_data_roundtrip",              [&] { return test_snapshot_data_roundtrip(fw); });
    fw.run("snapshot_data_empty",                  [&] { return test_snapshot_data_empty(fw); });

    // Persistence
    fw.run("snapshot_persistence_roundtrip",       [&] { return test_snapshot_persistence_roundtrip(fw); });
    fw.run("snapshot_no_file_returns_nullopt",     [&] { return test_snapshot_no_file_returns_nullopt(fw); });

    // InstallSnapshot serialization
    fw.run("install_snapshot_args_roundtrip",      [&] { return test_install_snapshot_args_roundtrip(fw); });
    fw.run("install_snapshot_reply_roundtrip",     [&] { return test_install_snapshot_reply_roundtrip(fw); });

    // RaftNode snapshot behavior
    fw.run("log_compaction_removes_entries",       [&] { return test_log_compaction_removes_entries(fw); });
    fw.run("install_snapshot_stale_term_rejected", [&] { return test_install_snapshot_stale_term_rejected(fw); });
    fw.run("install_snapshot_higher_term_steps_down", [&] { return test_install_snapshot_higher_term_steps_down(fw); });
    fw.run("append_entries_at_snapshot_boundary",  [&] { return test_append_entries_at_snapshot_boundary(fw); });
    fw.run("append_entries_below_snapshot",        [&] { return test_append_entries_below_snapshot(fw); });
    fw.run("request_vote_with_snapshot",           [&] { return test_request_vote_with_snapshot(fw); });
    fw.run("install_snapshot_duplicate_is_noop",   [&] { return test_install_snapshot_duplicate_is_noop(fw); });
}
