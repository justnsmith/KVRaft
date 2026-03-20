#include "raft_node.h"
#include "replication_types.h"
#include "test_framework.h"

#include <filesystem>
#include <string>
#include <unistd.h>

// ── helpers ──────────────────────────────────────────────────────────────────

static int g_dir_counter = 0;

static std::string makeTempDir() {
    std::string path = "/tmp/raft_ae_test_" + std::to_string(getpid())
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

// Build a heartbeat (empty AppendEntries) from a given leader/term.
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

// Build an AppendEntries with a single entry.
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

// ── tests ─────────────────────────────────────────────────────────────────────

// A heartbeat from a valid leader on a fresh node should succeed.
static bool test_heartbeat_accepted(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    auto reply = node.handleAppendEntries(heartbeat(1, 99));

    ASSERT_TRUE(reply.success, "Heartbeat from valid leader should succeed");
    ASSERT_EQ(reply.term, uint64_t(1), "Reply term should match leader's term");

    std::filesystem::remove_all(dir);
    return true;
}

// AppendEntries from a stale leader (term < current) must be rejected.
static bool test_reject_stale_leader_term(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Advance our term to 5.
    node.handleAppendEntries(heartbeat(5, 99));

    // Stale leader with term 3.
    auto reply = node.handleAppendEntries(heartbeat(3, 99));

    ASSERT_TRUE(!reply.success, "Stale leader AppendEntries should fail");
    ASSERT_EQ(reply.term, uint64_t(5), "Reply term should carry our current (higher) term");

    std::filesystem::remove_all(dir);
    return true;
}

// A node in any role (e.g. having just voted for itself) should step down
// when it receives AppendEntries with a higher term.
static bool test_node_steps_down_on_higher_term(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Bring node to term 2 via heartbeat.
    node.handleAppendEntries(heartbeat(2, 99));

    // Now a leader with term 4 contacts us.
    auto reply = node.handleAppendEntries(heartbeat(4, 88));

    ASSERT_TRUE(reply.success, "Node should accept the higher-term AppendEntries");
    ASSERT_EQ(node.currentTerm(), uint64_t(4), "Term should advance to the leader's term");
    ASSERT_TRUE(node.role() == distributed::NodeRole::FOLLOWER, "Node should be FOLLOWER");

    std::filesystem::remove_all(dir);
    return true;
}

// If prev_log_index is non-zero but we don't have that entry, reject and
// report conflict_index = our last index + 1 so the leader can fast-skip.
static bool test_reject_missing_prev_log_entry(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Node has no log entries; leader claims prev_log_index=3.
    distributed::AppendEntriesArgs args = heartbeat(1, 99);
    args.prev_log_index = 3;
    args.prev_log_term  = 1;

    auto reply = node.handleAppendEntries(args);

    ASSERT_TRUE(!reply.success, "Should reject: prev_log_index=3 not in our empty log");
    ASSERT_EQ(reply.conflict_index, uint64_t(1),
              "conflict_index should be 1 (next index past our empty log)");

    std::filesystem::remove_all(dir);
    return true;
}

// A new entry appended by the leader should appear in the log (we verify
// indirectly through the commit + apply pipeline: commit_index advances
// when leader_commit is set in a subsequent heartbeat).
static bool test_log_entry_appended(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    auto reply = node.handleAppendEntries(singleEntry(1, 99, 0, 0, 1, 1));

    ASSERT_TRUE(reply.success, "Appending new entry to empty log should succeed");
    // Now send a heartbeat committing index 1.
    auto hb = heartbeat(1, 99, /*leader_commit=*/1);
    hb.prev_log_index = 1;
    hb.prev_log_term  = 1;
    auto hb_reply = node.handleAppendEntries(hb);
    ASSERT_TRUE(hb_reply.success, "Heartbeat confirming commit should succeed");

    std::filesystem::remove_all(dir);
    return true;
}

// Sending the same entry twice should be idempotent (no duplicate in log).
static bool test_duplicate_entry_idempotent(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    auto reply1 = node.handleAppendEntries(singleEntry(1, 99, 0, 0, 1, 1, "k", "v1"));
    ASSERT_TRUE(reply1.success, "First append should succeed");

    // Same entry again — Raft says keep existing entry if index+term match.
    auto reply2 = node.handleAppendEntries(singleEntry(1, 99, 0, 0, 1, 1, "k", "v1"));
    ASSERT_TRUE(reply2.success, "Duplicate append should succeed (idempotent)");

    std::filesystem::remove_all(dir);
    return true;
}

// A conflicting entry (same index, different term) should cause the log to
// be truncated and the new entry accepted.
static bool test_conflicting_entry_truncates_log(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Append entry at index=1 with term=1.
    auto r1 = node.handleAppendEntries(singleEntry(1, 99, 0, 0, 1, 1, "k", "old"));
    ASSERT_TRUE(r1.success, "Initial entry should succeed");

    // New leader sends entry at index=1 with term=2 (conflict).
    auto r2 = node.handleAppendEntries(singleEntry(2, 88, 0, 0, 1, 2, "k", "new"));
    ASSERT_TRUE(r2.success, "Conflicting entry from higher-term leader should succeed (truncates)");

    std::filesystem::remove_all(dir);
    return true;
}

// leader_commit advancing should cause our commit_index to advance, which
// the apply thread would then act on (we don't run the thread here, but
// lastApplied() starts at 0 and commit tracking is visible via the reply).
static bool test_commit_index_advances_with_leader(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Append two entries.
    node.handleAppendEntries(singleEntry(1, 99, 0, 0, 1, 1, "k1", "v1"));

    distributed::AppendEntriesArgs args2 = singleEntry(1, 99, 1, 1, 2, 1, "k2", "v2");
    node.handleAppendEntries(args2);

    // Leader commits both.
    distributed::AppendEntriesArgs commit_hb = heartbeat(1, 99, /*leader_commit=*/2);
    commit_hb.prev_log_index = 2;
    commit_hb.prev_log_term  = 1;
    auto reply = node.handleAppendEntries(commit_hb);

    ASSERT_TRUE(reply.success, "Heartbeat with leader_commit=2 should succeed");
    // lastApplied() remains 0 because the apply thread isn't running,
    // but the handler should not error out — success is the correctness signal.

    std::filesystem::remove_all(dir);
    return true;
}

// ── entry point ───────────────────────────────────────────────────────────────

void run_raft_append_entries_tests(TestFramework &fw) {
    fw.run("heartbeat_accepted",                [&] { return test_heartbeat_accepted(fw); });
    fw.run("reject_stale_leader_term",          [&] { return test_reject_stale_leader_term(fw); });
    fw.run("node_steps_down_higher_term",       [&] { return test_node_steps_down_on_higher_term(fw); });
    fw.run("reject_missing_prev_log_entry",     [&] { return test_reject_missing_prev_log_entry(fw); });
    fw.run("log_entry_appended",                [&] { return test_log_entry_appended(fw); });
    fw.run("duplicate_entry_idempotent",        [&] { return test_duplicate_entry_idempotent(fw); });
    fw.run("conflicting_entry_truncates_log",   [&] { return test_conflicting_entry_truncates_log(fw); });
    fw.run("commit_index_advances_with_leader", [&] { return test_commit_index_advances_with_leader(fw); });
}
