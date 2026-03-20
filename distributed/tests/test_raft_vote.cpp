#include "raft_node.h"
#include "replication_types.h"
#include "test_framework.h"

#include <filesystem>
#include <string>
#include <unistd.h>

// ── helpers ──────────────────────────────────────────────────────────────────

static int g_dir_counter = 0;

static std::string makeTempDir() {
    std::string path = "/tmp/raft_vote_test_" + std::to_string(getpid())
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

// Shorthand for a RequestVote RPC.
static distributed::RequestVoteArgs voteArgs(uint64_t term, uint32_t candidate,
                                             uint64_t last_idx = 0, uint64_t last_term = 0) {
    return {term, candidate, last_idx, last_term};
}

// Append a single entry to a node's log by driving handleAppendEntries.
static void appendEntry(distributed::RaftNode &node, uint64_t leader_term,
                        uint64_t prev_idx, uint64_t prev_term,
                        uint64_t entry_index, uint64_t entry_term,
                        const std::string &key = "k", const std::string &val = "v") {
    distributed::AppendEntriesArgs args;
    args.term           = leader_term;
    args.leader_id      = 99;
    args.prev_log_index = prev_idx;
    args.prev_log_term  = prev_term;
    args.leader_commit  = 0;
    distributed::LogEntry e;
    e.term  = entry_term;
    e.index = entry_index;
    e.op    = distributed::ReplicationOp::PUT;
    e.key   = key;
    e.value = val;
    args.entries.push_back(e);
    node.handleAppendEntries(args);
}

// ── tests ─────────────────────────────────────────────────────────────────────

// A fresh node with term 0 should grant a vote for term 1.
static bool test_vote_granted_higher_term(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    auto reply = node.handleRequestVote(voteArgs(1, 2));

    ASSERT_TRUE(reply.vote_granted, "Vote should be granted for a newer term");
    ASSERT_EQ(reply.term, uint64_t(1), "Reply term should match the candidate's term");
    ASSERT_EQ(node.currentTerm(), uint64_t(1), "Node term should advance to candidate's term");
    ASSERT_EQ(node.votedFor(), int32_t(2), "Node should record a vote for candidate 2");

    std::filesystem::remove_all(dir);
    return true;
}

// Vote should be rejected if the candidate's term is older than ours.
static bool test_vote_rejected_stale_term(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Advance our term to 5 by receiving a heartbeat.
    distributed::AppendEntriesArgs hb;
    hb.term      = 5;
    hb.leader_id = 99;
    node.handleAppendEntries(hb);

    auto reply = node.handleRequestVote(voteArgs(3, 2));

    ASSERT_TRUE(!reply.vote_granted, "Vote should be rejected for stale term");
    ASSERT_EQ(reply.term, uint64_t(5), "Reply term should carry our current term");

    std::filesystem::remove_all(dir);
    return true;
}

// A node that already voted for someone else in the same term must reject.
static bool test_vote_rejected_already_voted(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Vote for node 2 in term 1.
    auto first = node.handleRequestVote(voteArgs(1, 2));
    ASSERT_TRUE(first.vote_granted, "First vote for node 2 should succeed");

    // Now node 3 requests a vote for the same term.
    auto second = node.handleRequestVote(voteArgs(1, 3));
    ASSERT_TRUE(!second.vote_granted, "Vote for node 3 should be rejected (already voted for 2)");

    std::filesystem::remove_all(dir);
    return true;
}

// Receiving the same RequestVote from the same candidate again should be idempotent.
static bool test_vote_idempotent_same_candidate(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    auto first  = node.handleRequestVote(voteArgs(1, 2));
    auto second = node.handleRequestVote(voteArgs(1, 2));

    ASSERT_TRUE(first.vote_granted,  "First vote should be granted");
    ASSERT_TRUE(second.vote_granted, "Repeat vote for same candidate should also be granted");
    ASSERT_EQ(node.votedFor(), int32_t(2), "votedFor should remain 2");

    std::filesystem::remove_all(dir);
    return true;
}

// Candidate whose log is behind our log should not receive a vote (Raft §5.4).
static bool test_vote_rejected_stale_log(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Give our node an entry at index=1, term=1.
    appendEntry(node, /*leader_term=*/1, /*prev_idx=*/0, /*prev_term=*/0,
                /*entry_index=*/1, /*entry_term=*/1);

    // Candidate claims last_log_index=0, last_log_term=0 — behind our log.
    // Use term 2 so the term check passes, but log check fails.
    auto reply = node.handleRequestVote(voteArgs(/*term=*/2, /*candidate=*/2,
                                                 /*last_idx=*/0, /*last_term=*/0));
    ASSERT_TRUE(!reply.vote_granted, "Vote should be denied: candidate log is behind ours");

    std::filesystem::remove_all(dir);
    return true;
}

// Candidate with an equal (or better) log should get the vote.
static bool test_vote_granted_equal_log(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Our node has entry at index=1, term=1.
    appendEntry(node, 1, 0, 0, 1, 1);

    // Candidate also has last_log_index=1, last_log_term=1 — same as us.
    auto reply = node.handleRequestVote(voteArgs(2, 2, 1, 1));
    ASSERT_TRUE(reply.vote_granted, "Vote should be granted: candidate log is equally up-to-date");

    std::filesystem::remove_all(dir);
    return true;
}

// A node in CANDIDATE role that sees a higher term in a RequestVote should
// step down to FOLLOWER before granting the vote.
static bool test_candidate_steps_down_on_higher_term(TestFramework &) {
    auto dir = makeTempDir();
    distributed::RaftNode node(makeConfig(1), dir);

    // Simulate node becoming CANDIDATE for term 1 by voting for itself.
    // (We can do this by having it receive a vote request from itself — not realistic
    // but sufficient to advance term and set voted_for.  In practice the node calls
    // startElection(), but we can't do that without live threads.  Instead drive it
    // through a vote for node 1 in term 1.)
    node.handleRequestVote(voteArgs(1, 1)); // node 1 votes for itself → term=1

    // Now an RPC arrives from a legitimate candidate with term=2.
    auto reply = node.handleRequestVote(voteArgs(2, 3, 0, 0));

    ASSERT_TRUE(reply.vote_granted, "Node should step down and grant vote for higher term");
    ASSERT_EQ(node.currentTerm(), uint64_t(2), "Term should advance to 2");
    ASSERT_TRUE(node.role() == distributed::NodeRole::FOLLOWER, "Node should be FOLLOWER after stepping down");

    std::filesystem::remove_all(dir);
    return true;
}

// ── entry point ───────────────────────────────────────────────────────────────

void run_raft_vote_tests(TestFramework &fw) {
    fw.run("vote_granted_higher_term",          [&] { return test_vote_granted_higher_term(fw); });
    fw.run("vote_rejected_stale_term",          [&] { return test_vote_rejected_stale_term(fw); });
    fw.run("vote_rejected_already_voted",       [&] { return test_vote_rejected_already_voted(fw); });
    fw.run("vote_idempotent_same_candidate",    [&] { return test_vote_idempotent_same_candidate(fw); });
    fw.run("vote_rejected_stale_log",           [&] { return test_vote_rejected_stale_log(fw); });
    fw.run("vote_granted_equal_log",            [&] { return test_vote_granted_equal_log(fw); });
    fw.run("candidate_steps_down_higher_term",  [&] { return test_candidate_steps_down_on_higher_term(fw); });
}
