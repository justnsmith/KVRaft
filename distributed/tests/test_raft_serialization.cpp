#include "replication_types.h"
#include "test_framework.h"

#include <string>

// ── helpers ──────────────────────────────────────────────────────────────────

static distributed::LogEntry makeEntry(uint64_t term, uint64_t index,
                                       distributed::ReplicationOp op,
                                       const std::string &key,
                                       const std::string &value) {
    distributed::LogEntry e;
    e.term  = term;
    e.index = index;
    e.op    = op;
    e.key   = key;
    e.value = value;
    return e;
}

// ── tests ─────────────────────────────────────────────────────────────────────

static bool test_log_entry_roundtrip(TestFramework &) {
    auto orig = makeEntry(3, 42, distributed::ReplicationOp::PUT, "mykey", "myvalue");
    auto copy = distributed::LogEntry::deserialize(orig.serialize());

    ASSERT_EQ(copy.term,  orig.term,  "LogEntry term must roundtrip");
    ASSERT_EQ(copy.index, orig.index, "LogEntry index must roundtrip");
    ASSERT_EQ(static_cast<int>(copy.op), static_cast<int>(orig.op), "LogEntry op must roundtrip");
    ASSERT_EQ(copy.key,   orig.key,   "LogEntry key must roundtrip");
    ASSERT_EQ(copy.value, orig.value, "LogEntry value must roundtrip");
    return true;
}

// Keys/values containing pipe characters must survive (length-prefix encoding).
static bool test_log_entry_pipe_in_value(TestFramework &) {
    auto orig = makeEntry(1, 1, distributed::ReplicationOp::PUT,
                          "k|ey", "val|ue|with|pipes");
    auto copy = distributed::LogEntry::deserialize(orig.serialize());

    ASSERT_EQ(copy.key,   orig.key,   "Key with pipes must roundtrip");
    ASSERT_EQ(copy.value, orig.value, "Value with pipes must roundtrip");
    return true;
}

// Empty key and value are valid (edge case).
static bool test_log_entry_empty_key_value(TestFramework &) {
    auto orig = makeEntry(1, 1, distributed::ReplicationOp::DELETE, "", "");
    auto copy = distributed::LogEntry::deserialize(orig.serialize());

    ASSERT_EQ(copy.key,   std::string(""), "Empty key must roundtrip");
    ASSERT_EQ(copy.value, std::string(""), "Empty value must roundtrip");
    return true;
}

static bool test_request_vote_args_roundtrip(TestFramework &) {
    distributed::RequestVoteArgs orig{7, 3, 10, 2};
    auto copy = distributed::RequestVoteArgs::deserialize(orig.serialize());

    ASSERT_EQ(copy.term,           orig.term,           "RequestVoteArgs term");
    ASSERT_EQ(copy.candidate_id,   orig.candidate_id,   "RequestVoteArgs candidate_id");
    ASSERT_EQ(copy.last_log_index, orig.last_log_index, "RequestVoteArgs last_log_index");
    ASSERT_EQ(copy.last_log_term,  orig.last_log_term,  "RequestVoteArgs last_log_term");
    return true;
}

static bool test_request_vote_reply_roundtrip(TestFramework &) {
    // Granted.
    {
        distributed::RequestVoteReply orig{5, true};
        auto copy = distributed::RequestVoteReply::deserialize(orig.serialize());
        ASSERT_EQ(copy.term,         orig.term,         "RequestVoteReply term (granted)");
        ASSERT_EQ(copy.vote_granted, orig.vote_granted, "RequestVoteReply vote_granted=true");
    }
    // Denied.
    {
        distributed::RequestVoteReply orig{5, false};
        auto copy = distributed::RequestVoteReply::deserialize(orig.serialize());
        ASSERT_EQ(copy.vote_granted, orig.vote_granted, "RequestVoteReply vote_granted=false");
    }
    return true;
}

static bool test_append_entries_args_roundtrip_empty(TestFramework &) {
    distributed::AppendEntriesArgs orig;
    orig.term           = 4;
    orig.leader_id      = 1;
    orig.prev_log_index = 3;
    orig.prev_log_term  = 2;
    orig.leader_commit  = 3;

    auto copy = distributed::AppendEntriesArgs::deserialize(orig.serialize());

    ASSERT_EQ(copy.term,           orig.term,           "AE term");
    ASSERT_EQ(copy.leader_id,      orig.leader_id,      "AE leader_id");
    ASSERT_EQ(copy.prev_log_index, orig.prev_log_index, "AE prev_log_index");
    ASSERT_EQ(copy.prev_log_term,  orig.prev_log_term,  "AE prev_log_term");
    ASSERT_EQ(copy.leader_commit,  orig.leader_commit,  "AE leader_commit");
    ASSERT_EQ(copy.entries.size(), size_t(0),           "AE entries should be empty");
    return true;
}

static bool test_append_entries_args_roundtrip_with_entries(TestFramework &) {
    distributed::AppendEntriesArgs orig;
    orig.term           = 2;
    orig.leader_id      = 1;
    orig.prev_log_index = 0;
    orig.prev_log_term  = 0;
    orig.leader_commit  = 0;
    orig.entries.push_back(makeEntry(2, 1, distributed::ReplicationOp::PUT,    "alpha", "one"));
    orig.entries.push_back(makeEntry(2, 2, distributed::ReplicationOp::DELETE, "beta",  ""));

    auto copy = distributed::AppendEntriesArgs::deserialize(orig.serialize());

    ASSERT_EQ(copy.entries.size(), size_t(2), "AE should carry 2 entries");
    ASSERT_EQ(copy.entries[0].key,   std::string("alpha"), "Entry 0 key");
    ASSERT_EQ(copy.entries[0].value, std::string("one"),   "Entry 0 value");
    ASSERT_EQ(copy.entries[1].key,   std::string("beta"),  "Entry 1 key");
    ASSERT_EQ(static_cast<int>(copy.entries[1].op),
              static_cast<int>(distributed::ReplicationOp::DELETE), "Entry 1 op DELETE");
    return true;
}

static bool test_append_entries_reply_roundtrip(TestFramework &) {
    // Success reply.
    {
        distributed::AppendEntriesReply orig{3, true, 0, 0};
        auto copy = distributed::AppendEntriesReply::deserialize(orig.serialize());
        ASSERT_EQ(copy.term,    orig.term,    "AE reply term");
        ASSERT_EQ(copy.success, orig.success, "AE reply success=true");
    }
    // Conflict reply.
    {
        distributed::AppendEntriesReply orig{3, false, 5, 2};
        auto copy = distributed::AppendEntriesReply::deserialize(orig.serialize());
        ASSERT_EQ(copy.success,        false,        "AE reply success=false");
        ASSERT_EQ(copy.conflict_index, uint64_t(5),  "AE reply conflict_index");
        ASSERT_EQ(copy.conflict_term,  uint64_t(2),  "AE reply conflict_term");
    }
    return true;
}

// ── entry point ───────────────────────────────────────────────────────────────

void run_raft_serialization_tests(TestFramework &fw) {
    fw.run("log_entry_roundtrip",                      [&] { return test_log_entry_roundtrip(fw); });
    fw.run("log_entry_pipe_in_value",                  [&] { return test_log_entry_pipe_in_value(fw); });
    fw.run("log_entry_empty_key_value",                [&] { return test_log_entry_empty_key_value(fw); });
    fw.run("request_vote_args_roundtrip",              [&] { return test_request_vote_args_roundtrip(fw); });
    fw.run("request_vote_reply_roundtrip",             [&] { return test_request_vote_reply_roundtrip(fw); });
    fw.run("append_entries_args_roundtrip_empty",      [&] { return test_append_entries_args_roundtrip_empty(fw); });
    fw.run("append_entries_args_roundtrip_with_entries",[&]{ return test_append_entries_args_roundtrip_with_entries(fw); });
    fw.run("append_entries_reply_roundtrip",           [&] { return test_append_entries_reply_roundtrip(fw); });
}
