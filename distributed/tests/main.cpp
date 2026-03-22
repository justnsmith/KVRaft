#include "test_framework.h"

void run_raft_vote_tests(TestFramework &fw);
void run_raft_append_entries_tests(TestFramework &fw);
void run_raft_serialization_tests(TestFramework &fw);
void run_raft_snapshot_tests(TestFramework &fw);

int main() {
    TestFramework fw("Raft Tests");

    run_raft_serialization_tests(fw);
    run_raft_vote_tests(fw);
    run_raft_append_entries_tests(fw);
    run_raft_snapshot_tests(fw);

    fw.printSummary();
    return fw.exitCode();
}
