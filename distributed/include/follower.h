#ifndef DISTRIBUTED_FOLLOWER_H
#define DISTRIBUTED_FOLLOWER_H

#include "replication_types.h"
#include <atomic>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace distributed {

class Follower {
  public:
    using ApplyCallback        = std::function<void(const LogEntry &)>;
    using RequestVoteHandler   = std::function<RequestVoteReply(const RequestVoteArgs &)>;
    using AppendEntriesHandler = std::function<AppendEntriesReply(const AppendEntriesArgs &)>;

    explicit Follower(const ReplicationConfig &config);
    ~Follower();

    void start();
    void stop();

    void handleReplication(const ReplicationMessage &msg);
    void setApplyCallback(ApplyCallback cb);

    // Register handlers for the two Raft RPCs.  Must be called before start().
    // If no handler is set, the dispatcher returns a safe default reply
    // (vote_granted=false, success=false) so the node participates in the
    // protocol without crashing.
    void setRequestVoteHandler(RequestVoteHandler h);
    void setAppendEntriesHandler(AppendEntriesHandler h);

    uint64_t getCurrentTerm() const {
        return current_term_;
    }
    uint64_t getCommitIndex() const {
        return commit_index_;
    }

  private:
    ReplicationConfig config_;

    std::vector<LogEntry> log_;
    std::atomic<uint64_t> current_term_{0};
    std::atomic<uint64_t> commit_index_{0};
    std::atomic<uint64_t> last_applied_{0};

    mutable std::mutex log_mutex_;
    ApplyCallback        apply_callback_;
    RequestVoteHandler   request_vote_handler_;
    AppendEntriesHandler append_entries_handler_;

    // Listener thread
    std::thread listener_thread_;
    std::atomic<bool> shutdown_{false};
    std::condition_variable apply_cv_;
    int listen_fd_ = -1;

    // Background threads
    std::thread apply_thread_;

    void listenerLoop();
    void handleConnection(int client_fd);
    void dispatchMessage(int client_fd, const std::string &line);
    void applyLoop();
};

} // namespace distributed

#endif
