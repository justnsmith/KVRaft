#ifndef KV_METRICS_H
#define KV_METRICS_H

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>

namespace metrics {

// ── Thread-safe Counter (monotonically increasing) ──────────────────────────

class Counter {
  public:
    void inc(uint64_t n = 1) { value_.fetch_add(n, std::memory_order_relaxed); }
    uint64_t get() const { return value_.load(std::memory_order_relaxed); }

  private:
    std::atomic<uint64_t> value_{0};
};

// ── Thread-safe Gauge (can go up or down) ───────────────────────────────────

class Gauge {
  public:
    void set(int64_t v) { value_.store(v, std::memory_order_relaxed); }
    void inc(int64_t n = 1) { value_.fetch_add(n, std::memory_order_relaxed); }
    void dec(int64_t n = 1) { value_.fetch_sub(n, std::memory_order_relaxed); }
    int64_t get() const { return value_.load(std::memory_order_relaxed); }

  private:
    std::atomic<int64_t> value_{0};
};

// ── Thread-safe Latency Histogram ───────────────────────────────────────────
//
// Fixed bucket boundaries in microseconds, designed for operation latencies.
// Each observe() is lock-free (atomic increments only).

class LatencyHistogram {
  public:
    static constexpr size_t NUM_BUCKETS = 17;

    // Bucket upper boundaries in microseconds.
    static constexpr uint64_t BOUNDARIES[NUM_BUCKETS] = {
        10,     25,      50,      100,     250,     500,
        1000,   2500,    5000,    10000,   25000,   50000,
        100000, 250000,  500000,  1000000, 5000000
    };

    void observe(uint64_t microseconds) {
        // Increment only the first bucket whose boundary >= value.
        // Serialization accumulates into cumulative Prometheus buckets.
        for (size_t i = 0; i < NUM_BUCKETS; ++i) {
            if (microseconds <= BOUNDARIES[i]) {
                buckets_[i].fetch_add(1, std::memory_order_relaxed);
                break;
            }
        }
        count_.fetch_add(1, std::memory_order_relaxed);
        sum_us_.fetch_add(microseconds, std::memory_order_relaxed);
    }

    uint64_t bucket(size_t i) const { return buckets_[i].load(std::memory_order_relaxed); }
    uint64_t count() const { return count_.load(std::memory_order_relaxed); }
    uint64_t sum_us() const { return sum_us_.load(std::memory_order_relaxed); }

  private:
    std::array<std::atomic<uint64_t>, NUM_BUCKETS> buckets_{};
    std::atomic<uint64_t> count_{0};
    std::atomic<uint64_t> sum_us_{0};
};

// ── Scoped Timer ────────────────────────────────────────────────────────────
//
// RAII helper: records elapsed time into a LatencyHistogram on destruction.
// Also increments an optional Counter (for total ops tracking).

class ScopedTimer {
  public:
    explicit ScopedTimer(LatencyHistogram &hist, Counter *ops_counter = nullptr)
        : hist_(hist), ops_counter_(ops_counter),
          start_(std::chrono::steady_clock::now()) {}

    ~ScopedTimer() {
        auto elapsed = std::chrono::steady_clock::now() - start_;
        auto us = std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count();
        hist_.observe(static_cast<uint64_t>(us));
        if (ops_counter_) ops_counter_->inc();
    }

    ScopedTimer(const ScopedTimer &) = delete;
    ScopedTimer &operator=(const ScopedTimer &) = delete;

  private:
    LatencyHistogram &hist_;
    Counter *ops_counter_;
    std::chrono::steady_clock::time_point start_;
};

// ── Global Metrics Registry (singleton) ─────────────────────────────────────
//
// All metrics are plain public members — no dynamic allocation, no maps.
// Each subsystem increments the relevant counters directly.

struct Registry {
    static Registry &instance() {
        static Registry reg;
        return reg;
    }

    // ── Server / command metrics ────────────────────────────────────────────
    Counter   cmd_put_total;
    Counter   cmd_get_total;
    Counter   cmd_delete_total;
    Counter   cmd_scan_total;

    Counter   cmd_put_errors;
    Counter   cmd_get_errors;
    Counter   cmd_delete_errors;
    Counter   cmd_scan_errors;

    LatencyHistogram cmd_put_latency;
    LatencyHistogram cmd_get_latency;
    LatencyHistogram cmd_delete_latency;
    LatencyHistogram cmd_scan_latency;

    Gauge     connections_active;
    Counter   connections_total;

    // ── Engine metrics ──────────────────────────────────────────────────────
    Counter   cache_hits;
    Counter   cache_misses;

    Counter   flushes_total;
    Counter   compactions_total;

    LatencyHistogram flush_latency;       // us per flush
    LatencyHistogram compaction_latency;  // us per compaction

    Gauge     memtable_bytes;

    // ── Raft metrics ────────────────────────────────────────────────────────
    Gauge     raft_term;
    Gauge     raft_role;     // 0 = follower, 1 = candidate, 2 = leader
    Counter   raft_elections_started;
    Counter   raft_elections_won;
    Counter   raft_leader_changes;
    Counter   raft_entries_committed;
    Counter   raft_snapshots_taken;
    Counter   raft_heartbeats_sent;

    LatencyHistogram raft_replication_latency;
    LatencyHistogram raft_heartbeat_latency;

    // ── Serialization ───────────────────────────────────────────────────────

    // Render all metrics in Prometheus text exposition format.
    std::string serialize() const;

  private:
    Registry() = default;
};

} // namespace metrics

#endif
