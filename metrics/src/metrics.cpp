#include "metrics.h"
#include <sstream>
#include <iomanip>

namespace metrics {

// Prometheus text exposition format helpers.

static void writeCounter(std::ostringstream &out, const char *name,
                          const char *help, uint64_t value) {
    out << "# HELP " << name << " " << help << "\n"
        << "# TYPE " << name << " counter\n"
        << name << " " << value << "\n\n";
}

static void writeCounterLabeled(std::ostringstream &out, const char *name,
                                 const char *label_key, const char *label_val,
                                 uint64_t value) {
    out << name << "{" << label_key << "=\"" << label_val << "\"} " << value << "\n";
}

static void writeGauge(std::ostringstream &out, const char *name,
                        const char *help, int64_t value) {
    out << "# HELP " << name << " " << help << "\n"
        << "# TYPE " << name << " gauge\n"
        << name << " " << value << "\n\n";
}

static void writeGaugeLabeled(std::ostringstream &out, const char *name,
                               const char *label_key, const char *label_val,
                               int64_t value) {
    out << name << "{" << label_key << "=\"" << label_val << "\"} " << value << "\n";
}

static void writeHistogram(std::ostringstream &out, const char *name,
                            const char *help, const LatencyHistogram &h) {
    uint64_t count = h.count();
    if (count == 0) return; // omit empty histograms

    out << "# HELP " << name << " " << help << "\n"
        << "# TYPE " << name << " histogram\n";

    uint64_t cumulative = 0;
    for (size_t i = 0; i < LatencyHistogram::NUM_BUCKETS; ++i) {
        cumulative += h.bucket(i);
        // Convert boundary from microseconds to seconds for Prometheus.
        double le_sec = static_cast<double>(LatencyHistogram::BOUNDARIES[i]) / 1e6;
        out << name << "_bucket{le=\"" << std::fixed << std::setprecision(6)
            << le_sec << "\"} " << cumulative << "\n";
    }
    out << name << "_bucket{le=\"+Inf\"} " << count << "\n";
    out << name << "_count " << count << "\n";

    double sum_sec = static_cast<double>(h.sum_us()) / 1e6;
    out << name << "_sum " << std::fixed << std::setprecision(6)
        << sum_sec << "\n\n";
}

std::string Registry::serialize() const {
    std::ostringstream out;

    // ── Server / command metrics ────────────────────────────────────────────

    out << "# HELP kv_commands_total Total commands processed\n"
        << "# TYPE kv_commands_total counter\n";
    writeCounterLabeled(out, "kv_commands_total", "cmd", "put",    cmd_put_total.get());
    writeCounterLabeled(out, "kv_commands_total", "cmd", "get",    cmd_get_total.get());
    writeCounterLabeled(out, "kv_commands_total", "cmd", "delete", cmd_delete_total.get());
    writeCounterLabeled(out, "kv_commands_total", "cmd", "scan",   cmd_scan_total.get());
    out << "\n";

    out << "# HELP kv_command_errors_total Total command errors\n"
        << "# TYPE kv_command_errors_total counter\n";
    writeCounterLabeled(out, "kv_command_errors_total", "cmd", "put",    cmd_put_errors.get());
    writeCounterLabeled(out, "kv_command_errors_total", "cmd", "get",    cmd_get_errors.get());
    writeCounterLabeled(out, "kv_command_errors_total", "cmd", "delete", cmd_delete_errors.get());
    writeCounterLabeled(out, "kv_command_errors_total", "cmd", "scan",   cmd_scan_errors.get());
    out << "\n";

    writeHistogram(out, "kv_command_duration_seconds",
                   "Command latency in seconds", cmd_put_latency);
    writeHistogram(out, "kv_get_duration_seconds",
                   "GET latency in seconds", cmd_get_latency);
    writeHistogram(out, "kv_delete_duration_seconds",
                   "DELETE latency in seconds", cmd_delete_latency);
    writeHistogram(out, "kv_scan_duration_seconds",
                   "SCAN latency in seconds", cmd_scan_latency);

    writeGauge(out, "kv_connections_active",
               "Number of active client connections",
               connections_active.get());

    writeCounter(out, "kv_connections_total",
                 "Total client connections accepted",
                 connections_total.get());

    // ── Engine metrics ──────────────────────────────────────────────────────

    writeCounter(out, "kv_engine_cache_hits_total",
                 "Total LRU cache hits", cache_hits.get());

    writeCounter(out, "kv_engine_cache_misses_total",
                 "Total LRU cache misses", cache_misses.get());

    // Derived: hit ratio as a gauge for convenience.
    {
        uint64_t hits = cache_hits.get();
        uint64_t misses = cache_misses.get();
        uint64_t total = hits + misses;
        double ratio = total > 0 ? static_cast<double>(hits) / static_cast<double>(total) : 0.0;
        out << "# HELP kv_engine_cache_hit_ratio LRU cache hit ratio\n"
            << "# TYPE kv_engine_cache_hit_ratio gauge\n"
            << "kv_engine_cache_hit_ratio " << std::fixed << std::setprecision(4)
            << ratio << "\n\n";
    }

    writeCounter(out, "kv_engine_flushes_total",
                 "Total memtable flushes to disk", flushes_total.get());

    writeHistogram(out, "kv_engine_flush_duration_seconds",
                   "Memtable flush latency in seconds", flush_latency);

    writeCounter(out, "kv_engine_compactions_total",
                 "Total SSTable compactions", compactions_total.get());

    writeHistogram(out, "kv_engine_compaction_duration_seconds",
                   "Compaction latency in seconds", compaction_latency);

    writeGauge(out, "kv_engine_memtable_bytes",
               "Current memtable size in bytes",
               memtable_bytes.get());

    // ── Raft metrics ────────────────────────────────────────────────────────

    writeGauge(out, "kv_raft_current_term",
               "Current Raft term", raft_term.get());

    {
        int64_t role_val = raft_role.get();
        out << "# HELP kv_raft_role Current Raft role (0=follower 1=candidate 2=leader)\n"
            << "# TYPE kv_raft_role gauge\n";
        writeGaugeLabeled(out, "kv_raft_role", "role", "follower",  role_val == 0 ? 1 : 0);
        writeGaugeLabeled(out, "kv_raft_role", "role", "candidate", role_val == 1 ? 1 : 0);
        writeGaugeLabeled(out, "kv_raft_role", "role", "leader",    role_val == 2 ? 1 : 0);
        out << "\n";
    }

    writeCounter(out, "kv_raft_elections_started_total",
                 "Total Raft elections started", raft_elections_started.get());

    writeCounter(out, "kv_raft_elections_won_total",
                 "Total Raft elections won", raft_elections_won.get());

    writeCounter(out, "kv_raft_leader_changes_total",
                 "Total leader transitions", raft_leader_changes.get());

    writeCounter(out, "kv_raft_entries_committed_total",
                 "Total log entries committed", raft_entries_committed.get());

    writeHistogram(out, "kv_raft_replication_duration_seconds",
                   "Entry replication latency in seconds",
                   raft_replication_latency);

    writeCounter(out, "kv_raft_snapshots_total",
                 "Total snapshots taken", raft_snapshots_taken.get());

    writeCounter(out, "kv_raft_heartbeats_sent_total",
                 "Total heartbeat rounds sent", raft_heartbeats_sent.get());

    writeHistogram(out, "kv_raft_heartbeat_duration_seconds",
                   "Heartbeat round-trip latency in seconds",
                   raft_heartbeat_latency);

    return out.str();
}

} // namespace metrics
