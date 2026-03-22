# Distributed Key-Value Store

A distributed key-value storage engine built from scratch in C++ and Go. Uses an LSM-tree for storage and the Raft consensus algorithm for leader election and log replication across a 3-node cluster.

[![CI](https://github.com/justnsmith/distributed-kv-storage/actions/workflows/ci.yml/badge.svg)](https://github.com/justnsmith/distributed-kv-storage/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

## Table of Contents

- [Features](#features)
- [Architecture](#architecture)
- [Quick Start](#quick-start)
- [Running a Cluster](#running-a-cluster)
- [Docker Deployment](#docker-deployment)
- [Configuration](#configuration)
- [Wire Protocol](#wire-protocol)
- [Design](#design)
- [Performance](#performance)
- [Testing](#testing)
- [Observability](#observability)
- [Project Structure](#project-structure)

---

## Features

### Storage Engine
- **LSM-Tree** with multi-level compaction (L0 → L3)
- **Write-Ahead Log (WAL)** with CRC32 checksums and background fsync
- **MemTable** with automatic flush to SSTable at 8 MB
- **Bloom filters** (1% FPR) to skip irrelevant SSTable reads
- **Sharded LRU cache** (16 shards, `std::shared_mutex`) for concurrent reads
- **MPSC write queue** with batch processing and future-based back-pressure
- **Range scans** — `SCAN startKey endKey` returns all live key-value pairs in an inclusive range, merging results across MemTable, immutable MemTable, and all SSTables by sequence number

### Distributed Consensus (Raft)
- **Leader election** with randomized timeouts (150–300 ms election, 50 ms heartbeat)
- **Log replication** with majority-quorum commit (writes blocked until majority acks)
- **Fast log conflict resolution** — followers report conflict term/index so the leader skips an entire bad term in one RPC round rather than one entry at a time
- **Persistent Raft state** — term and votedFor survive restarts; peer list auto-saved after each election so nodes can rejoin without manual config
- **Stale and linearizable reads** — configurable per-node; linearizable reads send a heartbeat round before serving to confirm the node is still leader
- **Client redirect** — writes or linearizable reads sent to a follower receive `-ERR NOT_LEADER host:port` so the client can retry directly against the leader

### Networking & Observability
- **Multi-threaded TCP server** with configurable thread pool
- **Raft RPC listener** with tracked per-connection threads (clean shutdown, no use-after-free)
- **Prometheus `/metrics` endpoint** — counters, gauges, and histograms for ops/sec, p99 latency, cache hit rate, Raft term/role, replication latency, compaction stats
- **Pre-built Grafana dashboard** with 19 panels across 4 rows (Overview, Latency, Storage Engine, Raft Consensus)
- **Go CLI** for human-friendly interaction

---

## Architecture

### Write Path

```
Client PUT/DELETE
    │
    ▼
TcpServer.executeCommand()
    │  (non-leader → -ERR NOT_LEADER host:port)
    ▼
RaftNode.replicate()
    ├── Append entry to leader log
    ├── Send AppendEntries to all peers in parallel (one thread per peer)
    │       └── Retry with backed-up nextIndex on conflict
    ├── Wait for majority acks
    ├── Advance commitIndex
    └── Notify apply thread
            └── apply_callback_ → StorageEngine.put() / del()
```

### Read Path (stale mode)

```
Client GET / SCAN
    │
    ▼
TcpServer.executeCommand()
    ├── (GET)  LRU cache (hot path)
    ├── Active MemTable
    ├── Immutable MemTable (if flush in progress)
    └── SSTables via VersionManager
            └── Bloom filter → sparse index → disk read (pread, lock-free)

SCAN merges results from all layers by sequence number and filters tombstones.
```

For **linearizable** reads and scans the node first sends a heartbeat round to all peers to confirm it is still the leader, then serves from the local engine.

### Raft State Machine

```
          election timeout
FOLLOWER ─────────────────► CANDIDATE ──► (wins majority) ──► LEADER
    ▲                            │                                │
    │    higher term seen        │    higher term seen            │
    └────────────────────────────┘────────────────────────────────┘
```

---

## Quick Start

### Prerequisites

| Tool | Version |
|------|---------|
| C++ compiler (g++ or clang++) | C++20 support required |
| CMake | 3.20+ |
| Go | 1.23+ |
| Docker + Docker Compose | 20.10+ (optional) |

### Build

```bash
git clone https://github.com/justnsmith/distributed-kv-storage.git
cd distributed-kv-storage

# Build everything (engine, distributed library, server, CLI)
./scripts/build.sh all Release

# Run tests
./scripts/test.sh
```

### Single-node (standalone) mode

```bash
./build/server/kv_server --port 9000 --data build/data
```

No `--node-id` or `--repl-port` means no Raft — the server applies writes directly.

---

## Running a Cluster

Start all three nodes in separate terminals:

```bash
./build/server/kv_server -f server/server1.yaml   # node 1, client :9000, replication :9100
./build/server/kv_server -f server/server2.yaml   # node 2, client :9001, replication :9101
./build/server/kv_server -f server/server3.yaml   # node 3, client :9002, replication :9102
```

Within ~300 ms one node will win the election and become leader. You can check which one:

```bash
echo "STATUS" | nc localhost 9000
echo "STATUS" | nc localhost 9001
echo "STATUS" | nc localhost 9002
```

Write to the leader, read from any node:

```bash
# Write (must go to the leader; followers return NOT_LEADER)
echo "PUT hello world" | nc localhost 9001

# Read from any node (stale reads served locally)
echo "GET hello" | nc localhost 9000
echo "GET hello" | nc localhost 9002
```

---

## Docker Deployment

The Docker setup runs a 3-node cluster with a dedicated bridge network so nodes resolve each other by hostname.

```bash
# Build images
./scripts/docker-build.sh

# Start cluster
./scripts/docker-up.sh

# Tail logs from all nodes
./scripts/docker-logs.sh

# Stop and remove containers
./scripts/docker-down.sh
```

Node ports on the host:

| Node | Client port | Replication port |
|------|------------|-----------------|
| kv-node-1 | 9000 | 9100 |
| kv-node-2 | 9001 | 9101 |
| kv-node-3 | 9002 | 9102 |

Test after the cluster forms a leader (~10 s):

```bash
# Find the leader
for p in 9000 9001 9002; do echo "=== :$p ==="; echo "STATUS" | nc -w1 localhost $p; done

# Write to leader (e.g. port 9001)
echo "PUT foo bar" | nc -w1 localhost 9001

# Read from a follower
echo "GET foo" | nc -w1 localhost 9000
```

---

## Configuration

Each node reads a YAML file. CLI flags override any file setting.

```yaml
node:
  id: 1                        # Unique node ID in the cluster

server:
  host: "127.0.0.1"            # Bind address (use 0.0.0.0 in Docker)
  port: 9000                   # Client-facing TCP port
  threads: 4                   # Worker thread pool size

replication:
  port: 9100                   # Raft RPC listener port
  read_consistency: "stale"    # "stale" or "linearizable"

peers:
  - node_id: 2
    host: "127.0.0.1"
    replication_port: 9101
    client_port: 9001
  - node_id: 3
    host: "127.0.0.1"
    replication_port: 9102
    client_port: 9002

storage:
  data_dir: "build/data1"      # Persisted data and WAL
  cache_size: 1000             # LRU cache capacity (number of entries)
```

### CLI flags (override config file)

```
-f, --config FILE    Config file path (default: server.yaml)
-p, --port PORT      Client-facing port
-h, --host HOST      Bind address
-t, --threads NUM    Thread pool size
-c, --cache SIZE     LRU cache size
-d, --data DIR       Data directory
    --node-id ID     Raft node ID
    --repl-port PORT Raft replication port
```

### Read consistency

| Mode | Behaviour | Use when |
|------|-----------|----------|
| `stale` | Serve from local engine immediately | Reads on any node, highest throughput |
| `linearizable` | Leader sends heartbeat round before serving | Reads that must see the latest committed value |

---

## Wire Protocol

The server speaks a simple newline-terminated text protocol over TCP.

### Commands

```
PING                        Health check
PUT <key> <value>           Store a key-value pair (leader only)
GET <key>                   Retrieve a value
DELETE <key>                Remove a key (leader only)
SCAN <startKey> <endKey>    Return all live keys in [startKey, endKey] (inclusive)
STATUS                      Node information
QUIT                        Close the connection
```

### Responses

```
+OK KV-Storage-Engine ready     Connection banner (sent on connect)
+OK PONG                        Response to PING
+OK STORED                      PUT succeeded and committed
+OK DELETED                     DELETE succeeded and committed
+VALUE <value>                  GET found the key
*<count>                        SCAN header — number of key-value pairs that follow
<key>\r\n<value>\r\n ...        SCAN results, one key then one value per line, repeated count times
-NOT_FOUND                      Key does not exist
-ERR NOT_LEADER host:port       This node is not the leader; retry at host:port
-ERR REPLICATION_FAILED         Write could not reach a majority of peers
-ERR UNKNOWN_COMMAND            Unrecognised command
```

### Example session

```
$ nc localhost 9001
+OK KV-Storage-Engine ready
PUT city london
+OK STORED
GET city
+VALUE london
PUT country france
+OK STORED
PUT continent europe
+OK STORED
SCAN city country
*2
city
london
country
france
SCAN x z
*0
STATUS
+VALUE Node ID: 2
Role: LEADER
Term: 1
Last Applied: 3
Active Connections: 1
DELETE city
+OK DELETED
GET city
-NOT_FOUND
QUIT
+OK BYE
```

### CLI scan command

```
$ kv scan city country
Scan [city .. country] — 2 result(s)
---------------------
city
  london
country
  france

$ kv scan x z
Scan [x .. z] — 0 result(s)

$ kv --format json scan city country
{
  "count": 2,
  "range": { "start": "city", "end": "country" },
  "results": [
    { "key": "city",    "value": "london" },
    { "key": "country", "value": "france"  }
  ],
  "success": true
}
```

### Non-leader redirect

```
$ nc localhost 9000      # this node is a follower
+OK KV-Storage-Engine ready
PUT city london
-ERR NOT_LEADER 127.0.0.1:9001
```

---

## Design

### Why LSM-tree?

Write-heavy workloads benefit from sequential disk writes. Random in-place updates on spinning disks or even SSDs cause significant write amplification. LSM-trees convert random writes into sequential SSTable files, then merge them in the background.

### Why Raft?

Raft was chosen over Paxos for its understandability and clear separation of leader election, log replication, and safety properties. The implementation follows the extended Raft paper closely:

- **§5.2** — Leader election: randomized timeouts, majority vote
- **§5.3** — Log replication: AppendEntries consistency check on prev_log_index/term
- **§5.4** — Safety: votes denied to candidates whose log is behind; only current-term entries committed by counting
- **Fast backup** — conflict_index/conflict_term fields let the leader skip an entire conflicting term on rejection

### Concurrency

| Subsystem | Model |
|-----------|-------|
| Write path | Single writer thread (MPSC queue); futures resolve after WAL flush, before memtable flush |
| Read path | Fully concurrent; sharded LRU (16 shards) with `shared_mutex` allows parallel reads |
| SSTable reads | `pread()` with a pre-opened fd — no lock needed, multiple threads read same file simultaneously |
| Raft state | Single `raft_mutex_` serialises all state transitions |
| Raft RPC | Per-peer fd; concurrent sends to different peers need no extra lock |
| Raft listener | Detached thread per accepted connection; avoids livelock from blocking accept loop |

---

## Performance

Benchmarks run on a MacBook Pro M3, 16 GB RAM, SSD. All numbers are approximate.

| Workload | Threads | Throughput |
|----------|---------|-----------|
| Writes | 16 | ~47k ops/sec |
| Reads (cache sharding) | 4 | ~2.1M ops/sec |
| Reads (cache sharding) | 16 | ~1.3M ops/sec |
| Mixed (reads + writes) | 16 | ~164k ops/sec |

Write throughput is bounded by the single writer thread. Read throughput scales with cores up to ~4 threads (cache contention limits further scaling).

---

## Testing

### Unit tests

```bash
# Run everything (engine + Raft + chaos)
./scripts/test.sh

# Engine tests only
./build/engine/kv_engine_tests

# Raft unit tests only
./build/distributed/kv_distributed_tests

# Chaos / fault tolerance tests only
./build/distributed/kv_chaos_tests
```

**Engine test suites (146 tests total):**

| Suite | What's covered |
|-------|----------------|
| `test_engine` | PUT/GET/DELETE, sequence numbers, WAL recovery, flush, compaction, bloom filter, persistence |
| `test_memtable` | Put, update, delete, clear, snapshot, size calculation |
| `test_sstable` | Flush, point lookup, key range, bloom filter, iterator, move semantics |
| `test_scan` | Range scan across MemTable, SSTable, and engine; tombstone filtering; multi-level merge |
| `test_wal` | Append, replay, corruption handling, empty log |
| `test_bloom_filter` | False positive rate, serialization, capacity scaling |
| `test_lru_cache` | Eviction order, invalidation, thread safety |
| `test_table_version` | Version copy-on-write, SSTable add/remove, VersionManager |
| `test_write_queue` | MPSC ordering, batch pop, shutdown, multi-producer concurrency |

**Raft test suites (36 tests total):**

| Suite | Tests | What's covered |
|-------|-------|----------------|
| `test_raft_serialization` | 8 | Roundtrip for all 4 RPC structs; pipe chars in values; empty key/value |
| `test_raft_vote` | 7 | Term checks, double-vote prevention, log freshness (§5.4), step-down |
| `test_raft_append_entries` | 8 | Heartbeat, stale term, missing prev entry, append, idempotency, conflict truncation, commit advance |
| `test_raft_snapshot` | 13 | Snapshot data serialization, persistence, InstallSnapshot handling, log compaction, boundary conditions |

Tests construct `RaftNode` objects and call `handleRequestVote` / `handleAppendEntries` directly — no threads or sockets, so tests are fast and deterministic.

### Chaos / fault tolerance tests (12 tests)

Spins up real multi-node Raft clusters in-process with TCP communication, then injects failures to verify the cluster recovers correctly.

```bash
./build/distributed/kv_chaos_tests
```

| Test | What it verifies |
|------|-----------------|
| `cluster_elects_leader` | 3-node cluster elects exactly one leader within timeout |
| `data_replicated_to_all_nodes` | Writes through leader are applied on every follower |
| `leader_failover_preserves_data` | After leader kill, data survives on remaining nodes |
| `writes_succeed_after_failover` | New leader accepts writes after old leader dies |
| `follower_failure_cluster_continues` | Losing 1 of 3 nodes doesn't block writes (2/3 quorum) |
| `majority_loss_blocks_writes` | Losing 2 of 3 nodes prevents commits (no quorum) |
| `follower_catches_up_after_rejoin` | Killed follower replays missed entries via AppendEntries on restart |
| `old_leader_steps_down_on_rejoin` | Stale leader becomes follower when it discovers higher term |
| `snapshot_based_recovery` | Follower recovers via InstallSnapshot after log compaction |
| `concurrent_writes_under_failure` | Rapid writes under degraded quorum all land consistently |
| `rapid_leader_kills` | Cluster stabilizes after two consecutive leader kills (5-node) |
| `recovery_from_majority_loss` | Cluster resumes writes after quorum is restored |

### Integration tests (Docker)

```bash
# Full Docker build + cluster test
./scripts/docker-build.sh && ./scripts/docker-up.sh
sleep 10
# Verify a leader was elected
for c in kv-leader kv-follower-1 kv-follower-2; do docker logs $c 2>&1 | grep "Won election"; done
```

### CI/CD (GitHub Actions)

Two jobs run on every push and pull request to `main`:

| Job | What runs |
|-----|-----------|
| **Build, Test & Lint** | CMake build → engine tests → Raft unit tests → chaos/fault tolerance tests → cppcheck static analysis |
| **Docker Build & Integration Test** | Docker image build → 3-node cluster → leader election check → PUT/GET smoke test |

---

## Observability

Every node exposes a Prometheus-compatible `/metrics` HTTP endpoint (default port 9090). A pre-built Grafana dashboard and Docker Compose stack are included for one-command monitoring setup.

### Quick Start

```bash
cd monitoring
docker compose up -d     # starts Prometheus + Grafana
# Grafana: http://localhost:3000  (admin / admin)
# Dashboard auto-provisions on first boot
```

### Exposed Metrics

| Category | Metric | Type | Description |
|----------|--------|------|-------------|
| **Commands** | `kv_commands_total{cmd}` | counter | Total commands by type (put/get/delete/scan) |
| | `kv_command_errors_total{cmd}` | counter | Failed commands by type |
| | `kv_command_duration_seconds` | histogram | PUT latency (p50/p95/p99) |
| | `kv_get_duration_seconds` | histogram | GET latency (p50/p95/p99) |
| **Connections** | `kv_connections_active` | gauge | Current open client connections |
| | `kv_connections_total` | counter | Total connections accepted |
| **Engine** | `kv_engine_cache_hit_ratio` | gauge | LRU cache hit ratio (0–1) |
| | `kv_engine_cache_hits_total` | counter | Cache hits |
| | `kv_engine_cache_misses_total` | counter | Cache misses |
| | `kv_engine_flushes_total` | counter | MemTable flushes to disk |
| | `kv_engine_flush_duration_seconds` | histogram | Flush latency |
| | `kv_engine_compactions_total` | counter | SSTable compactions |
| | `kv_engine_compaction_duration_seconds` | histogram | Compaction latency |
| **Raft** | `kv_raft_current_term` | gauge | Current Raft term |
| | `kv_raft_role{role}` | gauge | Node role (follower/candidate/leader) |
| | `kv_raft_elections_started_total` | counter | Elections triggered |
| | `kv_raft_elections_won_total` | counter | Elections won |
| | `kv_raft_leader_changes_total` | counter | Leader transitions |
| | `kv_raft_entries_committed_total` | counter | Log entries committed |
| | `kv_raft_replication_duration_seconds` | histogram | Entry replication latency |
| | `kv_raft_heartbeats_sent_total` | counter | Heartbeat rounds sent |
| | `kv_raft_heartbeat_duration_seconds` | histogram | Heartbeat round-trip latency |
| | `kv_raft_snapshots_total` | counter | Snapshots taken |

### Grafana Dashboard

The dashboard (`monitoring/grafana/dashboards/kv-storage.json`) includes 19 panels organized in 4 rows:

- **Overview** — Request rate by operation, error rate, active connections
- **Latency** — PUT and GET p50/p95/p99 latency over time
- **Storage Engine** — Cache hit ratio gauge, cache hits vs misses, flush & compaction rate, compaction p99 latency
- **Raft Consensus** — Current term, node role, entries committed, elections, snapshots, leader changes, replication latency, heartbeat latency

### Configuration

Set the metrics port per node in `server.yaml`:

```yaml
metrics_port: 9090   # default; use 9190, 9290 for nodes 2, 3
```

Or pass it as a CLI flag. Prometheus scrape config in `monitoring/prometheus.yml` targets all three node ports by default.

---

## Project Structure

```
distributed-kv-storage/
├── engine/                  # C++ LSM-tree storage engine
│   ├── include/             # Public headers
│   ├── src/                 # Engine, MemTable, SSTable, WAL, LRU cache, write queue
│   ├── tests/               # Unit tests (MemTable, SSTable, WAL, engine, LRU, bloom filter, range scans)
│   └── benchmarks/          # Multithreaded throughput benchmarks
│
├── distributed/             # Raft consensus library
│   ├── include/             # replication_types.h, raft_node.h, raft_rpc.h, ...
│   ├── replication/         # RaftNode, RaftRPC, log entry serialization
│   ├── persistence/         # RaftPersistence (term/vote), ClusterPersistence (peer list)
│   ├── failure/             # Heartbeat primitives
│   ├── membership/          # Node registry
│   ├── server/              # distributed::TcpServer (Raft-aware request router)
│   └── tests/               # Raft unit tests + chaos/fault tolerance tests
│
├── server/                  # kv_server binary
│   ├── include/             # ServerConfig, TcpServer, ConnectionHandler
│   └── src/                 # Main entry point, TCP accept loop, command dispatch
│
├── cli/                     # Go command-line client
│   ├── cmd/                 # CLI entry point
│   └── internal/            # Connection, command formatting
│
├── metrics/                 # Prometheus observability library
│   ├── include/             # metrics.h (Counter, Gauge, Histogram), metrics_server.h
│   └── src/                 # Prometheus text serialization, HTTP /metrics server
│
├── monitoring/              # Grafana + Prometheus stack
│   ├── docker-compose.yml   # One-command Prometheus + Grafana setup
│   ├── prometheus.yml       # Scrape config for 3-node cluster
│   └── grafana/             # Auto-provisioned datasource + dashboard JSON
│
├── docker/                  # Container setup
│   ├── Dockerfile           # Multi-stage build (builder + minimal runtime)
│   ├── docker-compose.yml   # 3-node cluster with bridge network
│   └── configs/             # Per-node server.yaml files
│
├── scripts/                 # Developer and CI scripts
│   ├── build.sh             # CMake wrapper
│   ├── test.sh              # Runs engine + Raft tests
│   ├── ci.sh                # Full CI pipeline (build, test, lint, optional Docker)
│   ├── docker-build.sh      # Build Docker images
│   ├── docker-up.sh         # Start cluster
│   ├── docker-down.sh       # Stop cluster
│   └── docker-logs.sh       # Tail all node logs
│
└── .github/workflows/
    └── ci.yml               # GitHub Actions (build/test/lint + Docker integration)
```

---

## License

MIT — see [LICENSE](LICENSE) for details.

## Acknowledgements

- Storage engine design inspired by [LevelDB](https://github.com/google/leveldb) and the [Bigtable paper](https://research.google/pubs/pub27898/)
- Consensus algorithm from the [Raft paper](https://raft.github.io/raft.pdf) (Ongaro & Ousterhout, 2014)
