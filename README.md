# Raft-Replicated Key-Value Store

A linearizable, fault-tolerant distributed key-value store (`Get`, `Put`, `Delete`) built from scratch in Go directly from the [extended Raft consensus paper](https://raft.github.io/raft.pdf) (Ongaro & Ousterhout, 2014) — with zero external consensus libraries, a crash-safe CRC32C write-ahead log, deterministic seed-replayable fault injection, automated Porcupine linearizability verification, dynamic §6 membership changes, multi-Raft sharding, TCP transport, and a live HTTP/SSE control-plane dashboard.

**Why build it from scratch?** Wrapping `etcd/raft` or `hashicorp/raft` hides the hardest parts of distributed consensus. I built every layer myself — the Raft state machine, deterministic simulated network (`simnet`), atomic `fsync`+`rename` persistence engine, at-most-once client deduplication, chunked `InstallSnapshot` compaction, and a 100-seed chaos + Porcupine linearizability harness — to prove correctness under real failure modes (crashes, restarts, asymmetric partitions, packet drops, and torn WAL tails) and measure where consensus actually spends time.

**Documentation:** [Design & Bugs Caught (`docs/design.md`)](docs/design.md) · [Benchmarks & Analysis (`docs/benchmarks.md`)](docs/benchmarks.md) · [PRD (`docs/prd.md`)](docs/prd.md) · [Roadmap & Tickets (`docs/ticket.md`)](docs/ticket.md) · [Measured CSV (`bench/results/latest.csv`)](bench/results/latest.csv)

---

## Highlights (Verified on Apple Silicon, Go 1.27.5, `-race`)

- **From-Scratch Extended Raft Core (`pkg/raft/`):** Leader election with randomized timeouts and §5.4.1 log up-to-date voting, log replication with §5.3 fast conflict backtracking (`ConflictTerm`/`ConflictIndex`), §5.4.2 Figure-8 commit safety, §8 start-of-term no-op entries, 64 KiB chunked §7 `InstallSnapshot`, and §6 single-server dynamic membership changes (`AddServer` / `RemoveServer`).
- **227,633 Concurrent Operations Verified 100% Linearizable (`test/linearizability/`):** Across **100 seeded chaos runs** (`-seed=1 -lin-iters=100`) injecting leader/follower crashes, restarts, symmetric/asymmetric partitions, 10–25% packet drops, bounded delays, and active snapshotting, [Porcupine](https://github.com/anishathalye/porcupine) verified all **227,633 operations** as linearizable with **0 data races** (`go test -race`) and **0 Raft safety violations**.
- **All 5 Raft Safety Properties Checked Continuously (`pkg/raft/invariants.go`):** Election Safety, Leader Append-Only, Log Matching, Leader Completeness, and State-Machine Safety are verified continuously across integration and chaos suites (with negative unit tests proving each detector catches violations).
- **Crash-Safe Persistence (`pkg/storage/`):** Custom little-endian binary WAL (`wal.bin`, `RKVL` magic) with per-record CRC32C checksums, torn-tail recovery on power loss, fail-closed mid-file corruption detection, and atomic temp-file → `fsync` → `rename` → dir `fsync` commits for `meta.bin` (`RKVM`) and `snapshot.bin` (`RKVS`).
- **Measured Performance & Compaction (`cmd/kvbench/`):** Sustains **141,149.7 ops/s** (`0.098 ms` p50 / `0.342 ms` p99) in-memory and **154.3–167.1 ops/s** under strict per-entry POSIX `fsync` at 16 clients; shrinks `wal.bin` by **99.6%** (`154.0 KiB → 0.62 KiB`) with snapshots enabled; scales **2.50×** across 4 independent Multi-Raft shards (`9.6k → 17.9k → 24.0k ops/s` under `-race`).
- **Multi-Process TCP Cluster & Live Control Plane (`pkg/transport/`, `pkg/dashboard/`):** Length-prefixed binary TCP transport powering a real multi-process CLI (`cmd/kvnode`), plus a zero-dependency HTTP/SSE web dashboard (`cmd/kvdash`) with live SVG cluster topology, crash/restart/isolate controls, burst writes, and an automated cluster event log.

---

## Architecture

```mermaid
flowchart TB
  subgraph Clients
    C["Sharded / Single-Group KV Clients<br/>(ClientID, SeqNum, LeaderHint, Backoff)"]
  end

  subgraph Node["Cluster Node (3–5 Nodes per Raft Group)"]
    KV["KV State Machine (pkg/kv)<br/>Map + (ClientID, SeqNum) Dedup + Snapshots"]
    RAFT["Raft Consensus Core (pkg/raft)<br/>Election · Log · Figure-8 · §6 Config · §7 Snapshot"]
    STORE[("Storage (pkg/storage)<br/>MemStorage / DiskStorage (CRC32C WAL + Atomic Meta/Snap)")]
    KV <-->|"Propose / ApplyCh / Snapshot"| RAFT
    RAFT <-->|"Persist Before RPC Reply"| STORE
  end

  NET["Transport (pkg/simnet · pkg/transport TCP)<br/>Seeded Faults / Length-Prefixed Binary Frames"]
  VER["Verification & Observability<br/>5 Safety Invariants · Seeded Chaos · Porcupine · SSE Dashboard"]

  C -->|"Get / Put / Delete"| KV
  RAFT <-->|"RequestVote · AppendEntries · InstallSnapshot"| NET
  VER -.->|"Fault Injection & Telemetry"| Node
```

### On-Disk Binary Layout (`pkg/storage`)

Every crash-critical mutation is persisted **before** replying to dependent RPCs. `meta.bin` and `snapshot.bin` use temp-file → `fsync` → atomic `rename` → parent-directory `fsync`; `wal.bin` truncates torn tail records on boot while failing closed on mid-file or header corruption:

```text
<dataDir>/node-<id>/
├── meta.bin      [4B "RKVM"][2B ver=1][8B CurrentTerm][8B VotedFor][4B CRC32C]
├── snapshot.bin  [4B "RKVS"][2B ver=1][8B LastIdx][8B LastTerm][8B Len][Data (KV + Dedup)][4B CRC32C]
└── wal.bin       [4B "RKVL"][2B ver=1] + repeated records:
                    [4B RecLen][1B Type (Append|Truncate)][Payload][4B CRC32C]
```

---

## Benchmark Results (Apple Silicon `darwin/arm64`, 8 CPUs, Go 1.27.5)

Captured via `make bench` (`cmd/kvbench`), archived in [`bench/results/latest.csv`](bench/results/latest.csv) (commit `871094a`), and plotted via [`bench/plot_results.py`](bench/plot_results.py). Full analysis in [`docs/benchmarks.md`](docs/benchmarks.md).

![Throughput and Tail Latency](bench/results/throughput_latency.png)

![Log Compaction, Resilience and Multi-Raft Scaling](bench/results/resilience_compaction.png)

### Steady-State Throughput & Tail Latency (256 B Values, 80% `Put` / 20% `Get`)

| Benchmark | Cluster | Clients | Storage | Ops (2 s) | Throughput | p50 Latency | p99 Latency |
|---|---|---:|---|---:|---:|---:|---:|
| `throughput_3n_mem_16c` | 3-node | 16 | `mem` | 282,462 | **141,149.7 ops/s** | **0.098 ms** | **0.342 ms** |
| `throughput_3n_disk_1c` | 3-node | 1 | `disk-fsync` | 147 | **73.2 ops/s** | **13.922 ms** | **20.636 ms** |
| `throughput_3n_disk_16c` | 3-node | 16 | `disk-fsync` | 322 | **154.3 ops/s** | **99.939 ms** | **121.721 ms** |
| `throughput_5n_disk_16c` | 5-node | 16 | `disk-fsync` | 336 | **167.1 ops/s** | **93.879 ms** | **141.150 ms** |

### Resilience, Compaction & Multi-Raft Scaling

| Metric | Workload / Conditions | Measured Result |
|---|---|---|
| **Leader Failover Time** | 3-node `disk-fsync` (200–400 ms election timeout), median of 5 leader kills | **872.90 ms** |
| **Restart Recovery Time** | 3-node `disk-fsync`, reopen WAL + snapshot & catch up 200 writes (median of 3) | **42.95 ms** |
| **WAL Compaction** | 3-node `disk-fsync`, 500 writes × 256 B over 16 keys (`threshold=0` vs `100`) | **154.03 KiB → 0.62 KiB (-99.6%)** |
| **Multi-Raft Sharding** | 1 / 2 / 4 independent 3-node Raft groups (8 workers, `go test -race`) | **9,600 → 17,909 (1.87×) → 23,955 ops/s (2.50×)** |
| **Linearizability Soak** | 100 seeded chaos runs (`-seed=1 -lin-iters=100`, `go test -race`) | **227,633 ops — 100% linearizable, 0 races** |

> [!NOTE]
> **Why is `disk-fsync` 154–167 ops/s while `mem` hits 141k ops/s?** `DiskStorage` calls POSIX `fsync` on every individual log append (`SyncWrites: true`) without group-commit batching. On macOS APFS, each `fsync` barrier costs ~13 ms (`~73 ops/s` for 1 client, rising to `~154–167 ops/s` at 16 clients as followers overlap replication). The 141k ops/s in-memory result isolates the Raft consensus and locking hot path, showing that storage flush batching (group commit) — not consensus CPU or lock contention — is the next bottleneck to optimize.

---

## Engineering Takeaways & Real Bugs Caught by Testing

Every non-trivial bug below was caught automatically by the seeded test suites and documented in [`docs/design.md`](docs/design.md#6-notable-bugs-caught-by-chaos--linearizability-testing-m3):

1. **Raft §5.4.2 prior-term commit stall (`seed=1`, `RAFT-07`):** When a leader committed a Term 2 entry and immediately stepped down to a Term 5 leader before followers received the updated `LeaderCommit`, the new leader obeyed §5.4.2 and refused to commit the Term 2 entry directly. Implementing Raft §8 start-of-term `NoOp` entries resolved commit visibility immediately without weakening Figure-8 safety.
2. **Compacted-prefix false positive in `SafetyChecker` (`seed=42`, `RAFT-15`):** Active snapshotting (`SnapshotThreshold=12`) compacted index 1 on a live leader, tripping the Leader Append-Only monitor until `checkAppendOnly` respected `LastIncludedIndex`.
3. **Non-atomic live snapshot window in Leader Completeness (`seed=46`, `RAFT-16`):** Snapshotting nodes sequentially at microsecond offsets allowed a follower to observe an entry committed in term `T` milliseconds after the leader's snapshot in the same term `T`; aligning the check strictly to Raft Figure 3 (`T' > T`) eliminated the race artifact.
4. **`fsync` tail spikes under parallel `-race` CI (`RAFT-09`):** Tight 60 ms simulation timeouts caused spurious elections during parallel APFS `fsync` bursts; disk-backed clusters use Raft §5.6 timeouts (`200–400 ms` / `250–500 ms` election, `45–50 ms` heartbeat).

---

## Quick Start

Requires **Go 1.23+** (tested on Go 1.27.5).

### 1. Live Interactive Control-Plane Dashboard
Launch a 5-node cluster with a real-time SVG topology, crash/restart/isolate buttons, 25-write burst generator, linearizable KV console, and live event log:
```bash
make dash
# Open http://127.0.0.1:8080
```

### 2. Full Test Suite, Race Detector & 100-Seed Porcupine Verification
```bash
# Static analysis + all 10 test packages with Go's race detector
make lint
make race

# Deterministic chaos + Porcupine linearizability replay from a specific seed
make chaos SEED=42

# Full 100-seed linearizability soak test (~50s, verifies 220k+ concurrent ops)
go test -race -count=1 -v -timeout=5m ./test/linearizability -seed=1 -lin-iters=100
```

### 3. Real 3-Process TCP Cluster (`kvnode`)
```bash
# Start 3 independent OS processes backed by DiskStorage (run in 3 terminals):
PEERS=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
go run ./cmd/kvnode --id 1 --data ./data/node-1 --peers $PEERS
go run ./cmd/kvnode --id 2 --data ./data/node-2 --peers $PEERS
go run ./cmd/kvnode --id 3 --data ./data/node-3 --peers $PEERS

# Issue linearizable Put / Get / Delete from a 4th terminal (kill any node to watch failover):
go run ./cmd/kvnode --client --peers $PEERS put lang go
go run ./cmd/kvnode --client --peers $PEERS get lang
go run ./cmd/kvnode --client --peers $PEERS delete lang
```

### 4. Reproducible Benchmarks & Plots
```bash
make bench                     # runs cmd/kvbench -> bench/results/latest.csv
python3 bench/plot_results.py  # regenerates PNG charts in bench/results/
```

---

## Repository Layout

```text
.
├── .github/workflows/ci.yml    # Automated CI: go vet + go test -race on every push/PR
├── Makefile                    # test, race, lint, chaos, bench, dash targets
├── cmd/
│   ├── kvnode/                 # Multi-process TCP Raft KV server & CLI client
│   ├── kvdash/                 # Live 5-node interactive web dashboard launcher
│   └── kvbench/                # Reproducible throughput/latency/failover/compaction bench
├── pkg/
│   ├── raft/                   # Consensus core: election, log, §5.3/§5.4.2, §6 config, §7 snapshot, 5 invariants
│   ├── simnet/                 # Deterministic seeded simulated network (drops, delays, partitions, crashes)
│   ├── storage/                # Storage interface, MemStorage, DiskStorage (CRC32C WAL + atomic meta/snap)
│   ├── kv/                     # Linearizable KV state machine, binary codec, (ClientID, SeqNum) dedup, snapshots
│   ├── client/                 # Retry/LeaderHint client + Multi-Raft key-range/FNV-1a ShardedClient
│   ├── transport/              # Length-prefixed binary TCP transport (raft.Transport + client.ServerEndpoint)
│   └── dashboard/              # Zero-dependency HTTP/SSE live cluster control plane
├── test/
│   ├── integration/            # Election, replication, Figure-8, DiskStorage reboot, InstallSnapshot, §6 membership
│   ├── chaos/                  # Seed-replayable fault-injection harness (-seed, -chaos-iters)
│   └── linearizability/        # Porcupine partitioned KV model, OpHook recorder & HTML failure visualizer
├── bench/
│   ├── plot_results.py         # Matplotlib plotter for throughput/latency & compaction/scaling figures
│   └── results/                # latest.csv, throughput_latency.png, resilience_compaction.png
└── docs/                       # prd.md, ticket.md, design.md, benchmarks.md
```
