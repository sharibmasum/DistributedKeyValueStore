# PRD: Raft-Replicated Key-Value Store

Version 1.0, Dec 14, 2026.

> **For agents:** Read this file before every task. It is the source of truth for scope, locked decisions, verification gates, and component contracts. Tasks, status, and implementation progress live in [`docs/ticket.md`](./ticket.md), not here. If this PRD and `docs/ticket.md` do not answer a design question, stop and ask the author before guessing. To change any data contract (§8), update this file in the same commit as the code.

---

## 1. Product

**One-liner:** *A fault-tolerant, linearizable key-value store built from scratch on the Raft consensus algorithm, proven under deterministic chaos testing and measured end-to-end.*

This project is a distributed key-value store supporting `Get`, `Put`, and `Delete` replicated across 3–5 nodes using the extended Raft consensus algorithm (Ongaro & Ousterhout, 2014). Nodes elect a leader, replicate a write-ahead log of client commands, commit entries once a quorum acknowledges them, compact logs via snapshots, and survive node crashes, restarts, message loss, reordering, and network partitions without losing committed data or violating linearizability.

**Why I am building it:** This is a flagship solo portfolio project targeting **Summer 2027 backend and distributed-systems engineering internships**. Rather than building a toy CRUD wrapper around an existing library, the goal is to demonstrate:
- First-principles systems implementation directly from the Raft paper (no `etcd/raft`, no `hashicorp/raft`, no MIT 6.5840 skeleton).
- Rigorous verification: explicit tests for all five Raft safety invariants, seed-replayable deterministic fault injection, Go race-detector cleanliness, and automated linearizability checking (Porcupine) over concurrent histories under failure.
- Honest, reproducible performance engineering: measured throughput, tail latency, failover time, restart recovery time, and log compaction savings under controlled workloads.

**Author & schedule constraints:** Third-year ECE student working solo, part-time, over roughly **3–4 weeks** (estimate: ~45–60 focused engineering hours). Strongest languages are C++ and Python; Go is locked as the implementation language (§3).

---

## 2. Scope Tiers (P0–P3)

**Priorities:** `P0` is the minimum viable consensus core. `P1` completes a durable, linearizable KV store. `P2` is the full resume-ready deliverable (snapshots, chaos harness, linearizability verification, benchmarks). `P3` is stretch work attempted strictly after P2 passes all gates.

### In Scope

- **P0 — Minimum (Consensus Core on Simulated Network)**
  - Raft leader election (randomized election timeouts, `RequestVote` RPC, term monotonicity, split-vote recovery).
  - Log replication (`AppendEntries` RPC, heartbeats, `nextIndex`/`matchIndex` tracking, conflict backtracking, quorum commit advancement).
  - Deterministic, controllable in-memory simulated network (`simnet`) supporting seed-based replay.
  - Automated tests for election, leader failover and re-election, log convergence, and Raft's core safety properties.
- **P1 — Core (Durability & Linearizable KV State Machine)**
  - On-disk persistence of Raft's required durable state (`currentTerm`, `votedFor`, `log[]`) with CRC32C integrity checks and atomic crash-safe writes so crashed nodes rejoin safely without losing committed writes.
  - Replicated KV state machine (`Get`, `Put`, `Delete`) applied strictly in committed log order.
  - Client session tracking (`ClientID`, `SeqNum`) for at-most-once write semantics across retries, leader changes, and duplicate RPCs.
  - Linearizable reads (committed through the Raft log or quorum-confirmed leadership).
  - Client library with automatic leader discovery and retry backoff.
- **P2 — Full (Snapshots, Chaos, Linearizability & Benchmarks)**
  - Log compaction and snapshotting (`InstallSnapshot` RPC, snapshot persistence with CRC32C, configurable compaction threshold, follower catch-up via snapshot).
  - Seed-driven fault-injection / chaos harness: crashes, restarts, message drops, delays, reordering, and symmetric/asymmetric network partitions.
  - Automated linearizability checker (Porcupine) over concurrent client operation histories recorded during faults, exporting interactive HTML timelines on failure.
  - Reproducible benchmark suite reporting throughput, p50/p99 latency, failover time, restart recovery time, and log size with vs. without snapshots.
  - Optional local multi-process CLI / TCP transport wrapper if time permits after P2 verification passes (see Open Questions §15).
- **P3 — Stretch (Strictly After P2 Ships)**
  - Single-server or joint-consensus dynamic cluster membership changes (Raft §6).
  - Multi-Raft sharding across key ranges with a lightweight shard coordinator.
  - Lightweight web dashboard (read-only HTTP/SSE UI) showing live cluster topology, current leader, term, commit index, and log/snapshot state.

### Constraints and Non-Goals

- **From-scratch consensus:** Implement directly from the extended Raft paper (*In Search of an Understandable Consensus Algorithm (Extended Version)*, Ongaro & Ousterhout, 2014). Do **not** import `etcd/raft`, `hashicorp/raft`, or any other consensus library. Do **not** copy the MIT 6.5840 lab skeleton or published solutions.
- **Simulation-first networking:** A deterministic, controllable simulated network comes first so every failure is reproducible from a single integer seed. Real TCP transport is optional and secondary.
- **Explicit non-goals:**
  - Production deployment, Kubernetes/Docker orchestration, TLS, authentication, or RBAC.
  - Dynamic cluster reconfiguration beyond the P3 stretch tier.
  - SQL query layer, transactions across multiple keys, or secondary indexes.
  - Byzantine fault tolerance (Raft assumes a crash-recovery, non-Byzantine fault model).

---

## 3. Locked Decisions

| Topic | Decision | Why |
|---|---|---|
| **Language** | **Go 1.23+** | Go's goroutines, channels, `context`, and built-in race detector (`go test -race`) dramatically accelerate building and debugging concurrent consensus code in a 3–4 week solo window. `porcupine` is a native Go library, Go's stdlib covers binary encoding, CRC32C, testing, and benchmarking with near-zero dependencies, and Go is the industry standard for distributed systems infrastructure (`etcd`, CockroachDB, Consul). C++ risks burning the schedule on memory/UB/threading boilerplate; Python's GIL and runtime overhead weaken both concurrency testing and systems-recruiter signal. |
| **RPC & Transport** | **Decoupled `Transport` interface; in-memory simulated RPCs first (`simnet`), optional length-prefixed TCP RPC later** | Separating Raft logic from wire transport keeps the core clean, testable, and fast. In-memory RPCs pass deep-copied structs (preventing shared-memory aliasing bugs) over `simnet`. A real TCP transport (`net.Conn` + length-prefixed binary framing) can plug into the same interface without touching Raft core. Avoids gRPC/Protobuf codegen complexity in P0–P2. |
| **Simulated Network (`simnet`)** | **Deterministic, seed-driven in-memory network with explicit fault rules and injectable clock/tick support** | Every test takes a `seed int64` driving a local `math/rand/v2` PRNG. `simnet` models per-link drop rates, bounded random delays/reordering, symmetric and asymmetric partitions, and node crash/restart (dropping in-flight RPCs to/from crashed nodes). Pairing `simnet` with an explicit step/tick-driven or injectable-clock Raft core ensures flaky timing bugs become 100% reproducible with `-seed=<N>`. |
| **On-Disk Persistence** | **Custom length-prefixed binary format with CRC32C checksums + atomic temp-file/`fsync`/`rename` behind a `Storage` interface** | Two implementations of `Storage`: (1) `MemStorage` for fast in-memory crash/restart simulation in chaos tests, and (2) `DiskStorage` for real POSIX durability (`write` → `fsync` temp file → atomic `rename` → parent dir `fsync` for metadata/snapshots, plus append-only WAL with CRC32C per record and torn-tail truncation on recovery). Avoids external DB dependencies (SQLite/BoltDB) while proving real crash-recovery engineering. |
| **Snapshots & Log Compaction** | **Atomic point-in-time KV + dedup-table snapshots triggered by log-entry/byte threshold; `InstallSnapshot` RPC per Raft §7** | When `appliedIndex - lastIncludedIndex >= SnapshotThreshold`, the KV state machine serializes its map and client deduplication table (`map[ClientID]LastResult`) into a CRC-protected binary snapshot. Raft discards compacted log entries while retaining a sentinel entry at `log[0]` carrying `(lastIncludedIndex, lastIncludedTerm)` so all index math stays uniform. Slow or restarted followers lagging behind `lastIncludedIndex` are caught up via `InstallSnapshot`. |
| **Linearizability Checker** | **Porcupine (`github.com/anishathalye/porcupine`)** | Porcupine implements the WGL linearizability checking algorithm in pure Go, supports custom KV models cleanly, runs fast on multi-client concurrent histories, and emits an interactive HTML visualization of any non-linearizable execution. Writing a bespoke NP-complete checker from scratch adds high bug risk without strengthening the consensus core; integrating Porcupine demonstrates sound engineering judgment and industry-standard verification. |

---

## 4. User Flows

### 4.1 Library / Embedded Cluster Flow (Primary, P0–P2)
1. A test or driver instantiates a 3- or 5-node cluster backed by `simnet` and `MemStorage` (or `DiskStorage` in a temp directory).
2. A client submits `Put(key, value)`, `Get(key)`, or `Delete(key)` with a monotonically increasing `(ClientID, SeqNum)`.
3. If the contacted node is not the leader, it returns `ErrNotLeader` (with a `LeaderHint` if known); the client automatically retries against the hinted or next peer until the request commits or the client context times out.
4. Once a quorum replicates the entry, the leader commits it, applies it to the KV state machine, records `(SeqNum, Reply)` in the dedup table, and returns the result.

### 4.2 Deterministic Chaos & Failure Replay Flow (P2)
1. Run `go test -race ./test/chaos/... -count=1 -v -seed=42` (or omit `-seed` to generate and print a fresh random seed).
2. The harness spawns concurrent KV clients while a fault controller injects crashes, restarts, partitions, packet drops, and message delays according to the seeded PRNG.
3. Every client call records `{ClientID, Op, CallTime, ReturnTime, Result}` into a history log; safety invariants are checked continuously and at test end.
4. Porcupine verifies linearizability of the recorded history. On any failure, the harness prints the exact seed and writes `artifacts/lin_fail_<seed>.html` so the failure can be inspected visually and replayed deterministically.

### 4.3 Benchmark & Measurement Flow (P2)
1. Run `make bench` (or `go run ./cmd/kvbench ...`) against a 3-node and 5-node cluster (both in-memory and disk-backed).
2. The runner executes fixed-duration workloads at configured client concurrencies, injects controlled leader kills and node restarts, and runs a compaction comparison (snapshots disabled vs. enabled).
3. Results are written to `bench/results/<timestamp>.csv` with hardware/Go-version/git-SHA metadata and summarized in [`docs/benchmarks.md`](./benchmarks.md).

---

## 5. Functional Requirements

Areas: `RAFT` = consensus core, `NET` = simulated network & transport, `STORE` = persistence, `KV` = state machine & client, `SNAP` = snapshots & compaction, `CHAOS` = fault injection, `LIN` = linearizability, `BENCH` = benchmarks, `STRETCH` = P3 features.

| ID | Requirement | Pri | Area |
|---|---|---|---|
| FR-01 | Nodes start as followers and transition to candidates when election timeout elapses without valid leader contact, incrementing `currentTerm`, voting for themselves, and broadcasting `RequestVote`. | P0 | RAFT |
| FR-02 | Election timeouts are randomized within a configured `[min, max]` range; split votes resolve cleanly in subsequent terms. | P0 | RAFT |
| FR-03 | `RequestVote` enforces Raft's log up-to-date restriction (§5.4.1): a candidate's vote is granted only if `args.Term >= currentTerm`, the node has not voted for another candidate in that term, and the candidate's log is at least as up-to-date as the receiver's. | P0 | RAFT |
| FR-04 | Upon receiving votes from a majority (`> N/2`), a candidate becomes leader, initializes `nextIndex[]` and `matchIndex[]`, and immediately sends heartbeat `AppendEntries` RPCs to establish authority. | P0 | RAFT |
| FR-05 | Any node receiving an RPC request or reply with `term > currentTerm` immediately updates `currentTerm`, clears `votedFor`, and reverts to follower. | P0 | RAFT |
| FR-06 | Leader appends client commands to its local log and replicates them via `AppendEntries`; followers enforce the consistency check (`prevLogIndex`, `prevLogTerm`) and truncate conflicting suffixes before appending new entries. | P0 | RAFT |
| FR-07 | Conflict backtracking: `AppendEntriesReply` includes `ConflictTerm` and `ConflictIndex` (Raft §5.3 optimization) so leaders back up `nextIndex` by term rather than one index per RTT. | P0 | RAFT |
| FR-08 | Leader advances `commitIndex` to `N` only when a majority has `matchIndex[i] >= N` **and** `log[N].Term == currentTerm` (Raft §5.4.2 figure-8 safety rule). | P0 | RAFT |
| FR-09 | `simnet` delivers RPCs over a configurable topology supporting seeded message drops, bounded delays/reordering, symmetric/asymmetric partitions, and node isolation/crash semantics. | P0 | NET |
| FR-10 | `simnet` deep-copies RPC payloads on send/receive so callers and receivers cannot mutate shared slices or maps across node boundaries. | P0 | NET |
| FR-11 | `Storage` interface persists `currentTerm`, `votedFor`, and `log[]` atomically **before** responding to RPCs or sending votes/append replies that depend on that state. | P1 | STORE |
| FR-12 | `DiskStorage` frames persisted records with CRC32C checksums, flushes with `fsync` + atomic `rename`, detects and safely truncates torn WAL tails on restart, and rejects corrupt headers. | P1 | STORE |
| FR-13 | Crashed nodes recover full Raft state (`currentTerm`, `votedFor`, `log[]`, and snapshot if present) from `Storage` on restart and rejoin the cluster without violating safety. | P1 | STORE |
| FR-14 | KV state machine applies committed log entries strictly in ascending `logIndex` order (`lastApplied + 1 .. commitIndex`) supporting `Put(k, v)`, `Get(k)`, and `Delete(k)`. | P1 | KV |
| FR-15 | Every client write carries `(ClientID, SeqNum)`; the KV state machine tracks the highest applied `SeqNum` and cached reply per `ClientID` so retried requests are applied at most once. | P1 | KV |
| FR-16 | Client library handles `ErrNotLeader`, `LeaderHint` redirects, RPC timeouts, and exponential/jittered retry backoff transparently. | P1 | KV |
| FR-17 | Reads (`Get`) are linearizable: either committed through the Raft log (default P1) or served via quorum-confirmed `ReadIndex` (optional optimization). Stale reads from deposed leaders are prevented. | P1 | KV |
| FR-18 | When log entries or bytes since the last snapshot exceed a configurable threshold, the KV layer triggers `Snapshot(index, data)` to atomically persist the KV state + dedup table and compact the Raft log up to `index`. | P2 | SNAP |
| FR-19 | When `nextIndex[peer] <= lastIncludedIndex`, the leader sends `InstallSnapshot` RPCs so lagging or freshly restarted followers install the snapshot, advance `lastApplied`/`commitIndex`, and resume log replication. | P2 | SNAP |
| FR-20 | Snapshot state survives crashes and restarts: on boot, a node loads its latest valid snapshot into the KV state machine before replaying any remaining post-snapshot log entries. | P2 | SNAP |
| FR-21 | Automated test suite explicitly checks all five Raft safety properties (Election Safety, Leader Append-Only, Log Matching, Leader Completeness, State-Machine Safety) across unit and multi-node fault scenarios. | P0–P2 | RAFT |
| FR-22 | Seed-driven chaos harness runs configurable concurrent client workloads while randomly injecting node crashes, restarts, partitions, drops, and delays; any failure prints its exact seed for 1-command reproduction. | P2 | CHAOS |
| FR-23 | Linearizability test suite records concurrent `Get`/`Put`/`Delete` operation histories under crashes and partitions and validates them with Porcupine, saving an HTML visualization on failure. | P2 | LIN |
| FR-24 | Benchmark CLI/harness measures and exports CSV results for throughput, p50/p99 latency, leader failover time, restart recovery time, and log size with/without snapshots. | P2 | BENCH |
| FR-25 | Stretch: dynamic cluster membership changes (single-server or joint consensus), multi-Raft key-range sharding, or a live read-only web dashboard showing leader, term, and log state. | P3 | STRETCH |

---

## 6. Non-Functional Requirements

> **Honesty rule:** Do **not** invent target performance numbers. Every estimate below is explicitly labeled as an estimate; measured values remain `[TBD]` until recorded by the benchmark harness.

| ID | Requirement |
|---|---|
| NFR-01 | **Raft Safety (Zero Tolerance):** All five Raft safety properties hold across 100% of unit, integration, and chaos runs. Zero committed writes may be lost after any crash/restart sequence where a majority remains available. |
| NFR-02 | **Linearizability:** 100% of recorded client histories under P2 chaos workloads (crashes, restarts, partitions, packet loss) pass Porcupine linearizability verification. |
| NFR-03 | **Concurrency Hygiene:** The entire test suite (`go test -race ./...`) passes with zero data races and zero leaked goroutines after cluster shutdown. |
| NFR-04 | **Determinism & Reproducibility:** Chaos tests accept an explicit `-seed=<int64>` flag and reproduce the same fault schedule when re-run with the same seed. |
| NFR-05 | **CI Speed:** Core P0–P1 unit and integration tests complete quickly in GitHub Actions CI (estimate: `< 2 min` with `-race` enabled). Long-running soak/chaos tests are gated behind a `-short` / `CHAOS_ITERS` knob. |
| NFR-06 | **Measured Performance Reporting:** Benchmark suite records actual measured values (never fabricated) with hardware, OS, Go version, cluster size, storage mode (`mem` vs `disk`), and git SHA metadata. |
| NFR-07 | **Zero Consensus Dependencies:** `go.mod` contains no external consensus libraries; only Go stdlib and verification/tooling libraries (e.g., `github.com/anishathalye/porcupine`). |

---

## 7. Architecture

### 7.1 System Overview

```mermaid
flowchart TB
  subgraph Clients
    C1["KV Client 1..K<br/>(ClientID, SeqNum, Retry)"]
  end

  subgraph Cluster["Cluster (3–5 Nodes)"]
    subgraph Node["Node i"]
      KV["KV State Machine<br/>(map[string]string + Dedup Table)"]
      RAFT["Raft Consensus Core<br/>(Election, Log, Commit, Snapshot)"]
      STORE[("Storage Interface<br/>MemStorage / DiskStorage (WAL + Snap)")]
      KV <-->|"Propose / ApplyCh / Snapshot"| RAFT
      RAFT <-->|"Persist / Recover"| STORE
    end
    NET["Transport Interface<br/>SimNet (Deterministic Faults) / Optional TCP"]
    Node <-->|"RequestVote / AppendEntries / InstallSnapshot"| NET
  end

  subgraph Verification["Verification & Benchmarks (P2)"]
    CHAOS["Seeded Chaos Controller<br/>(Crash, Restart, Partition, Drop, Delay)"]
    LIN["History Recorder + Porcupine<br/>(Linearizability Checker)"]
    BENCH["Benchmark Harness<br/>(Throughput, p50/p99, Failover, Recovery)"]
  end

  C1 -->|"Get / Put / Delete"| KV
  CHAOS -.->|"Fault Injection"| NET
  CHAOS -.->|"Crash / Restart"| Node
  C1 -.->|"Call / Return Events"| LIN
  BENCH --> C1
```

### 7.2 Component Responsibilities

| Component | Package | Responsibility |
|---|---|---|
| **Raft Core** | `pkg/raft` | Implements follower/candidate/leader state machine, election & heartbeat timers (injectable clock), log management with snapshot base offset, quorum commit rules, and `ApplyMsg` emission. Knows nothing about KV semantics or OS sockets. |
| **Simulated Network & Transport** | `pkg/simnet` | Implements `raft.Transport`. Routes deep-copied RPCs between nodes with seeded drop, delay, reorder, and partition matrices. Supports node crash (stop + drop in-flight) and restart (re-attach fresh node instance with existing `Storage`). |
| **Storage Engine** | `pkg/storage` | Defines `Storage` interface (`SaveState`, `LoadState`, `AppendEntries`, `TruncateLog`, `SaveSnapshot`, `LoadSnapshot`). Provides `MemStorage` (clone-on-crash for fast tests) and `DiskStorage` (CRC32C-checked WAL + atomic `fsync`+`rename` metadata & snapshot files). |
| **KV State Machine** | `pkg/kv` | Wraps `raft.Node`. Consumes `ApplyCh`, enforces `(ClientID, SeqNum)` deduplication, executes `Get`/`Put`/`Delete`, notifies waiting client handlers, and triggers log compaction when Raft log size exceeds threshold. |
| **Client Library** | `pkg/client` | Assigns monotonic `SeqNum`, tracks `leaderHint`, retries on `ErrNotLeader` / timeout / dropped RPC with bounded backoff, and hooks into the linearizability history recorder. |
| **Chaos & Linearizability** | `test/chaos`, `test/linearizability` | Seeded fault-injection driver, Raft invariant checker (5 safety properties), and Porcupine KV model + history checker with HTML failure output. |
| **Benchmarks & CLI** | `bench`, `cmd/kvbench` | Reproducible workload generator measuring throughput, p50/p99 latency, failover time, restart recovery time, and log sizes with/without snapshots. |

---

## 8. Data Contracts

### 8.1 Raft RPC Contracts (`pkg/raft/rpc.go`)

All RPC structs are plain Go value types (no pointers to mutable state) so `simnet` can deep-copy them cleanly and an optional binary TCP codec can serialize them directly.

```go
type LogEntry struct {
    Index   uint64
    Term    uint64
    Command []byte // opaque encoded KV command
}

type RequestVoteArgs struct {
    Term         uint64
    CandidateID  uint64
    LastLogIndex uint64
    LastLogTerm  uint64
}

type RequestVoteReply struct {
    Term        uint64
    VoteGranted bool
}

type AppendEntriesArgs struct {
    Term         uint64
    LeaderID     uint64
    PrevLogIndex uint64
    PrevLogTerm  uint64
    Entries      []LogEntry
    LeaderCommit uint64
}

type AppendEntriesReply struct {
    Term          uint64
    Success       bool
    ConflictIndex uint64 // Raft §5.3 fast backup hint
    ConflictTerm  uint64
}

type InstallSnapshotArgs struct {
    Term              uint64
    LeaderID          uint64
    LastIncludedIndex uint64
    LastIncludedTerm  uint64
    Offset            uint64
    Data              []byte
    Done              bool
}

type InstallSnapshotReply struct {
    Term uint64
}
```

### 8.2 KV Client & Command Contract (`pkg/kv/types.go`)

```go
type OpType uint8

const (
    OpGet OpType = iota + 1
    OpPut
    OpDelete
)

type Command struct {
    Op       OpType
    Key      string
    Value    string
    ClientID uint64
    SeqNum   uint64
}

type ClientRequest struct {
    Op       OpType
    Key      string
    Value    string
    ClientID uint64
    SeqNum   uint64
}

type ClientReply struct {
    Err        ErrorCode // OK, ErrNotLeader, ErrTimeout, ErrWrongTerm
    LeaderHint uint64    // 0 if unknown
    Value      string    // populated on OpGet
    Found      bool      // populated on OpGet
}
```

### 8.3 On-Disk Persistence Contract (`pkg/storage`)

Directory layout per node `<dataDir>/node-<id>/`:
- `meta.bin` — Atomically written (`meta.bin.tmp` → `fsync` → `rename` → dir `fsync`).
  - Header: `Magic [4]byte ("RKVM")`, `Version uint16 (1)`, `CurrentTerm uint64`, `VotedFor uint64` (`0` = none), `CRC32C uint32` (little-endian).
- `wal.bin` — Append-only length-prefixed log records.
  - File header: `Magic [4]byte ("RKVL")`, `Version uint16 (1)`.
  - Each record: `RecordLen uint32`, `RecordType uint8` (`1 = Append`, `2 = TruncateFrom`), `Payload []byte`, `CRC32C uint32`.
  - Recovery rule: scan sequentially from byte 6; if a partial record or CRC mismatch occurs at the **tail** (torn write during crash), truncate cleanly to the last valid record offset and log a recovery event. If corruption occurs mid-file or in the file header, fail closed with an explicit error.
- `snapshot.bin` — Atomically written (`snapshot.bin.tmp` → `fsync` → `rename` → dir `fsync`).
  - Header: `Magic [4]byte ("RKVS")`, `Version uint16 (1)`, `LastIncludedIndex uint64`, `LastIncludedTerm uint64`, `DataLen uint64`, `Data []byte` (encoded KV map + dedup table), `CRC32C uint32`.

### 8.4 Linearizability History Event Contract (`test/linearizability`)

Each client operation records a `porcupine.Operation`:
- `ClientId int`
- `Input`: `kvInput{Op OpType, Key string, Value string}`
- `Call int64` (monotonic nanosecond timestamp before RPC dispatch)
- `Output`: `kvOutput{Value string, Found bool, Unknown bool}` (failed/timed-out writes whose outcome is uncertain are handled as open/concurrent invocations in Porcupine's event model)
- `Return int64` (monotonic nanosecond timestamp after RPC return)

### 8.5 Benchmark Output Contract (`bench/results/*.csv`)

Every benchmark run writes a metadata header (comment lines `# key=value`: `date`, `git_sha`, `go_version`, `os_arch`, `cpu`, `nodes`, `storage_mode`, `clients`, `value_bytes`) followed by CSV rows:
```csv
benchmark,nodes,clients,storage,ops_total,duration_sec,throughput_ops_s,p50_ms,p99_ms,failover_ms,recovery_ms,log_bytes_no_snap,log_bytes_with_snap
```

---

## 9. Verification Requirements & Measurements

### 9.1 Raft's Five Safety Properties (Mandatory Automated Checks)

| Property | Raft Paper Definition | How We Verify It |
|---|---|---|
| **Election Safety** | At most one leader can be elected in a given term. | Cluster test monitor asserts that across all nodes and histories, no two distinct nodes ever enter `Leader` state in the same `term`. |
| **Leader Append-Only** | A leader never overwrites or deletes entries in its log; it only appends new entries. | Test hook records each leader's log prefix per term and asserts monotonic append-only extension while that node remains leader. |
| **Log Matching** | If two logs contain an entry with the same index and term, then the logs are identical in all entries up through that index. | Global state-inspector checks pairwise across all live/recovered nodes after every partition heal and chaos step. |
| **Leader Completeness** | If a log entry is committed in a given term, that entry will be present in the logs of the leaders for all higher-numbered terms. | Whenever a new leader is elected in term `T' > T`, assert its log contains every entry previously observed as committed in any term `<= T`. |
| **State-Machine Safety** | If a server has applied a log entry at a given index to its state machine, no other server will ever apply a different log entry for the same index. | Apply-stream monitor tracks `applied[index] -> commandHash` across all nodes and fails immediately on any mismatch. |

### 9.2 Fault-Injection, Durability & Linearizability Checks

- **Seeded chaos tests:** Randomized fault schedules driven by `-seed=<N>` exercising crashes, restarts, asymmetric/symmetric partitions, packet drops (e.g., 10–30%), and message delays/reordering.
- **Linearizability:** Porcupine validates concurrent multi-client `Get`/`Put`/`Delete` histories recorded under active chaos (crashes + restarts + partitions).
- **Zero lost committed writes:** Every `Put`/`Delete` acknowledged as committed to a client must remain visible to subsequent `Get`s after leader crashes, follower crashes, restarts, and partition heals (as long as a majority survives or recovers).
- **Torn-write & corruption tests:** `DiskStorage` unit tests simulate truncated WAL tails, partial temp files left behind by mid-write crashes, and corrupted CRC bytes.

### 9.3 Measurements to Report

> All measured numbers are left as placeholders until the P2 benchmark suite runs on actual hardware. Do not fabricate or extrapolate results.

| Metric | Workload / Conditions | Estimated Range (Pre-Build Estimate) | Measured Result (`bench/results/latest.csv`) |
|---|---|---|---|
| **Throughput** | 3-node & 5-node, 16 clients, `mem` vs `disk-fsync` (256 B values) | Estimate: higher in `mem`, `fsync`-bound on `disk` | `mem` (3n): **141,149.7 ops/s**; `disk-fsync` (3n / 5n): **154.3 / 167.1 ops/s** |
| **p50 / p99 Latency** | Steady-state `Put`/`Get` at 16 clients | Estimate: sub-ms in `mem`; low-ms to tens of ms with `fsync` | `mem`: **0.098 / 0.342 ms**; `disk-fsync` (3n): **99.94 / 121.72 ms** (1c: **13.92 / 20.64 ms**) |
| **Leader Failover Time** | Kill active leader during active load (3-node `disk-fsync`, 200–400 ms timeout) | Estimate: ~1–2× election timeout range | **872.90 ms** median (5 trials) |
| **Restart Recovery Time** | Crash node, replay WAL + snapshot (200 writes) until caught up to `commitIndex` | Estimate: scales with uncompacted WAL size vs. snapshot size | **42.95 ms** median (3 trials) |
| **Log Size (No Snapshots vs. Snapshots)** | 500 writes × 256 B over 16 keys (`threshold=0` vs `100`) | Estimate: linear growth without snapshots vs. bounded size with snapshots | **157,722 B (154.0 KiB)** vs. **636 B (0.62 KiB)** (**99.6% reduction**) |

---

## 10. Risks and Fallback Ladder

| Risk Area | Plan A (Primary) | Plan B (Fallback) | Plan C (Emergency Cut) |
|---|---|---|---|
| **Timing flakiness in chaos tests** | Injectable clock + tick-driven Raft state machine so chaos tests are 100% deterministic from `-seed` | Real timers with wide timeout margins + seeded `simnet` fault schedule | Reduce concurrency and tighten test timeout bounds while documenting known flake boundary |
| **Porcupine state-space explosion on long histories** | Partition keys across clients + bound concurrent operations per check window (e.g., 5–15 s bursts) | Use `porcupine.CheckOperationsTimeout` with tuned concurrency (4–8 clients, 2–4 keys) | Check per-key independent histories (valid since single-key KV ops are compositional) |
| **Snapshot / log-index off-by-one bugs** | Strict sentinel `log[0]` holding `(lastIncludedIndex, lastIncludedTerm)` + dedicated index-translation helpers + fuzz tests | Single-chunk `InstallSnapshot` (`Offset=0, Done=true`) for small KV snapshots before chunking | Raise snapshot threshold for benchmarks while fixing chunking |
| **Disk `fsync` bottleneck or macOS `F_FULLFSYNC` quirks** | `DiskStorage` with batched WAL appends per Raft `AppendEntries` + explicit `fsync` mode flag (`fsync` vs `no-fsync` ablation) | Group-commit batching in `DiskStorage` | Report `mem` and `disk` separately with transparent `fsync` cost breakdown |
| **3–4 week solo schedule slip** | Ship P0 + P1 + P2 (snapshots, chaos, Porcupine, benchmarks) | Cut optional TCP transport and P3 stretch completely; keep P0–P2 rock-solid on `simnet` + `DiskStorage` | Ship P0 + P1 + chaos + Porcupine without log compaction (keep snapshots documented as next milestone) |

**Top technical pitfalls to guard against early:**
1. **Figure-8 commit bug (Raft §5.4.2):** Never commit entries from a previous term purely by counting replicas; only commit entries from `currentTerm`.
2. **Stale leader reads:** Never serve `Get` directly from a leader's local map without either committing through the log or confirming leadership quorum.
3. **Locking across RPCs or channel sends:** Holding the Raft mutex while calling `Transport` or sending on `ApplyCh` causes deadlocks under `-race` and partitions. Release locks around all I/O and channel sends.
4. **Lost persistence ordering:** Always persist `currentTerm`, `votedFor`, and `log` *before* sending RPC replies or votes.

---

## 11. Tooling

| Tool | Purpose |
|---|---|
| **Go 1.23+** | Compiler, standard library, `go test -race`, `go test -bench`, `pprof` |
| **Porcupine** (`github.com/anishathalye/porcupine`) | Automated linearizability checker + HTML history visualizer (P2) |
| **`go vet` & `golangci-lint`** | Static analysis, lock-copy detection, error-handling checks |
| **`Makefile`** | Standardized commands: `make test`, `make race`, `make chaos SEED=...`, `make bench`, `make lint` |
| **GitHub Actions CI** | Runs `go vet`, `go test -race ./...`, and seeded smoke chaos tests on every push and PR |

---

## 12. Milestones & Gates (3–4 Week Solo Plan)

*Solo project — no ownership table.* Durations are part-time estimates (~12–15 hrs/week).

| Phase | Target Window (Est.) | Scope | Measurable Exit Gate |
|---|---|---|---|
| **M0 — Repo & SimNet Foundation** | Days 1–3 | Go module, CI, `simnet` with seeded drops/delays/partitions, `Storage` interface + `MemStorage`, Raft RPC types. | `go test -race ./...` passes in CI; `simnet` unit tests prove deterministic replay from `-seed` for drops, delays, and partitions. |
| **M1 — P0 Consensus Core** | Days 4–9 | Leader election, heartbeats, log replication, conflict backtracking, figure-8 commit rule, 5 safety invariant monitors. | Multi-node tests pass with `-race`: initial election, leader kill & re-election, partition & heal log convergence, and all 5 safety checks green across 20+ seeded runs. |
| **M2 — P1 Durability & KV Store** | Days 10–15 | `DiskStorage` (WAL + atomic meta + CRC32C + torn-tail recovery), KV state machine (`Get`/`Put`/`Delete`), `(ClientID, SeqNum)` dedup, client retry/leader discovery, linearizable reads. | Crash/restart integration tests pass on `DiskStorage` with zero lost committed writes; duplicate/retried writes apply exactly once; `go test -race ./...` green. |
| **M3 — P2 Snapshots, Chaos, Linearizability & Benchmarks** | Days 16–24 | Snapshotting + `InstallSnapshot`, seeded chaos harness, Porcupine linearizability tests, benchmark CLI + CSV + `docs/benchmarks.md` + `docs/design.md`. | 100+ seeded chaos runs pass all 5 Raft safety invariants and Porcupine linearizability with `-race`; all 5 benchmark metrics measured and logged in `docs/benchmarks.md`; resume bullets updated with real numbers. |
| **M4 — P3 Stretch (Optional)** | Days 25–28 (only if M3 closes early) | Pick **one** stretch item: membership changes, multi-Raft sharding, or live web dashboard. | Chosen stretch feature passes its own dedicated tests without regressing any M0–M3 gate. |

---

## 13. Repo Layout

```text
DistributedKeyValueStore/
├── AGENTS.md                   # Repo guide and invariants for AI coding agents
├── README.md                   # Project overview, architecture, reproduction, results summary
├── Makefile                    # test, race, chaos, bench, lint targets
├── go.mod                      # Go module definition
├── .gitignore
├── .github/workflows/ci.yml    # GitHub Actions: go vet + go test -race
├── cmd/
│   ├── kvnode/                 # Optional local cluster/node runner CLI
│   └── kvbench/                # Benchmark runner CLI (P2)
├── pkg/
│   ├── raft/                   # Raft consensus core, RPC types, clock, invariants
│   ├── simnet/                 # Deterministic seeded simulated network & fault controller
│   ├── storage/                # Storage interface, MemStorage, DiskStorage (WAL + snapshots)
│   ├── kv/                     # KV state machine, command codec, client dedup, snapshotting
│   └── client/                 # Client library with leader discovery and retry backoff
├── test/
│   ├── integration/            # Multi-node P0/P1 election, replication, crash/restart tests
│   ├── chaos/                  # Seeded randomized fault-injection tests (P2)
│   └── linearizability/        # Porcupine history recorder & linearizability test suite (P2)
├── bench/
│   └── results/                # Versioned benchmark CSV outputs + metadata
└── docs/
    ├── prd.md                  # This PRD (source of truth for scope & contracts)
    ├── ticket.md               # Engineering roadmap & ticket board
    ├── design.md               # Living architecture & implementation notes
    └── benchmarks.md           # Reproducible methodology & measured benchmark tables
```

---

## 14. Documentation Rules

- **`docs/prd.md`** is the source of truth for scope, locked decisions, and contracts (§8). Any contract change updates `docs/prd.md` in the same commit as the code.
- **`docs/ticket.md`** tracks all tickets, statuses (`[ ]`, `[~]`, `[x]`, `[-]`), and phase gates. Update ticket checkboxes when completing work.
- **`docs/design.md`** is a living document updated whenever a phase closes (e.g., recording exact index-mapping invariants, WAL format details, or subtle bugs caught by chaos testing).
- **`docs/benchmarks.md`** and **`README.md`** only report **actually measured** numbers backed by a committed CSV in `bench/results/` with full hardware/git provenance. Never paste placeholder or estimated numbers as measured results.
- Never commit temporary data directories, binary build artifacts, or generated HTML failure dumps (`artifacts/`).

---

## 15. Open Questions

List of decisions intentionally left open until the relevant milestone begins (do not guess silently):

1. **Local Go toolchain installation:** `go` is not currently on `PATH` on the dev machine; confirm desired Go version (`1.23.x` or `1.24.x` via Homebrew) before starting M0 (`RAFT-01`).
2. **Linearizable read strategy in P1 vs. P2:** Start with log-committed `Get` in P1 (simplest, guaranteed linearizable), then decide in P2 whether to add Raft §8 `ReadIndex` (quorum heartbeat round-trip without log write) and benchmark the read latency difference.
3. **Real TCP transport timing:** Keep real TCP transport as an optional late-P2 / P3 addition, or promote it to P2 if a multi-process local cluster demo is desired for recruiter walkthroughs?
4. **P3 stretch selection:** If M3 finishes ahead of schedule, which single P3 stretch gives the highest resume ROI — live web dashboard (visual demo), cluster membership changes (deep consensus), or multi-Raft sharding (distributed systems breadth)?

---

## 16. Resume Section (Recruiter-Ready Templates)

> **Rule:** Keep every bracketed value `[TBD]` as a placeholder until measured by the P2 benchmark and test suites. Replace placeholders only with verified numbers from `bench/results/` and CI logs.

**Project Header:**
**Raft-Replicated Key-Value Store** | *Go, Distributed Consensus, Fault Injection, Linearizability Verification* | `github.com/sharibmasum/DistributedKeyValueStore`

**Verified Resume Bullets (backed by `bench/results/latest.csv` & 100-seed Porcupine CI run):**
- Built a linearizable, fault-tolerant key-value store (`Get`/`Put`/`Delete`) from scratch in Go implementing the extended Raft consensus algorithm (leader election, §5.3 conflict backtracking, §5.4.2 Figure-8 commit safety, §8 start-of-term no-op entries, and 64 KiB chunked `InstallSnapshot` compaction).
- Engineered a crash-safe persistence layer with CRC32C-checksummed write-ahead logging, atomic `fsync`+`rename` metadata/snapshot commits, and torn-tail recovery, alongside `(ClientID, SeqNum)` deduplication for at-most-once write semantics across retries and leader failovers.
- Built a deterministic, seed-replayable simulated network and fault-injection harness (crashes, restarts, packet drops, delays, asymmetric partitions) verifying all 5 Raft safety invariants and Porcupine linearizability across **100 seeded chaos runs (227,633 concurrent operations)** with zero data races (`go test -race`) and zero lost committed writes.
- Benchmarked 3- and 5-node clusters on Apple Silicon, measuring **141.1k ops/s** (`0.10 ms` p50 / `0.34 ms` p99) in-memory and **154–167 ops/s** under per-entry POSIX `fsync` at 16 clients, **873 ms** median leader failover, **43 ms** restart recovery, and **99.6% WAL size reduction** (`157.7 KB` → `636 B`) with snapshotting enabled.
