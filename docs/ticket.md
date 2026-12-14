# Engineering Roadmap & Tickets: Raft-Replicated Key-Value Store (Go)

This is the end-to-end engineering breakdown for building the Raft-replicated key-value store specified in [`docs/prd.md`](./prd.md). Each ticket is scoped to a concrete, testable milestone targeting a 3–5 node cluster built from scratch from the extended Raft paper (Ongaro & Ousterhout, 2014).

---

## Tracking Conventions

- **Status:** `[ ]` Todo · `[~]` In Progress · `[x]` Done · `[-]` Deferred
- **Priorities:** `P0` (M0 & M1 Minimum) · `P1` (M2 Core) · `P2` (M3 Full) · `P3` (M4 Stretch — strictly after M3 ships)
- **Areas:** `RAFT` · `NET` · `STORE` · `KV` · `SNAP` · `CHAOS` · `LIN` · `BENCH` · `STRETCH` · `DOC`
- **Engineering Gates (enforced on every ticket):**
  1. **Race detector clean (`NFR-03`):** Every change must pass `go test -race ./...` with zero data races and zero leaked goroutines.
  2. **Safety invariants (`NFR-01`):** No consensus change merges if any of Raft's five safety properties fails.
  3. **Deterministic replay (`NFR-04`):** Any randomized or fault-injection test must accept `-seed=<N>` and print its seed on failure.
  4. **Honest measurements & living docs (`NFR-06`):** Never fabricate metrics; update [`docs/design.md`](./design.md) and [`docs/benchmarks.md`](./benchmarks.md) in the same commit when a phase closes.

---

## Master Board

| ID | Status | Title | Phase | Pri | Area | PRD Refs | Depends On |
| :--- | :---: | :--- | :---: | :---: | :---: | :--- | :--- |
| **RAFT-01** | `[x]` | Go Module, Makefile, CI Workflow & Core RPC/Clock Contracts | M0 | P0 | RAFT | §8.1, NFR-03, NFR-07 | — |
| **RAFT-02** | `[x]` | Deterministic Seeded Simulated Network (`simnet`) & Deep-Copy RPCs | M0 | P0 | NET | FR-09, FR-10, NFR-04 | RAFT-01 |
| **RAFT-03** | `[x]` | `Storage` Interface & Crash-Simulatable `MemStorage` | M0 | P0 | STORE | FR-11, §7.2 | RAFT-01 |
| **RAFT-04** | `[x]` | Raft Node Skeleton, Follower/Candidate States & `RequestVote` | M1 | P0 | RAFT | FR-01, FR-02, FR-03, FR-05 | RAFT-02, RAFT-03 |
| **RAFT-05** | `[x]` | Leader Election, Heartbeats & Re-Election Tests | M1 | P0 | RAFT | FR-01, FR-02, FR-04 | RAFT-04 |
| **RAFT-06** | `[x]` | Log Replication (`AppendEntries`), Conflict Backtracking & Figure-8 Commit Rule | M1 | P0 | RAFT | FR-06, FR-07, FR-08 | RAFT-05 |
| **RAFT-07** | `[x]` | Raft Five Safety Properties Monitor & P0 Convergence Test Suite | M1 | P0 | RAFT | FR-21, NFR-01 | RAFT-06 |
| **RAFT-08** | `[x]` | Crash-Safe `DiskStorage` (CRC32C WAL, Atomic `meta.bin`, Torn-Tail Recovery) | M2 | P1 | STORE | FR-11, FR-12, FR-13, §8.3 | RAFT-03 |
| **RAFT-09** | `[x]` | Raft Persistence Integration & Crash/Restart Recovery Tests | M2 | P1 | STORE | FR-11, FR-13, NFR-01 | RAFT-07, RAFT-08 |
| **RAFT-10** | `[x]` | KV State Machine (`Get`/`Put`/`Delete`) & Apply Loop | M2 | P1 | KV | FR-14, FR-17, §8.2 | RAFT-09 |
| **RAFT-11** | `[x]` | Client Deduplication (`ClientID`, `SeqNum`) & At-Most-Once Semantics | M2 | P1 | KV | FR-15, §8.2 | RAFT-10 |
| **RAFT-12** | `[x]` | Client Library (Leader Discovery, `LeaderHint`, Retries & Backoff) | M2 | P1 | KV | FR-16, FR-17 | RAFT-11 |
| **RAFT-13** | `[x]` | Log Compaction & Snapshot Persistence (`snapshot.bin` + Sentinel `log[0]`) | M3 | P2 | SNAP | FR-18, FR-20, §8.3 | RAFT-12 |
| **RAFT-14** | `[x]` | `InstallSnapshot` RPC & Lagging Follower Catch-Up | M3 | P2 | SNAP | FR-19, FR-20, §8.1 | RAFT-13 |
| **RAFT-15** | `[x]` | Seed-Driven Fault-Injection & Chaos Test Harness | M3 | P2 | CHAOS | FR-22, NFR-01, NFR-04 | RAFT-14 |
| **RAFT-16** | `[x]` | Porcupine Linearizability Checker & Failure HTML Visualizer | M3 | P2 | LIN | FR-23, NFR-02, §8.4 | RAFT-15 |
| **RAFT-17** | `[x]` | Benchmark Runner (`kvbench`), CSV Export & Compaction Comparison | M3 | P2 | BENCH | FR-24, NFR-06, §8.5, §9.3 | RAFT-14 |
| **RAFT-18** | `[x]` | Design Write-Up, Benchmark Report & Resume Metrics Update | M3 | P2 | DOC | NFR-06, §14, §16 | RAFT-16, RAFT-17 |
| **RAFT-19** | `[x]` | Optional Length-Prefixed TCP Transport & Local Multi-Process CLI (`kvnode`) | M4 | P3 | NET | §2, §15 | RAFT-18 |
| **RAFT-20** | `[x]` | Stretch: Dynamic Cluster Membership Changes (Raft §6) | M4 | P3 | STRETCH | FR-25 | RAFT-18 |
| **RAFT-21** | `[x]` | Stretch: Multi-Raft Key-Range Sharding | M4 | P3 | STRETCH | FR-25 | RAFT-18 |
| **RAFT-22** | `[ ]` | Stretch: Live Read-Only Cluster Web Dashboard | M4 | P3 | STRETCH | FR-25 | RAFT-18 |

---

## Phase M0 — Repo & SimNet Foundation (`M0`, P0)

### RAFT-01: Go Module, Makefile, CI Workflow & Core RPC/Clock Contracts
- **Priority:** P0 | **Area:** `RAFT` | **PRD Refs:** §8.1, `NFR-03`, `NFR-07` | **Depends On:** None
- **Files:** `go.mod`, `Makefile`, `.github/workflows/ci.yml`, `pkg/raft/rpc.go`, `pkg/raft/clock.go`, `pkg/raft/transport.go`
- **Tasks:**
  - [x] Verify Go 1.23+ toolchain locally and run `go mod tidy`.
  - [x] Define Raft RPC structs (`LogEntry`, `RequestVoteArgs/Reply`, `AppendEntriesArgs/Reply`, `InstallSnapshotArgs/Reply`) matching §8.1 of `docs/prd.md`.
  - [x] Define `Transport` interface and injectable `Clock` interface (`Now()`, `After()` / tick support) so tests can control time deterministically.
  - [x] Confirm `.github/workflows/ci.yml` runs `go vet ./...` and `go test -race ./...` cleanly.
- **Acceptance Criteria:**
  - `make lint && make race` passes locally and in GitHub Actions CI with zero external consensus dependencies.

### RAFT-02: Deterministic Seeded Simulated Network (`simnet`) & Deep-Copy RPCs
- **Priority:** P0 | **Area:** `NET` | **PRD Refs:** `FR-09`, `FR-10`, `NFR-04` | **Depends On:** `RAFT-01`
- **Files:** `pkg/simnet/network.go`, `pkg/simnet/faults.go`, `pkg/simnet/deepcopy.go`, `pkg/simnet/network_test.go`
- **Tasks:**
  - [x] Implement `SimNet` backed by a seeded `math/rand/v2` PRNG (`New(seed int64)`).
  - [x] Implement per-link fault controls: drop probability, min/max latency + reordering, symmetric partition (`Partition(groupA, groupB)`), asymmetric link drop (`BlockLink(from, to)`), and `Heal()`.
  - [x] Implement node crash/disconnect semantics (`CrashNode(id)`, `RestartNode(id, handler)`) that drop in-flight RPCs to/from crashed nodes.
  - [x] Deep-copy all RPC args and replies across node boundaries so slices (`Entries`, `Command`, `Data`) are never aliased.
  - [x] Write unit tests verifying identical fault sequences across two runs with the same seed and mutation isolation of copied payloads.
- **Acceptance Criteria:**
  - `go test -race ./pkg/simnet/...` passes; same seed reproduces identical drop/delay/partition outcomes.

### RAFT-03: `Storage` Interface & Crash-Simulatable `MemStorage`
- **Priority:** P0 | **Area:** `STORE` | **PRD Refs:** `FR-11`, §7.2 | **Depends On:** `RAFT-01`
- **Files:** `pkg/storage/storage.go`, `pkg/storage/mem.go`, `pkg/storage/mem_test.go`
- **Tasks:**
  - [x] Define `Storage` interface: `SaveMeta(term, votedFor)`, `LoadMeta()`, `AppendLog(entries)`, `TruncateLogFrom(index)`, `LoadLog()`, `SaveSnapshot(snap)`, `LoadSnapshot()`, `Close()`.
  - [x] Implement thread-safe `MemStorage` that deep-copies slices on save/load and survives simulated node crash/restart (retaining persisted state while discarding volatile Raft state).
  - [x] Add unit tests covering save/load round-trips, truncation, and snapshot replacement.
- **Acceptance Criteria:**
  - `go test -race ./pkg/storage/...` passes with 100% coverage of `MemStorage` edge cases.

> **M0 Gate:** CI passes `go vet` and `go test -race ./...`; `simnet` proves deterministic replay from `-seed` for drops, delays, and partitions; `MemStorage` passes unit tests.

---

## Phase M1 — P0 Consensus Core (`M1`, P0)

### RAFT-04: Raft Node Skeleton, Follower/Candidate States & `RequestVote`
- **Priority:** P0 | **Area:** `RAFT` | **PRD Refs:** `FR-01`, `FR-02`, `FR-03`, `FR-05` | **Depends On:** `RAFT-02`, `RAFT-03`
- **Files:** `pkg/raft/node.go`, `pkg/raft/election.go`, `pkg/raft/log.go`, `pkg/raft/election_test.go`
- **Tasks:**
  - [x] Implement `Node` struct with role transitions (`Follower`, `Candidate`, `Leader`), term monotonicity (`stepDownIfHigherTerm`), and randomized election timeouts seeded per node.
  - [x] Implement `RequestVote` handler enforcing Raft §5.4.1 log up-to-date check (`lastLogTerm` comparison, then `lastLogIndex`).
  - [x] Ensure locks are never held across `Transport` RPC calls or channel sends.
  - [x] Write unit tests for term step-down, single-vote-per-term rule, and log up-to-date rejection cases.
- **Acceptance Criteria:**
  - All `RequestVote` unit tests pass under `go test -race ./pkg/raft/...`.

### RAFT-05: Leader Election, Heartbeats & Re-Election Tests
- **Priority:** P0 | **Area:** `RAFT` | **PRD Refs:** `FR-01`, `FR-02`, `FR-04` | **Depends On:** `RAFT-04`
- **Files:** `pkg/raft/election.go`, `pkg/raft/replication.go`, `test/integration/election_test.go`
- **Tasks:**
  - [x] Implement majority vote tallying, transition to `Leader`, initialization of `nextIndex[]` and `matchIndex[]`, and immediate heartbeat broadcast.
  - [x] Implement periodic heartbeat loop so healthy leaders suppress follower elections.
  - [x] Write 3-node and 5-node integration tests: initial election, leader crash and re-election, minority partition (no leader elected in minority), and split-vote recovery.
- **Acceptance Criteria:**
  - 3-node and 5-node election/failover tests pass consistently across 20 seeded runs with `-race`.

### RAFT-06: Log Replication (`AppendEntries`), Conflict Backtracking & Figure-8 Commit Rule
- **Priority:** P0 | **Area:** `RAFT` | **PRD Refs:** `FR-06`, `FR-07`, `FR-08` | **Depends On:** `RAFT-05`
- **Files:** `pkg/raft/replication.go`, `pkg/raft/log.go`, `test/integration/replication_test.go`
- **Tasks:**
  - [x] Implement `Propose(cmd []byte)` on leader (rejecting non-leaders with `ErrNotLeader` + `LeaderHint`).
  - [x] Implement `AppendEntries` handler: consistency check on `(PrevLogIndex, PrevLogTerm)`, conflicting suffix truncation, appending new entries, and advancing `commitIndex = min(LeaderCommit, lastNewIndex)`.
  - [x] Implement Raft §5.3 fast conflict backtracking (`ConflictTerm`, `ConflictIndex`).
  - [x] Implement leader `commitIndex` advancement enforcing Raft §5.4.2 (only commit entries where `log[N].Term == currentTerm` and a majority has `matchIndex >= N`).
  - [x] Emit committed entries in strict index order on `ApplyCh`.
  - [x] Write integration tests for basic agreement, follower catch-up after partition, conflicting uncommitted suffix truncation, and the Raft Figure-8 scenario.
- **Acceptance Criteria:**
  - Log replication and Figure-8 tests pass with `-race`; conflicting logs converge identically after partition heal.

### RAFT-07: Raft Five Safety Properties Monitor & P0 Convergence Test Suite
- **Priority:** P0 | **Area:** `RAFT` | **PRD Refs:** `FR-21`, `NFR-01` | **Depends On:** `RAFT-06`
- **Files:** `pkg/raft/invariants.go`, `test/integration/safety_test.go`, `docs/design.md`
- **Tasks:**
  - [x] Build reusable safety invariant monitor verifying: (1) Election Safety, (2) Leader Append-Only, (3) Log Matching, (4) Leader Completeness, (5) State-Machine Safety.
  - [x] Wire the invariant monitor into multi-node P0 tests with repeated leader kills, partitions, and message drops.
  - [x] Document P0 Raft state machine and locking discipline in `docs/design.md`.
- **Acceptance Criteria:**
  - All 5 Raft safety properties pass across 20+ seeded P0 fault runs with `go test -race ./...`.

> **M1 Gate (P0 Complete):** 3- and 5-node clusters elect leaders, survive leader crashes and partitions, converge logs, and pass all 5 Raft safety property monitors under `-race`.

---

## Phase M2 — P1 Durability & Linearizable KV Store (`M2`, P1)

### RAFT-08: Crash-Safe `DiskStorage` (CRC32C WAL, Atomic `meta.bin`, Torn-Tail Recovery)
- **Priority:** P1 | **Area:** `STORE` | **PRD Refs:** `FR-11`, `FR-12`, `FR-13`, §8.3 | **Depends On:** `RAFT-03`
- **Files:** `pkg/storage/disk.go`, `pkg/storage/wal.go`, `pkg/storage/disk_test.go`
- **Tasks:**
  - [x] Implement `DiskStorage` matching §8.3 binary layout (`meta.bin` with `RKVM` magic + atomic temp-file/`fsync`/`rename`/dir-`fsync`; `wal.bin` with `RKVL` magic + length-prefixed CRC32C records).
  - [x] Support explicit `SyncWrites bool` config (default `true` for durability; `false` allowed only for explicit benchmark ablation).
  - [x] Implement recovery logic: verify header magic/version, replay valid records, cleanly truncate partial/corrupt tail records (simulating power-loss torn write), and fail closed on mid-file corruption.
  - [x] Write unit tests simulating torn WAL tails, leftover `.tmp` files, corrupted CRC bytes, and log truncation + re-append cycles.
- **Acceptance Criteria:**
  - `go test -race ./pkg/storage/...` passes all durability, torn-tail, and corruption-rejection tests.

### RAFT-09: Raft Persistence Integration & Crash/Restart Recovery Tests
- **Priority:** P1 | **Area:** `STORE` | **PRD Refs:** `FR-11`, `FR-13`, `NFR-01` | **Depends On:** `RAFT-07`, `RAFT-08`
- **Files:** `pkg/raft/node.go`, `test/integration/persistence_test.go`
- **Tasks:**
  - [x] Audit every state transition to guarantee `currentTerm`, `votedFor`, and `log[]` are persisted **before** replying to `RequestVote`/`AppendEntries` or sending RPCs relying on them.
  - [x] Load persisted `meta` and `log` on `NewNode` boot and resume safely without double-voting in the same term.
  - [x] Write crash/restart integration tests on both `MemStorage` and `DiskStorage` verifying zero lost committed writes after leader crash, follower crash, and rolling full-cluster restart.
- **Acceptance Criteria:**
  - Rolling crash/restart tests on `DiskStorage` pass with zero lost committed writes and all 5 safety properties green under `-race`.

### RAFT-10: KV State Machine (`Get`/`Put`/`Delete`) & Apply Loop
- **Priority:** P1 | **Area:** `KV` | **PRD Refs:** `FR-14`, `FR-17`, §8.2 | **Depends On:** `RAFT-09`
- **Files:** `pkg/kv/types.go`, `pkg/kv/codec.go`, `pkg/kv/server.go`, `pkg/kv/server_test.go`
- **Tasks:**
  - [x] Implement compact binary encoder/decoder for `Command` (`OpGet`, `OpPut`, `OpDelete`, `Key`, `Value`, `ClientID`, `SeqNum`).
  - [x] Implement `kv.Server` wrapping `raft.Node`: submit commands via `Propose`, wait on per-index notification channels (or leadership loss / timeout), and apply committed entries in strict `lastApplied + 1` order.
  - [x] Serve `Get` through the Raft log by default (guaranteed linearizable; no stale reads from deposed leaders).
  - [x] Write unit and 3-node integration tests covering `Put`, `Get`, `Delete`, missing-key reads, and leader step-down during an in-flight proposal.
- **Acceptance Criteria:**
  - All KV state machine tests pass under `go test -race ./pkg/kv/...`.

### RAFT-11: Client Deduplication (`ClientID`, `SeqNum`) & At-Most-Once Semantics
- **Priority:** P1 | **Area:** `KV` | **PRD Refs:** `FR-15`, §8.2 | **Depends On:** `RAFT-10`
- **Files:** `pkg/kv/server.go`, `pkg/kv/dedup_test.go`
- **Tasks:**
  - [x] Maintain `lastAppliedSeq map[uint64]dedupEntry` (`SeqNum`, cached `ClientReply`) inside the KV state machine.
  - [x] Before mutating the KV map on `Put`/`Delete`, skip re-execution if `cmd.SeqNum <= lastAppliedSeq[cmd.ClientID].SeqNum` and return the cached reply.
  - [x] Write tests injecting duplicate proposals (same `ClientID`, `SeqNum`) across leader failovers and dropped replies, proving at-most-once execution.
- **Acceptance Criteria:**
  - Duplicate/retried writes never overwrite newer values or double-apply across leader changes.

### RAFT-12: Client Library (Leader Discovery, `LeaderHint`, Retries & Backoff)
- **Priority:** P1 | **Area:** `KV` | **PRD Refs:** `FR-16`, `FR-17` | **Depends On:** `RAFT-11`
- **Files:** `pkg/client/client.go`, `pkg/client/client_test.go`, `docs/design.md`
- **Tasks:**
  - [x] Implement `client.Client` with unique `ClientID`, atomic monotonic `SeqNum`, `leaderHint` caching, `Get`/`Put`/`Delete` methods taking `context.Context`, and jittered retry backoff on `ErrNotLeader` / RPC timeout.
  - [x] Add optional operation hook callback (`OnOpStart`, `OnOpEnd`) for the P2 linearizability recorder and benchmark latency tracker.
  - [x] Update `docs/design.md` with P1 persistence, KV apply loop, and deduplication design.
- **Acceptance Criteria:**
  - Client seamlessly completes `Put`/`Get`/`Delete` workloads through leader crashes and partitions without caller intervention.

> **M2 Gate (P1 Complete):** Durable 3- and 5-node KV cluster backed by `DiskStorage` survives crashes and restarts with zero lost committed writes, enforces at-most-once writes via `(ClientID, SeqNum)`, serves linearizable `Get`/`Put`/`Delete`, and passes `go test -race ./...`.

---

## Phase M3 — P2 Snapshots, Chaos, Linearizability & Benchmarks (`M3`, P2)

### RAFT-13: Log Compaction & Snapshot Persistence (`snapshot.bin` + Sentinel `log[0]`)
- **Priority:** P2 | **Area:** `SNAP` | **PRD Refs:** `FR-18`, `FR-20`, §8.3 | **Depends On:** `RAFT-12`
- **Files:** `pkg/raft/log.go`, `pkg/raft/snapshot.go`, `pkg/storage/disk.go`, `pkg/kv/snapshot.go`, `pkg/kv/snapshot_test.go`
- **Tasks:**
  - [x] Enforce sentinel entry `log[0]` carrying `(lastIncludedIndex, lastIncludedTerm)` and centralize all logical-to-slice index helpers (`sliceIndex`, `entryAt`, `lastIndex`, `lastTerm`).
  - [x] Implement `DiskStorage.SaveSnapshot` / `LoadSnapshot` (`RKVS` magic, atomic `fsync` + `rename`, CRC32C) and WAL compaction/reset after snapshot commit.
  - [x] Serialize KV map + client dedup table in `pkg/kv/snapshot.go` and trigger `raft.Snapshot(index, data)` when log entries or WAL bytes exceed configurable threshold.
  - [x] On node restart, load snapshot into KV state machine first, then replay post-snapshot WAL entries.
  - [x] Write unit + crash/restart tests verifying log truncation, dedup-table preservation across snapshots, and exact KV recovery.
- **Acceptance Criteria:**
  - Log size stays bounded under sustained writes; nodes restarted after compaction recover identical KV and dedup state with zero errors under `-race`.

### RAFT-14: `InstallSnapshot` RPC & Lagging Follower Catch-Up
- **Priority:** P2 | **Area:** `SNAP` | **PRD Refs:** `FR-19`, `FR-20`, §8.1 | **Depends On:** `RAFT-13`
- **Files:** `pkg/raft/snapshot.go`, `pkg/raft/replication.go`, `test/integration/snapshot_test.go`
- **Tasks:**
  - [x] Leader detects `nextIndex[peer] <= lastIncludedIndex` and sends `InstallSnapshot` RPC (supporting chunked offset/done per Raft §7).
  - [x] Follower validates term, persists snapshot atomically, discards covered log prefix (or retains suffix if matching), resets `commitIndex`/`lastApplied`, and delivers snapshot `ApplyMsg` to KV state machine.
  - [x] Write integration test: partition a follower, drive leader past multiple snapshot thresholds, heal partition, and verify follower catches up via `InstallSnapshot` and matches leader state.
- **Acceptance Criteria:**
  - Partitioned and freshly wiped followers catch up via `InstallSnapshot` and pass all 5 safety invariants under `-race`.

### RAFT-15: Seed-Driven Fault-Injection & Chaos Test Harness
- **Priority:** P2 | **Area:** `CHAOS` | **PRD Refs:** `FR-22`, `NFR-01`, `NFR-04` | **Depends On:** `RAFT-14`
- **Files:** `test/chaos/harness.go`, `test/chaos/chaos_test.go`
- **Tasks:**
  - [x] Build configurable chaos driver accepting `-seed=<int64>` and `-chaos-iters=<N>` (defaulting to a fast smoke count in CI and high count for soak runs).
  - [x] Implement randomized fault actions: kill leader, kill random follower, restart crashed node, symmetric partition, asymmetric link block, burst packet drops (10–30%), message delay/reordering, and full heal.
  - [x] Run continuous concurrent KV clients (`Get`/`Put`/`Delete`) alongside fault injection and run the 5-property Raft safety monitor continuously.
  - [x] Print exact reproduction command (`go test -race ./test/chaos -run ... -seed=<N>`) on any failure.
- **Acceptance Criteria:**
  - 100+ seeded chaos runs pass with zero safety violations, zero lost committed writes, and zero races.

### RAFT-16: Porcupine Linearizability Checker & Failure HTML Visualizer
- **Priority:** P2 | **Area:** `LIN` | **PRD Refs:** `FR-23`, `NFR-02`, §8.4 | **Depends On:** `RAFT-15`
- **Files:** `test/linearizability/model.go`, `test/linearizability/recorder.go`, `test/linearizability/lin_test.go`
- **Tasks:**
  - [x] Add `github.com/anishathalye/porcupine` to `go.mod`.
  - [x] Define the KV `porcupine.Model` supporting `Get`, `Put`, `Delete` with `Partition` by key (keeps checking fast and exact for single-key operations).
  - [x] Wire client history recorder to capture monotonic `Call`/`Return` timestamps and handle indeterminate timed-out writes accurately in Porcupine's event model.
  - [x] Run linearizability verification across concurrent clients under crashes, restarts, partitions, packet loss, and active snapshotting; on failure, write `artifacts/lin_fail_<seed>.html`.
- **Acceptance Criteria:**
  - 100% of chaos linearizability test suites pass Porcupine verification under `go test -race ./test/linearizability/...`.

### RAFT-17: Benchmark Runner (`kvbench`), CSV Export & Compaction Comparison
- **Priority:** P2 | **Area:** `BENCH` | **PRD Refs:** `FR-24`, `NFR-06`, §8.5, §9.3 | **Depends On:** `RAFT-14`
- **Files:** `cmd/kvbench/main.go`, `bench/bench_test.go`, `bench/results/`
- **Tasks:**
  - [x] Implement `cmd/kvbench` running controlled workloads on 3-node and 5-node clusters (`MemStorage` and `DiskStorage` with `fsync`) at configurable client counts (`1, 4, 16, 32`).
  - [x] Measure and export CSV matching §8.5 for all 5 required metrics: throughput (ops/s), p50/p99 latency (ms), leader failover time (ms), restart recovery time (ms), and log size with vs. without snapshots (MB).
  - [x] Record hardware, OS, Go version, and git SHA in CSV metadata header.
- **Acceptance Criteria:**
  - `make bench` runs cleanly and writes reproducible CSV output to `bench/results/`.

### RAFT-18: Design Write-Up, Benchmark Report & Resume Metrics Update
- **Priority:** P2 | **Area:** `DOC` | **PRD Refs:** `NFR-06`, §14, §16 | **Depends On:** `RAFT-16`, `RAFT-17`
- **Files:** `docs/design.md`, `docs/benchmarks.md`, `README.md`, `docs/prd.md`
- **Tasks:**
  - [x] Finalize `docs/design.md` with architecture diagrams, locking/persistence ordering rules, WAL/snapshot binary formats, and concrete bugs caught by chaos/Porcupine testing.
  - [x] Populate `docs/benchmarks.md` and `README.md` with real measured tables backed by committed CSV files in `bench/results/`.
  - [x] Replace `[TBD]` placeholders in `docs/prd.md` §9.3 and §16 resume bullets with verified numbers.
- **Acceptance Criteria:**
  - Fresh clone can run `make race`, `make chaos`, and `make bench` following `README.md` and reproduce reported verification and benchmark outputs.

> **M3 Gate (P2 Full Deliverable):** 100+ seeded chaos runs pass all 5 Raft safety properties and Porcupine linearizability with `-race`; all 5 benchmark metrics are measured, archived in `bench/results/`, and documented honestly in `docs/benchmarks.md` and `README.md`.

---

## Phase M4 — P3 Stretch Goals (`M4`, P3 — Strictly After M3 Ships)

### RAFT-19: Optional Length-Prefixed TCP Transport & Local Multi-Process CLI (`kvnode`)
- **Priority:** P3 | **Area:** `NET` | **PRD Refs:** §2, §15 | **Depends On:** `RAFT-18`
- **Tasks:**
  - [x] Implement `pkg/transport/tcp.go` satisfying `raft.Transport` with length-prefixed binary framing over `net.Conn`.
  - [x] Wire `cmd/kvnode` to launch a local 3–5 process cluster on localhost ports with `DiskStorage` and an interactive CLI client.
- **Acceptance Criteria:**
  - Local 3-process cluster survives `SIGKILL` of the leader process and continues serving `Get`/`Put`/`Delete`.

### RAFT-20: Stretch — Dynamic Cluster Membership Changes (Raft §6)
- **Priority:** P3 | **Area:** `STRETCH` | **PRD Refs:** `FR-25` | **Depends On:** `RAFT-18`
- **Tasks:**
  - [x] Implement single-server configuration changes (`AddServer` / `RemoveServer`) serialized one at a time via Raft log entries.
  - [x] Add integration tests expanding a 3-node cluster to 5 nodes and shrinking back to 3 under active client load.
- **Acceptance Criteria:**
  - Membership changes preserve all 5 Raft safety properties and Porcupine linearizability under `-race`.

### RAFT-21: Stretch — Multi-Raft Key-Range Sharding
- **Priority:** P3 | **Area:** `STRETCH` | **PRD Refs:** `FR-25` | **Depends On:** `RAFT-18`
- **Tasks:**
  - [x] Partition keyspace into `M` independent Raft groups with a static shard router in `pkg/client`.
  - [x] Benchmark aggregate throughput scaling across 1, 2, and 4 Raft groups.
- **Acceptance Criteria:**
  - Concurrent multi-shard operations remain linearizable and show documented throughput scaling.

### RAFT-22: Stretch — Live Read-Only Cluster Web Dashboard
- **Priority:** P3 | **Area:** `STRETCH` | **PRD Refs:** `FR-25` | **Depends On:** `RAFT-18`
- **Tasks:**
  - [ ] Serve a lightweight zero-dependency HTTP/SSE page displaying live node roles (Leader/Follower/Candidate/Crashed), current term, `commitIndex`, `lastApplied`, log length, and snapshot index.
  - [ ] Add interactive buttons in local demo mode to kill/restart a node or trigger a partition and watch failover live.
- **Acceptance Criteria:**
  - Dashboard updates live during leader failover without affecting Raft core locking or `-race` cleanliness.
