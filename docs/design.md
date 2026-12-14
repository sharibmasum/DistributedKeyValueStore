# Design Notes: Raft-Replicated Key-Value Store

This is a living engineering document updated as each milestone (`M0`–`M4`) closes. For scope, locked decisions, and binary/RPC contracts, see [`docs/prd.md`](./prd.md).

---

## 1. Raft State Machine & Locking Discipline (M1)

- **Three goroutines per node:** `electionLoop` (randomized election timer seeded per node), `heartbeatLoop` (periodic `AppendEntries` + immediate wake on `Propose`/election win), and `applyLoop` (strict ascending index delivery to `ApplyCh`). All goroutines share a `context.CancelFunc` and `sync.WaitGroup` so `Stop()` terminates cleanly with zero goroutine leaks under `-race`.
- **Zero locks across I/O or channel sends:** `Node.mu` protects in-memory state only. Before sending `RequestVote`/`AppendEntries` RPCs or delivering `ApplyMsg` to `ApplyCh`, the node snapshots the minimal required state, releases `Node.mu`, performs the RPC or send, then re-acquires `Node.mu` and re-validates `role` and `currentTerm` before mutating state.
- **Persistence ordering:** `currentTerm`, `votedFor`, and log truncations/appends are always persisted to `Storage` **before** replying to `RequestVote`/`AppendEntries` or broadcasting vote requests.
- **Sentinel log indexing:** `raftLog.entries[0]` permanently holds `(lastIncludedIndex, lastIncludedTerm)`. All callers route through `sliceIndex`, `entryAt`, `termAt`, `sliceFrom`, and `truncateFrom` so compaction cannot introduce off-by-one bugs.
- **Figure-8 (§5.4.2) + start-of-term no-op (§8):** `advanceCommitIndexLocked` only commits entries where `entry.Term == currentTerm`. During 20-seed safety testing (`RAFT-07`), a leader step-down immediately after committing a prior-term entry demonstrated §5.4.2 liveness stall on the newly elected leader; appending a blank Raft §8 `NoOp` entry on `becomeLeaderLocked` (replicated and committed normally, skipped before `ApplyCh`) resolves prior-term commit visibility cleanly while preserving §5.4.2 safety.

## 2. Deterministic Simulated Network (`simnet`) & Core Boundaries (M0)

- **RPC & Transport decoupling (`pkg/raft`):** `Transport` (outbound RPCs) and `RPCHandler` (inbound dispatch) decouple Raft consensus logic from the network layer. `Clock` (`RealClock` and manually-advanced `FakeClock`) isolates election and heartbeat timing from wall-clock jitter in unit tests.
- **Seeded fault injection (`pkg/simnet`):** `Network` owns a local `math/rand/v2` PCG PRNG seeded at construction. Every RPC evaluates two independent hops (`from -> to` request and `to -> from` reply) against global `FaultConfig` and per-link `LinkPolicy` overrides (`Partition`, `BlockLink`, `Isolate`, `Heal`).
- **Crash epoch guards:** Each registered node slot carries a monotonic `epoch` bumped on `CrashNode` and `RestartNode`. Transit delays and handler invocations run strictly **without** holding `Network.mu`; after a delay completes, the network re-verifies `alive && epoch == expectedEpoch` so in-flight RPCs to or from a crashed node fail cleanly with `ErrPeerUnreachable` / `ErrNodeStopped`.
- **Deep-copy boundary:** `pkg/simnet/deepcopy.go` and `pkg/storage/mem.go` deep-copy all byte slices (`LogEntry.Command`, `InstallSnapshotArgs.Data`, `Snapshot.Data`) so simulated nodes and storage never alias mutable backing arrays.

## 3. Crash-Safe Persistence (`DiskStorage`)
*(Populated at M2 exit — `RAFT-08`, `RAFT-09`)*

## 4. KV State Machine & At-Most-Once Deduplication
*(Populated at M2 exit — `RAFT-10`–`RAFT-12`)*

## 5. Snapshots & Log Compaction
*(Populated at M3 exit — `RAFT-13`, `RAFT-14`)*

## 6. Notable Bugs Caught by Chaos & Linearizability Testing
*(Populated during M3 — `RAFT-15`, `RAFT-16`)*
