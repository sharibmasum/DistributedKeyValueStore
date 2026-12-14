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

## 3. Crash-Safe Persistence (`DiskStorage`, M2)

- **Atomic metadata & snapshots (`meta.bin`, `snapshot.bin`):** Written to `<name>.tmp`, `fsync`ed, atomically `rename`d over the target, and followed by a parent directory `fsync`. Both files carry a 4-byte magic (`RKVM` / `RKVS`), version `1`, and a trailing CRC32C (Castagnoli) checksum; any magic, version, length, or CRC mismatch fails closed on boot.
- **Append-only WAL (`wal.bin`):** Framed with `RKVL` magic + version `1`, followed by length-prefixed records (`Append` and `TruncateFrom`) each protected by CRC32C. On boot, `replayWAL` truncates partial or CRC-corrupt **tail** records cleanly to the last valid offset (power-loss torn write) while failing closed (`ErrCorruptWAL`) on header or mid-file corruption.
- **Snapshot WAL compaction:** `DiskStorage.SaveSnapshot` writes `snapshot.bin` atomically first, then rewrites `wal.bin` atomically with only post-snapshot entries so disk space is reclaimed without a crash window.
- **Disk-backed election timeouts:** Real `fsync` latencies on macOS/SSD can exceed aggressive 60 ms simulation timeouts; disk-backed integration clusters use Raft §5.6 timeouts (`150–300 ms` election, `40 ms` heartbeat).

## 4. KV State Machine & At-Most-Once Deduplication (M2)

- **Command codec (`pkg/kv/codec.go`):** Compact little-endian framing (`Op | ClientID | SeqNum | KeyLen | ValLen | Key | Value`) with zero external serialization overhead.
- **Linearizable apply loop (`pkg/kv/server.go`):** Every `Get`, `Put`, and `Delete` commits through `raft.Node.Propose` (preventing stale reads from deposed leaders). `Handle` registers an index-keyed waiter channel (with a bounded `earlyResults` map to handle the case where `applyLoop` commits before `Handle` acquires `s.mu`) and validates `appliedTerm == proposedTerm` (`ErrWrongTerm` on leadership replacement).
- **At-most-once deduplication:** `kv.Server` maintains `dedup map[ClientID]dedupEntry{SeqNum, Reply}`. Mutating operations (`Put`, `Delete`) with `SeqNum <= prev.SeqNum` return the cached reply without re-mutating `s.data`, surviving retries and leader failovers.
- **Client routing (`pkg/client/client.go`):** `Client` reuses the exact `(ClientID, SeqNum)` across retries of an operation, follows `LeaderHint` immediately on `ErrNotLeader`, falls back to round-robin + seeded jittered exponential backoff, and exposes `OpHook` for P2 Porcupine recording and latency benchmarks.

## 5. Snapshots & Log Compaction (M3)

- **Atomic snapshot boundary:** `kv.EncodeSnapshot` deterministically serializes both the KV map (`map[string]string`) and the client deduplication table (`map[uint64]dedupEntry`) in sorted-key order. When `lastApplied - lastSnapshotIndex >= SnapshotThreshold`, `kv.Server` encodes the snapshot under `s.mu`, releases `s.mu`, and invokes `raft.Node.Snapshot(index, bytes)` so disk `fsync` never blocks client handlers or RPCs.
- **Sentinel `log[0]` compaction:** `raftLog.compactTo(index, term)` preserves any suffix after `index` if the term matches, or replaces the log with the single sentinel `entries[0] = (index, term)`. `DiskStorage.SaveSnapshot` writes `snapshot.bin` atomically first, then rewrites `wal.bin` atomically with only post-snapshot entries.
- **Chunked `InstallSnapshot` (Raft §7):** When `nextIndex[peer] <= log.baseIndex()`, the leader streams the snapshot in 64 KiB chunks (`Offset`, `Data`, `Done`). On `Done == true`, the follower persists `snapshot.bin` atomically before replying, compacts its log, advances `commitIndex`, and enqueues `pendingSnap` so `applyLoop` delivers `ApplyMsg{SnapshotValid: true}` before any post-snapshot log entries.
- **Boot recovery:** On restart, `NewNode` loads `snapshot.bin` first and schedules `pendingSnap` on `applyLoop` so `kv.Server` restores both KV data and client deduplication state strictly before replaying post-snapshot WAL entries.

## 6. Notable Bugs Caught by Chaos & Linearizability Testing (M3)

1. **Raft §5.4.2 prior-term commit stall after rapid leadership handover (`RAFT-07`):** Caught on `seed=1` of `TestP0SafetyConvergence20Seeds` when a leader committed an entry in Term 2 and stepped down to a Term 5 leader before followers received the updated `LeaderCommit`. Because §5.4.2 forbids the Term 5 leader from committing Term 2 entries directly, followers stalled until a new entry was proposed. Fixed by appending a Raft §8 blank `NoOp` entry on `becomeLeaderLocked` (replicated/committed normally, skipped before `ApplyCh`).
2. **SafetyChecker false positive on compacted leader log prefixes (`RAFT-15`):** Caught on `seed=42` of `TestChaosFaultInjection` when active snapshotting (`SnapshotThreshold=12`) compacted index 1 on leader 1, triggering a false Leader Append-Only alert. Fixed `checkAppendOnly` to treat entries `<= s.LastIncludedIndex` as legitimately compacted.
3. **Non-atomic live cluster snapshot artifact in Leader Completeness (`RAFT-16`):** Caught on `seed=46` of `TestLinearizabilityUnderChaos` when `CheckCluster` snapshotted leader 1 at `t=0` and follower 2 at `t=10µs` after index 4183 committed in the same term 3. Aligned `SafetyChecker` strictly to Raft Figure 3 (`T' > T`).
4. **Disk `fsync` latency vs. aggressive simulation timeouts (`RAFT-09` / `RAFT-12`):** Under parallel `go test -race ./...` execution on macOS APFS, `fsync` bursts exceeded 60 ms simulation timeouts. Disk-backed clusters now use standard Raft §5.6 timeouts (`200–400 ms` / `250–500 ms` election, `45–50 ms` heartbeat).
