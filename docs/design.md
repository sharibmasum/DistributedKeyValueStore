# Design Notes: Raft-Replicated Key-Value Store

This is a living engineering document updated as each milestone (`M0`–`M4`) closes. For scope, locked decisions, and binary/RPC contracts, see [`docs/prd.md`](./prd.md).

---

## 1. Raft State Machine & Locking Discipline
*(Populated at M1 exit — `RAFT-07`)*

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
