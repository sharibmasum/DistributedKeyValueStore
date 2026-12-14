# Design Notes: Raft-Replicated Key-Value Store

This is a living engineering document updated as each milestone (`M0`–`M4`) closes. For scope, locked decisions, and binary/RPC contracts, see [`docs/prd.md`](./prd.md).

---

## 1. Raft State Machine & Locking Discipline
*(Populated at M1 exit — `RAFT-07`)*

## 2. Deterministic Simulated Network (`simnet`)
*(Populated at M0 exit — `RAFT-02`)*

## 3. Crash-Safe Persistence (`DiskStorage`)
*(Populated at M2 exit — `RAFT-08`, `RAFT-09`)*

## 4. KV State Machine & At-Most-Once Deduplication
*(Populated at M2 exit — `RAFT-10`–`RAFT-12`)*

## 5. Snapshots & Log Compaction
*(Populated at M3 exit — `RAFT-13`, `RAFT-14`)*

## 6. Notable Bugs Caught by Chaos & Linearizability Testing
*(Populated during M3 — `RAFT-15`, `RAFT-16`)*
