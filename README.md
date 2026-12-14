# Raft-Replicated Key-Value Store

A linearizable, fault-tolerant distributed key-value store (`Get`, `Put`, `Delete`) replicated across 3–5 nodes using the **Raft consensus algorithm**, implemented from scratch in Go directly from the [extended Raft paper](https://raft.github.io/raft.pdf) (Ongaro & Ousterhout, 2014).

> **Project Status:** Repository scaffolded and specification locked. See [`docs/prd.md`](docs/prd.md) for the full Product Requirements Document and [`docs/ticket.md`](docs/ticket.md) for the milestone roadmap and ticket tracker.

## Highlights & Design Goals

- **From-scratch consensus:** Leader election, log replication with §5.3 conflict backtracking, §5.4.2 Figure-8 commit safety, and §7 log compaction via `InstallSnapshot` — zero external consensus libraries.
- **Crash-safe persistence:** Length-prefixed binary WAL with per-record CRC32C checksums, atomic `fsync` + `rename` metadata and snapshot commits, and torn-tail crash recovery.
- **Linearizable KV state machine:** At-most-once writes via `(ClientID, SeqNum)` deduplication and linearizable reads across leader failovers and retries.
- **Deterministic simulation & verification:** Seed-replayable simulated network (`simnet`) injecting crashes, restarts, packet drops, delays, and asymmetric partitions; automated checks for all **5 Raft safety properties** and **Porcupine** linearizability verification under `go test -race`.

## Architecture

```mermaid
flowchart TB
  C["KV Clients<br/>(ClientID, SeqNum, Retry)"] -->|"Get / Put / Delete"| KV
  subgraph Node["Cluster Node (3–5 Nodes)"]
    KV["KV State Machine<br/>(Map + Dedup Table)"] <-->|"Propose / ApplyCh / Snapshot"| RAFT["Raft Core<br/>(Election, Log, Commit, Snapshot)"]
    RAFT <-->|"Persist / Recover"| STORE[("Storage<br/>MemStorage / DiskStorage")]
  end
  RAFT <-->|"RequestVote / AppendEntries / InstallSnapshot"| NET["SimNet (Seeded Faults) / Optional TCP"]
```

## Quickstart

Requires **Go 1.23+**.

```bash
# Static checks
make lint

# Run all tests with the Go race detector
make race

# Run deterministic chaos & linearizability suite from a specific seed (P2)
make chaos SEED=42

# Run benchmark suite (P2)
make bench
```

## Verification & Measured Results

All numbers below remain `[TBD]` until measured by `cmd/kvbench` and archived in `bench/results/`.

| Metric | Workload | Measured Result |
|---|---|---|
| Throughput | 3-node / 5-node, `[C]` clients (`mem` vs `disk`) | `[TBD]` ops/s |
| Latency (p50 / p99) | Steady-state `Put` / `Get` | `[TBD]` ms / `[TBD]` ms |
| Leader Failover Time | Active leader crash under load | `[TBD]` ms |
| Restart Recovery Time | WAL + snapshot replay to `commitIndex` | `[TBD]` ms |
| Log Size (No Snapshots vs. Snapshots) | `[N]` writes over `[K]` keys | `[TBD]` MB vs. `[TBD]` MB |

## Documentation

- [`docs/prd.md`](docs/prd.md) — Product Requirements Document (scope tiers P0–P3, locked decisions, data contracts, risks, milestones, resume templates)
- [`docs/ticket.md`](docs/ticket.md) — Engineering roadmap & Jira-style ticket board (`RAFT-01`–`RAFT-22`)
- [`docs/design.md`](docs/design.md) — Living architecture, locking, and crash-recovery design notes
- [`docs/benchmarks.md`](docs/benchmarks.md) — Reproducible benchmark methodology and measured results
- [`AGENTS.md`](AGENTS.md) — Repository guide and invariants for AI coding agents
