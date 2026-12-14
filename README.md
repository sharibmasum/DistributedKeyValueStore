# Raft-Replicated Key-Value Store

A linearizable, fault-tolerant distributed key-value store (`Get`, `Put`, `Delete`) replicated across 3–5 nodes using the **Raft consensus algorithm**, implemented from scratch in Go directly from the [extended Raft paper](https://raft.github.io/raft.pdf) (Ongaro & Ousterhout, 2014).

> **Project Status:** **All Milestones Complete (`M0`–`M4`, `RAFT-01`–`RAFT-22`)** — full Raft consensus core, crash-safe `DiskStorage`, linearizable KV store with at-most-once deduplication, chunked `InstallSnapshot` compaction, 100-seed chaos + Porcupine linearizability verification, reproducible benchmarks, TCP transport + `kvnode` CLI, Raft §6 dynamic membership changes, multi-Raft sharding, and a live HTTP/SSE web dashboard (`make dash`). See [`docs/prd.md`](docs/prd.md) and [`docs/ticket.md`](docs/ticket.md).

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

# Launch interactive 5-node live web dashboard on http://127.0.0.1:8080 (P3)
make dash
```

## Verification & Measured Results

Measured on Apple Silicon (`darwin/arm64`, 8 CPUs, `go1.27.5`, commit `871094a`) and archived in [`bench/results/latest.csv`](bench/results/latest.csv):

| Metric | Workload | Measured Result |
|---|---|---|
| Throughput (in-memory) | 3-node `mem`, 16 clients, 256 B values | **141,149.7 ops/s** (`0.098 ms` p50 / `0.342 ms` p99) |
| Throughput (`fsync` durable) | 3-node / 5-node `disk-fsync`, 16 clients | **154.3 ops/s** (`99.9 ms` p50) / **167.1 ops/s** (`93.9 ms` p50) |
| Leader Failover Time | 3-node `disk-fsync` (200–400 ms election timeout) | **872.90 ms** median |
| Restart Recovery Time | 3-node `disk-fsync`, 200 writes WAL + snapshot replay | **42.95 ms** median |
| Log Size (No Snapshots vs. Snapshots) | 500 writes × 256 B over 16 keys | **157.7 KB** → **636 B** (**99.6% reduction**) |
| Linearizability & Chaos Verification | 100 seeded chaos runs under `go test -race` | **227,633 ops verified 100% linearizable** (0 races, 0 safety violations) |

## Documentation

- [`docs/prd.md`](docs/prd.md) — Product Requirements Document (scope tiers P0–P3, locked decisions, data contracts, risks, milestones, resume templates)
- [`docs/ticket.md`](docs/ticket.md) — Engineering roadmap & Jira-style ticket board (`RAFT-01`–`RAFT-22`)
- [`docs/design.md`](docs/design.md) — Living architecture, locking, and crash-recovery design notes
- [`docs/benchmarks.md`](docs/benchmarks.md) — Reproducible benchmark methodology and measured results
- [`AGENTS.md`](AGENTS.md) — Repository guide and invariants for AI coding agents
