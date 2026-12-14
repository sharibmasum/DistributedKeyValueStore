# Benchmarks & Measured Results

> **Policy:** Every number in this document comes from an actual run archived in [`bench/results/latest.csv`](../bench/results/latest.csv) with full hardware, OS, Go version, and git SHA provenance.

---

## 1. Test Environment

- **OS / Arch:** `darwin/arm64` (Apple Silicon, 8 CPUs)
- **Go Version:** `go1.27.5`
- **Git SHA:** `871094a`
- **Run Timestamp:** `2026-12-14T10:43:51Z`
- **Payload Size:** `256` bytes per value (80% `Put` / 20% `Get` mix for throughput runs)

## 2. Reproduction Commands

```bash
# Run full benchmark suite and write bench/results/latest.csv
make bench

# Run 100-seed chaos + Porcupine linearizability verification under -race
go test -race -count=1 -v -timeout=5m ./test/linearizability -seed=1 -lin-iters=100
```

## 3. Measured Results Summary

| Metric | Cluster / Storage | Workload | Measured Result | Source CSV |
|---|---|---|---|---|
| **Throughput (ops/s)** | 3-node / `mem` | 16 clients, 256 B values | **141,149.7 ops/s** (282,462 ops / 2.00 s) | [`latest.csv`](../bench/results/latest.csv) |
| **Latency p50 / p99 (ms)** | 3-node / `mem` | 16 clients, 256 B values | **0.098 ms** / **0.342 ms** | [`latest.csv`](../bench/results/latest.csv) |
| **Throughput (ops/s)** | 3-node / `disk-fsync` | 1 client, 256 B values | **73.2 ops/s** (147 ops / 2.01 s) | [`latest.csv`](../bench/results/latest.csv) |
| **Latency p50 / p99 (ms)** | 3-node / `disk-fsync` | 1 client, 256 B values | **13.922 ms** / **20.636 ms** | [`latest.csv`](../bench/results/latest.csv) |
| **Throughput (ops/s)** | 3-node / `disk-fsync` | 16 clients, 256 B values | **154.3 ops/s** (322 ops / 2.09 s) | [`latest.csv`](../bench/results/latest.csv) |
| **Latency p50 / p99 (ms)** | 3-node / `disk-fsync` | 16 clients, 256 B values | **99.939 ms** / **121.721 ms** | [`latest.csv`](../bench/results/latest.csv) |
| **Throughput (ops/s)** | 5-node / `disk-fsync` | 16 clients, 256 B values | **167.1 ops/s** (336 ops / 2.01 s) | [`latest.csv`](../bench/results/latest.csv) |
| **Latency p50 / p99 (ms)** | 5-node / `disk-fsync` | 16 clients, 256 B values | **93.879 ms** / **141.150 ms** | [`latest.csv`](../bench/results/latest.csv) |
| **Leader Failover Time (ms)** | 3-node / `disk-fsync` | Kill leader under load (median of 5 trials, 200–400 ms timeout) | **872.90 ms** | [`latest.csv`](../bench/results/latest.csv) |
| **Restart Recovery Time (ms)** | 3-node / `disk-fsync` | Crash + `DiskStorage` WAL/snapshot replay of 200 writes (median of 3 trials) | **42.95 ms** | [`latest.csv`](../bench/results/latest.csv) |
| **Log Size (No Snapshots vs. Snapshots)** | 3-node / `disk-fsync` | 500 writes × 256 B over 16 keys (`threshold=0` vs `threshold=100`) | **157,722 B (154.0 KiB)** vs. **636 B (0.62 KiB)** (**99.6% reduction**) | [`latest.csv`](../bench/results/latest.csv) |

## 4. Analysis

- **In-memory vs. `fsync`-bound durability:** On `MemStorage`, the Raft core and KV state machine sustain **141.1k ops/s** at sub-millisecond tail latency (`0.342 ms` p99), confirming minimal lock contention in the consensus hot path. Enabling per-entry POSIX `fsync` on macOS APFS shifts the bottleneck squarely to storage flush latency (`~13.9 ms` single-client p50, `~154–167 ops/s` at 16 clients), illustrating why production engines like etcd/RocksDB batch concurrent proposals into a single group-commit `fsync`.
- **Log compaction impact:** Over 500 overwrites across 16 keys, enabling `SnapshotThreshold=100` shrinks `wal.bin` from **157.7 KB** down to **636 bytes** (**99.6% reduction**) while keeping full KV and client-dedup state recoverable via `snapshot.bin`.
- **Linearizability & chaos soak:** Across **100 seeded chaos runs** (`-seed=1 -lin-iters=100`) injecting node crashes, restarts, symmetric/asymmetric partitions, packet drops, and delays with active snapshotting, **Porcupine verified 227,633 concurrent KV operations as 100% linearizable** with zero data races under `go test -race`.
