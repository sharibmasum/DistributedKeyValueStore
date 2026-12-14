# Benchmarks & Measured Results

> **Policy:** Every number in this document must come from an actual run archived in [`bench/results/`](../bench/results/) with full hardware, OS, Go version, and git SHA provenance. Unmeasured fields stay `[TBD]`.

---

## 1. Test Environment

- **Hardware / CPU:** `[TBD]`
- **OS / Arch:** `[TBD]`
- **Go Version:** `[TBD]`
- **Git SHA:** `[TBD]`

## 2. Reproduction Commands

```bash
make bench
```

## 3. Measured Results Summary

| Metric | Cluster / Storage | Workload | Measured Result | Source CSV |
|---|---|---|---|---|
| Throughput (ops/s) | 3-node / `mem` | `[C]` clients | `[TBD]` | `[TBD]` |
| Throughput (ops/s) | 3-node / `disk` (`fsync`) | `[C]` clients | `[TBD]` | `[TBD]` |
| Throughput (ops/s) | 5-node / `disk` (`fsync`) | `[C]` clients | `[TBD]` | `[TBD]` |
| Latency p50 / p99 (ms) | 3-node / `disk` (`fsync`) | `[C]` clients | `[TBD]` / `[TBD]` | `[TBD]` |
| Leader Failover Time (ms) | 3-node / `disk` | Leader kill under load | `[TBD]` | `[TBD]` |
| Restart Recovery Time (ms) | 3-node / `disk` | Crash + WAL/snap replay | `[TBD]` | `[TBD]` |
| Log Size (No Snapshots vs. Snapshots) | 3-node / `disk` | `[N]` writes, `[K]` keys | `[TBD]` MB vs. `[TBD]` MB | `[TBD]` |
