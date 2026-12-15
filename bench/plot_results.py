#!/usr/bin/env python3
"""Generate publication-quality benchmark plots from bench/results/latest.csv."""

import csv
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

CSV_PATH = os.path.join("bench", "results", "latest.csv")
OUT_DIR = os.path.join("bench", "results")


def load_csv(path):
    meta = {}
    rows = {}
    with open(path, "r", encoding="utf-8") as f:
        lines = []
        for line in f:
            if line.startswith("#"):
                kv = line.lstrip("#").strip().split("=", 1)
                if len(kv) == 2:
                    meta[kv[0].strip()] = kv[1].strip()
            else:
                lines.append(line)
    reader = csv.DictReader(lines)
    for row in reader:
        rows[row["benchmark"]] = row
    return meta, rows


def style_ax(ax):
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.spines["left"].set_color("#cbd5e1")
    ax.spines["bottom"].set_color("#cbd5e1")
    ax.grid(axis="y", linestyle="--", alpha=0.45, color="#94a3b8")
    ax.set_axisbelow(True)


def plot_throughput_latency(meta, rows):
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.2), dpi=180)
    fig.patch.set_facecolor("white")

    # Panel 1: Throughput (log scale so both 141k mem and 73-167 fsync are crystal clear)
    labels = [
        "3-Node Mem\n(16 clients)",
        "3-Node Disk\n(1 client, fsync)",
        "3-Node Disk\n(16 clients, fsync)",
        "5-Node Disk\n(16 clients, fsync)",
    ]
    keys = [
        "throughput_3n_mem_16c",
        "throughput_3n_disk_1c",
        "throughput_3n_disk_16c",
        "throughput_5n_disk_16c",
    ]
    tputs = [float(rows[k]["throughput_ops_s"]) for k in keys]
    colors = ["#2563eb", "#0ea5e9", "#10b981", "#059669"]

    x = np.arange(len(labels))
    bars = ax1.bar(x, tputs, width=0.56, color=colors, edgecolor="none", zorder=3)
    ax1.set_yscale("log")
    ax1.set_ylim(20, 450000)
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels, fontsize=9.5)
    ax1.set_ylabel("Throughput (ops/s, log scale)", fontsize=10.5, fontweight="bold")
    ax1.set_title("Throughput: In-Memory vs. Per-Entry fsync", fontsize=11.5, fontweight="bold", pad=10)
    style_ax(ax1)

    for bar, val in zip(bars, tputs):
        txt = f"{val:,.0f}" if val >= 1000 else f"{val:.1f}"
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            val * 1.22,
            f"{txt}\nops/s",
            ha="center",
            va="bottom",
            fontsize=9,
            fontweight="bold",
            color="#0f172a",
        )

    # Panel 2: p50 vs p99 latency
    p50s = [float(rows[k]["p50_ms"]) for k in keys]
    p99s = [float(rows[k]["p99_ms"]) for k in keys]
    w = 0.34
    b1 = ax2.bar(x - w / 2, p50s, width=w, label="p50 Latency (ms)", color="#3b82f6", zorder=3)
    b2 = ax2.bar(x + w / 2, p99s, width=w, label="p99 Latency (ms)", color="#f59e0b", zorder=3)
    ax2.set_ylim(0, max(p99s) * 1.22)
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels, fontsize=9.5)
    ax2.set_ylabel("End-to-End Latency (ms)", fontsize=10.5, fontweight="bold")
    ax2.set_title("Steady-State Tail Latency (p50 vs. p99)", fontsize=11.5, fontweight="bold", pad=10)
    ax2.legend(frameon=False, fontsize=9.5, loc="upper left")
    style_ax(ax2)

    for bars_group, vals in [(b1, p50s), (b2, p99s)]:
        for bar, val in zip(bars_group, vals):
            lbl = f"{val:.2f}" if val < 1 else f"{val:.1f}"
            ax2.text(
                bar.get_x() + bar.get_width() / 2,
                val + 2.5,
                lbl,
                ha="center",
                va="bottom",
                fontsize=8.5,
                fontweight="bold",
                color="#1e293b",
            )

    env = f"{meta.get('os_arch', 'darwin/arm64')}, {meta.get('cpus', '8')} CPUs, {meta.get('go_version', 'go1.27.5')}, 256 B values"
    fig.suptitle(f"Raft-Replicated KV Store — Throughput & Tail Latency ({env})", fontsize=13, fontweight="bold", y=0.98)
    fig.tight_layout(rect=[0, 0, 1, 0.93])
    out = os.path.join(OUT_DIR, "throughput_latency.png")
    fig.savefig(out, dpi=180)
    plt.close(fig)
    print(f"Wrote {out}")


def plot_resilience_compaction(meta, rows):
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.2), dpi=180)
    fig.patch.set_facecolor("white")

    # Panel 1: WAL size with vs. without snapshots
    comp = rows["log_compaction"]
    no_snap_kb = float(comp["log_bytes_no_snap"]) / 1024.0
    with_snap_kb = float(comp["log_bytes_with_snap"]) / 1024.0
    reduction = (1.0 - with_snap_kb / no_snap_kb) * 100.0
    failover_ms = float(rows["leader_failover"]["failover_ms"])
    recovery_ms = float(rows["restart_recovery"]["recovery_ms"])

    labels1 = ["No Snapshots\n(threshold = 0)", "With Snapshots\n(threshold = 100)"]
    vals1 = [no_snap_kb, with_snap_kb]
    bars1 = ax1.bar(labels1, vals1, width=0.46, color=["#64748b", "#10b981"], zorder=3)
    ax1.set_ylim(0, no_snap_kb * 1.28)
    ax1.set_ylabel("On-Disk wal.bin Size (KiB)", fontsize=10.5, fontweight="bold")
    ax1.set_title("Log Compaction (500 Writes × 256 B, 16 Keys)", fontsize=11.5, fontweight="bold", pad=10)
    style_ax(ax1)

    for bar, val in zip(bars1, vals1):
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            val + 4.0,
            f"{val:.2f} KiB",
            ha="center",
            va="bottom",
            fontsize=10,
            fontweight="bold",
            color="#0f172a",
        )

    ax1.annotate(
        f"-{reduction:.1f}% WAL size\nFailover: {failover_ms:.1f} ms | Recovery: {recovery_ms:.1f} ms",
        xy=(1, with_snap_kb + 8),
        xytext=(0.48, no_snap_kb * 0.72),
        fontsize=9.5,
        fontweight="bold",
        color="#065f46",
        bbox=dict(boxstyle="round,pad=0.45", facecolor="#ecfdf5", edgecolor="#10b981", lw=1.2),
        arrowprops=dict(arrowstyle="->", color="#10b981", lw=1.5),
    )

    # Panel 2: Multi-Raft sharding throughput scaling (measured in pkg/client TestMultiRaftThroughputScaling1_2_4Shards under -race)
    shards = ["1 Raft Group", "2 Raft Groups", "4 Raft Groups"]
    shard_ops = [9600.2, 17908.6, 23954.5]
    speedups = [v / shard_ops[0] for v in shard_ops]
    bars2 = ax2.bar(shards, shard_ops, width=0.48, color=["#3b82f6", "#2563eb", "#10b981"], zorder=3)
    ax2.set_ylim(0, max(shard_ops) * 1.25)
    ax2.set_ylabel("Aggregate Write Throughput (ops/s)", fontsize=10.5, fontweight="bold")
    ax2.set_title("Multi-Raft Sharding Scaling (8 Workers, -race)", fontsize=11.5, fontweight="bold", pad=10)
    style_ax(ax2)

    for bar, val, sp in zip(bars2, shard_ops, speedups):
        ax2.text(
            bar.get_x() + bar.get_width() / 2,
            val + 600,
            f"{val:,.0f} ops/s\n({sp:.2f}×)",
            ha="center",
            va="bottom",
            fontsize=9.5,
            fontweight="bold",
            color="#0f172a",
        )

    fig.suptitle("Raft-Replicated KV Store — Log Compaction, Resilience & Multi-Raft Scaling", fontsize=13, fontweight="bold", y=0.98)
    fig.tight_layout(rect=[0, 0, 1, 0.93])
    out = os.path.join(OUT_DIR, "resilience_compaction.png")
    fig.savefig(out, dpi=180)
    plt.close(fig)
    print(f"Wrote {out}")


def main():
    meta, rows = load_csv(CSV_PATH)
    plot_throughput_latency(meta, rows)
    plot_resilience_compaction(meta, rows)


if __name__ == "__main__":
    main()
