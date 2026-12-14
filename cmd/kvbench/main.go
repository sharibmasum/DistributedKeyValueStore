// Command kvbench runs reproducible throughput, latency, leader failover,
// restart recovery, and snapshot log-compaction benchmarks for the Raft KV store.
package main

import (
	"context"
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/client"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/kv"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/simnet"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/storage"
)

type benchRow struct {
	Benchmark        string
	Nodes            int
	Clients          int
	Storage          string
	OpsTotal         int
	DurationSec      float64
	ThroughputOpsSec float64
	P50Ms            float64
	P99Ms            float64
	FailoverMs       float64
	RecoveryMs       float64
	LogBytesNoSnap   int64
	LogBytesWithSnap int64
}

type benchCluster struct {
	peers             []uint64
	net               *simnet.Network
	useDisk           bool
	baseDir           string
	snapshotThreshold int

	mu       sync.Mutex
	servers  map[uint64]*kv.Server
	stores   map[uint64]raft.Storage
	diskDirs map[uint64]string
}

func newBenchCluster(nodes int, seed int64, useDisk bool, snapshotThreshold int) (*benchCluster, error) {
	peers := make([]uint64, nodes)
	for i := 0; i < nodes; i++ {
		peers[i] = uint64(i + 1)
	}
	var baseDir string
	var err error
	if useDisk {
		baseDir, err = os.MkdirTemp("", "kvbench-*")
		if err != nil {
			return nil, err
		}
	}
	bc := &benchCluster{
		peers:             peers,
		net:               simnet.New(seed),
		useDisk:           useDisk,
		baseDir:           baseDir,
		snapshotThreshold: snapshotThreshold,
		servers:           make(map[uint64]*kv.Server, nodes),
		stores:            make(map[uint64]raft.Storage, nodes),
		diskDirs:          make(map[uint64]string, nodes),
	}
	for _, id := range peers {
		if err := bc.startNode(id, seed+int64(id)*100); err != nil {
			bc.Close()
			return nil, err
		}
	}
	return bc, nil
}

func (bc *benchCluster) startNode(id uint64, nodeSeed int64) error {
	var st raft.Storage
	elecMin := 80 * time.Millisecond
	elecMax := 160 * time.Millisecond
	hb := 25 * time.Millisecond

	if bc.useDisk {
		dir := filepath.Join(bc.baseDir, fmt.Sprintf("node-%d", id))
		bc.diskDirs[id] = dir
		ds, err := storage.OpenDisk(dir)
		if err != nil {
			return err
		}
		st = ds
		elecMin = 200 * time.Millisecond
		elecMax = 400 * time.Millisecond
		hb = 45 * time.Millisecond
	} else {
		bc.mu.Lock()
		existing := bc.stores[id]
		bc.mu.Unlock()
		if existing != nil {
			st = existing
		} else {
			st = storage.NewMemStorage()
		}
	}

	applyCh := make(chan raft.ApplyMsg, 512)
	node, err := raft.NewNode(raft.Config{
		ID:                 id,
		Peers:              bc.peers,
		ElectionTimeoutMin: elecMin,
		ElectionTimeoutMax: elecMax,
		HeartbeatInterval:  hb,
		Seed:               nodeSeed,
		Storage:            st,
		ApplyCh:            applyCh,
	})
	if err != nil {
		return err
	}
	tr := bc.net.Register(id, node)
	node.SetTransport(tr)
	srv := kv.NewServerWithOptions(node, applyCh, kv.ServerOptions{
		SnapshotThreshold: bc.snapshotThreshold,
	})

	bc.mu.Lock()
	bc.stores[id] = st
	bc.servers[id] = srv
	bc.mu.Unlock()

	node.Start()
	return nil
}

func (bc *benchCluster) Call(ctx context.Context, nodeID uint64, req kv.ClientRequest) (kv.ClientReply, error) {
	bc.mu.Lock()
	srv := bc.servers[nodeID]
	bc.mu.Unlock()
	if srv == nil {
		return kv.ClientReply{}, errors.New("kvbench: node down")
	}
	return srv.Handle(ctx, req), nil
}

func (bc *benchCluster) crashNode(id uint64) {
	bc.net.CrashNode(id)
	bc.mu.Lock()
	srv := bc.servers[id]
	bc.servers[id] = nil
	var st raft.Storage
	if bc.useDisk {
		st = bc.stores[id]
		bc.stores[id] = nil
	}
	bc.mu.Unlock()

	if srv != nil {
		srv.Node().Stop()
		srv.Stop()
	}
	if st != nil {
		_ = st.Close()
	}
}

func (bc *benchCluster) waitLeader(timeout time.Duration) (uint64, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		bc.mu.Lock()
		for _, id := range bc.peers {
			if s := bc.servers[id]; s != nil {
				if _, ok := s.Node().State(); ok {
					bc.mu.Unlock()
					return id, nil
				}
			}
		}
		bc.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
	return 0, errors.New("timed out waiting for leader")
}

func (bc *benchCluster) walBytes(id uint64) int64 {
	bc.mu.Lock()
	st := bc.stores[id]
	bc.mu.Unlock()
	if ds, ok := st.(*storage.DiskStorage); ok {
		return ds.WALSizeBytes()
	}
	return 0
}

func (bc *benchCluster) Close() {
	bc.mu.Lock()
	srvs := make([]*kv.Server, 0, len(bc.servers))
	sts := make([]raft.Storage, 0, len(bc.stores))
	for id, s := range bc.servers {
		if s != nil {
			srvs = append(srvs, s)
			bc.servers[id] = nil
		}
	}
	for id, st := range bc.stores {
		if st != nil {
			sts = append(sts, st)
			bc.stores[id] = nil
		}
	}
	bc.mu.Unlock()

	for _, s := range srvs {
		s.Node().Stop()
		s.Stop()
	}
	for _, st := range sts {
		_ = st.Close()
	}
	if bc.baseDir != "" {
		_ = os.RemoveAll(bc.baseDir)
	}
}

func percentileMs(latencies []time.Duration, pct float64) float64 {
	if len(latencies) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), latencies...)
	slices.Sort(sorted)
	idx := int(float64(len(sorted)-1) * pct)
	return float64(sorted[idx].Microseconds()) / 1000.0
}

func runThroughputBench(name string, nodes, clients int, useDisk bool, dur time.Duration, valueBytes int) (benchRow, error) {
	storageName := "mem"
	if useDisk {
		storageName = "disk-fsync"
	}

	bc, err := newBenchCluster(nodes, 1000+int64(nodes)*10+int64(clients), useDisk, 0)
	if err != nil {
		return benchRow{}, err
	}
	defer bc.Close()

	if _, err := bc.waitLeader(5 * time.Second); err != nil {
		return benchRow{}, err
	}

	val := strings.Repeat("v", valueBytes)

	// Warm up one operation so leader is discovered.
	warmClient, _ := client.New(client.Config{ClientID: 999, Peers: bc.peers, Endpoint: bc, Seed: 999})
	warmCtx, warmCancel := context.WithTimeout(context.Background(), 3*time.Second)
	_ = warmClient.Put(warmCtx, "warmup", val)
	warmCancel()

	ctx, cancel := context.WithTimeout(context.Background(), dur)
	defer cancel()

	var (
		mu        sync.Mutex
		latencies []time.Duration
		wg        sync.WaitGroup
	)

	start := time.Now()
	for i := 0; i < clients; i++ {
		cid := uint64(i + 1)
		cli, err := client.New(client.Config{
			ClientID: cid,
			Peers:    bc.peers,
			Endpoint: bc,
			Seed:     int64(cid * 37),
		})
		if err != nil {
			return benchRow{}, err
		}
		wg.Add(1)
		go func(id uint64, cl *client.Client) {
			defer wg.Done()
			var local []time.Duration
			opNum := 0
			for ctx.Err() == nil {
				opNum++
				key := fmt.Sprintf("k-%d-%d", id, opNum%64)
				opStart := time.Now()
				var opErr error
				if opNum%5 == 0 {
					_, _, opErr = cl.Get(ctx, key)
				} else {
					opErr = cl.Put(ctx, key, val)
				}
				if opErr == nil {
					local = append(local, time.Since(opStart))
				}
			}
			mu.Lock()
			latencies = append(latencies, local...)
			mu.Unlock()
		}(cid, cli)
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()

	ops := len(latencies)
	tput := float64(ops) / elapsed
	return benchRow{
		Benchmark:        name,
		Nodes:            nodes,
		Clients:          clients,
		Storage:          storageName,
		OpsTotal:         ops,
		DurationSec:      elapsed,
		ThroughputOpsSec: tput,
		P50Ms:            percentileMs(latencies, 0.50),
		P99Ms:            percentileMs(latencies, 0.99),
	}, nil
}

func runFailoverBench(nodes int, useDisk bool, trials int) (benchRow, error) {
	storageName := "mem"
	if useDisk {
		storageName = "disk-fsync"
	}
	var samples []time.Duration
	for t := 0; t < trials; t++ {
		bc, err := newBenchCluster(nodes, int64(2000+t), useDisk, 0)
		if err != nil {
			return benchRow{}, err
		}
		lid, err := bc.waitLeader(5 * time.Second)
		if err != nil {
			bc.Close()
			return benchRow{}, err
		}
		cli, _ := client.New(client.Config{ClientID: 1, Peers: bc.peers, Endpoint: bc, Seed: int64(t + 1)})
		initCtx, initCancel := context.WithTimeout(context.Background(), 3*time.Second)
		if err := cli.Put(initCtx, "k", "before"); err != nil {
			initCancel()
			bc.Close()
			return benchRow{}, err
		}
		initCancel()

		// Kill active leader and measure time until next Put commits on the new leader.
		start := time.Now()
		bc.crashNode(lid)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = cli.Put(ctx, "k", "after")
		elapsed := time.Since(start)
		cancel()
		bc.Close()
		if err != nil {
			return benchRow{}, fmt.Errorf("failover trial %d failed: %w", t, err)
		}
		samples = append(samples, elapsed)
	}

	return benchRow{
		Benchmark:  "leader_failover",
		Nodes:      nodes,
		Clients:    1,
		Storage:    storageName,
		OpsTotal:   trials,
		FailoverMs: percentileMs(samples, 0.50),
	}, nil
}

func runRecoveryBench(nodes int, writes int, valueBytes int, trials int) (benchRow, error) {
	val := strings.Repeat("r", valueBytes)
	var samples []time.Duration

	for t := 0; t < trials; t++ {
		bc, err := newBenchCluster(nodes, int64(3000+t), true, 100)
		if err != nil {
			return benchRow{}, err
		}
		lid, err := bc.waitLeader(5 * time.Second)
		if err != nil {
			bc.Close()
			return benchRow{}, err
		}
		var follower uint64
		for _, id := range bc.peers {
			if id != lid {
				follower = id
				break
			}
		}

		cli, _ := client.New(client.Config{ClientID: 1, Peers: bc.peers, Endpoint: bc, Seed: int64(t + 10)})
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		for i := 0; i < writes; i++ {
			if err := cli.Put(ctx, fmt.Sprintf("rk-%d", i%32), val); err != nil {
				cancel()
				bc.Close()
				return benchRow{}, err
			}
		}
		cancel()

		// Crash follower, then measure DiskStorage reopen + Raft catch-up to leader commitIndex.
		bc.crashNode(follower)
		targetCommit := bc.servers[lid].Node().DebugSnapshot().CommitIndex

		start := time.Now()
		if err := bc.startNode(follower, int64(3500+t)); err != nil {
			bc.Close()
			return benchRow{}, err
		}
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if bc.servers[follower].Node().DebugSnapshot().LastApplied >= targetCommit {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		elapsed := time.Since(start)
		bc.Close()
		samples = append(samples, elapsed)
	}

	return benchRow{
		Benchmark:  "restart_recovery",
		Nodes:      nodes,
		Clients:    1,
		Storage:    "disk-fsync",
		OpsTotal:   writes,
		RecoveryMs: percentileMs(samples, 0.50),
	}, nil
}

func runCompactionBench(nodes int, writes int, valueBytes int) (benchRow, error) {
	val := strings.Repeat("c", valueBytes)

	measureWAL := func(threshold int) (int64, error) {
		bc, err := newBenchCluster(nodes, 4000+int64(threshold), true, threshold)
		if err != nil {
			return 0, err
		}
		defer bc.Close()

		lid, err := bc.waitLeader(5 * time.Second)
		if err != nil {
			return 0, err
		}
		cli, _ := client.New(client.Config{ClientID: 1, Peers: bc.peers, Endpoint: bc, Seed: 4001})
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		for i := 0; i < writes; i++ {
			if err := cli.Put(ctx, fmt.Sprintf("ck-%d", i%16), val); err != nil {
				return 0, err
			}
		}
		return bc.walBytes(lid), nil
	}

	noSnapBytes, err := measureWAL(0)
	if err != nil {
		return benchRow{}, err
	}
	withSnapBytes, err := measureWAL(100)
	if err != nil {
		return benchRow{}, err
	}

	return benchRow{
		Benchmark:        "log_compaction",
		Nodes:            nodes,
		Clients:          1,
		Storage:          "disk-fsync",
		OpsTotal:         writes,
		LogBytesNoSnap:   noSnapBytes,
		LogBytesWithSnap: withSnapBytes,
	}, nil
}

func gitSHA() string {
	out, err := exec.Command("git", "rev-parse", "--short", "HEAD").Output()
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(out))
}

func main() {
	outPath := flag.String("out", "bench/results/latest.csv", "CSV output path")
	dur := flag.Duration("duration", 2*time.Second, "duration per throughput benchmark")
	valueBytes := flag.Int("value-bytes", 256, "value payload size in bytes")
	flag.Parse()

	fmt.Printf("Running kvbench (duration=%v, value_bytes=%d, go=%s, %s/%s, cpus=%d)\n",
		*dur, *valueBytes, runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU())

	var rows []benchRow

	steps := []struct {
		label string
		fn    func() (benchRow, error)
	}{
		{"throughput 3-node mem (16 clients)", func() (benchRow, error) {
			return runThroughputBench("throughput_3n_mem_16c", 3, 16, false, *dur, *valueBytes)
		}},
		{"throughput 3-node disk-fsync (1 client)", func() (benchRow, error) {
			return runThroughputBench("throughput_3n_disk_1c", 3, 1, true, *dur, *valueBytes)
		}},
		{"throughput 3-node disk-fsync (16 clients)", func() (benchRow, error) {
			return runThroughputBench("throughput_3n_disk_16c", 3, 16, true, *dur, *valueBytes)
		}},
		{"throughput 5-node disk-fsync (16 clients)", func() (benchRow, error) {
			return runThroughputBench("throughput_5n_disk_16c", 5, 16, true, *dur, *valueBytes)
		}},
		{"leader failover 3-node disk-fsync", func() (benchRow, error) {
			return runFailoverBench(3, true, 5)
		}},
		{"restart recovery 3-node disk-fsync (200 writes)", func() (benchRow, error) {
			return runRecoveryBench(3, 200, *valueBytes, 3)
		}},
		{"log compaction 3-node disk-fsync (500 writes)", func() (benchRow, error) {
			return runCompactionBench(3, 500, *valueBytes)
		}},
	}

	for _, st := range steps {
		fmt.Printf("  -> %s ... ", st.label)
		row, err := st.fn()
		if err != nil {
			fmt.Fprintf(os.Stderr, "FAILED: %v\n", err)
			os.Exit(1)
		}
		rows = append(rows, row)
		fmt.Printf("done\n")
	}

	if err := os.MkdirAll(filepath.Dir(*outPath), 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "mkdir failed: %v\n", err)
		os.Exit(1)
	}
	f, err := os.Create(*outPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "create %s failed: %v\n", *outPath, err)
		os.Exit(1)
	}
	defer f.Close()

	// Write §8.5 metadata header lines.
	fmt.Fprintf(f, "# date=%s\n", time.Now().UTC().Format(time.RFC3339))
	fmt.Fprintf(f, "# git_sha=%s\n", gitSHA())
	fmt.Fprintf(f, "# go_version=%s\n", runtime.Version())
	fmt.Fprintf(f, "# os_arch=%s/%s\n", runtime.GOOS, runtime.GOARCH)
	fmt.Fprintf(f, "# cpus=%d\n", runtime.NumCPU())
	fmt.Fprintf(f, "# value_bytes=%d\n", *valueBytes)

	w := csv.NewWriter(f)
	_ = w.Write([]string{
		"benchmark", "nodes", "clients", "storage", "ops_total", "duration_sec",
		"throughput_ops_s", "p50_ms", "p99_ms", "failover_ms", "recovery_ms",
		"log_bytes_no_snap", "log_bytes_with_snap",
	})
	for _, r := range rows {
		_ = w.Write([]string{
			r.Benchmark,
			fmt.Sprintf("%d", r.Nodes),
			fmt.Sprintf("%d", r.Clients),
			r.Storage,
			fmt.Sprintf("%d", r.OpsTotal),
			fmt.Sprintf("%.3f", r.DurationSec),
			fmt.Sprintf("%.1f", r.ThroughputOpsSec),
			fmt.Sprintf("%.3f", r.P50Ms),
			fmt.Sprintf("%.3f", r.P99Ms),
			fmt.Sprintf("%.2f", r.FailoverMs),
			fmt.Sprintf("%.2f", r.RecoveryMs),
			fmt.Sprintf("%d", r.LogBytesNoSnap),
			fmt.Sprintf("%d", r.LogBytesWithSnap),
		})
	}
	w.Flush()
	if err := w.Error(); err != nil {
		fmt.Fprintf(os.Stderr, "csv write failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("Wrote benchmark results to %s\n", *outPath)
}
