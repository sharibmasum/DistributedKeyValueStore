package chaos

import (
	"flag"
	"testing"
	"time"
)

var (
	seedFlag       = flag.Int64("seed", 1, "base PRNG seed for deterministic chaos replay (0 = random)")
	chaosItersFlag = flag.Int("chaos-iters", 5, "number of seeded chaos iterations to run")
)

func TestChaosFaultInjection(t *testing.T) {
	baseSeed := *seedFlag
	if baseSeed == 0 {
		baseSeed = time.Now().UnixNano()
	}
	iters := *chaosItersFlag
	if testing.Short() && iters > 2 {
		iters = 2
	}

	var totalOps int64
	var totalFaults int
	for i := 0; i < iters; i++ {
		seed := baseSeed + int64(i)
		res, err := Run(Config{
			Seed:              seed,
			Nodes:             5,
			Clients:           4,
			Keys:              4,
			Duration:          450 * time.Millisecond,
			FaultInterval:     70 * time.Millisecond,
			SnapshotThreshold: 12,
		})
		if err != nil {
			t.Fatalf("chaos failed (replay with: go test -race -v ./test/chaos -run TestChaosFaultInjection -seed=%d -chaos-iters=1): %v", seed, err)
		}
		totalOps += res.CompletedOps
		totalFaults += res.FaultsApplied
	}
	t.Logf("passed %d seeded chaos runs (baseSeed=%d): %d completed ops, %d faults injected", iters, baseSeed, totalOps, totalFaults)
}
