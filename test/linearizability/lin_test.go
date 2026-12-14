package linearizability

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/kv"
	"github.com/sharibmasum/DistributedKeyValueStore/test/chaos"
)

var (
	seedFlag     = flag.Int64("seed", 1, "base PRNG seed for linearizability chaos runs (0 = random)")
	linItersFlag = flag.Int("lin-iters", 5, "number of seeded linearizability chaos iterations")
)

func TestPorcupineDetectsNonLinearizableHistory(t *testing.T) {
	// Client 1 writes k="v1" [0, 10], then Client 2 writes k="v2" [15, 25],
	// then Client 1 reads stale "v1" [30, 40] — must fail linearizability!
	ops := []porcupine.Operation{
		{ClientId: 1, Input: kvInput{Op: kv.OpPut, Key: "k", Value: "v1"}, Call: 0, Output: kvOutput{}, Return: 10},
		{ClientId: 2, Input: kvInput{Op: kv.OpPut, Key: "k", Value: "v2"}, Call: 15, Output: kvOutput{}, Return: 25},
		{ClientId: 1, Input: kvInput{Op: kv.OpGet, Key: "k"}, Call: 30, Output: kvOutput{Value: "v1", Found: true}, Return: 40},
	}

	res, _ := porcupine.CheckOperationsVerbose(kvModel, ops, 5*time.Second)
	if res != porcupine.Illegal {
		t.Fatalf("expected porcupine.Illegal for stale-read history, got %v", res)
	}
}

func TestLinearizabilityUnderChaos(t *testing.T) {
	baseSeed := *seedFlag
	if baseSeed == 0 {
		baseSeed = time.Now().UnixNano()
	}
	iters := *linItersFlag
	if testing.Short() && iters > 2 {
		iters = 2
	}

	totalOps := 0
	for i := 0; i < iters; i++ {
		seed := baseSeed + int64(i)
		rec := NewRecorder()

		_, err := chaos.Run(chaos.Config{
			Seed:              seed,
			Nodes:             5,
			Clients:           4,
			Keys:              4,
			Duration:          450 * time.Millisecond,
			FaultInterval:     70 * time.Millisecond,
			SnapshotThreshold: 12,
			Hook:              rec,
		})
		if err != nil {
			t.Fatalf("seed=%d chaos run failed (replay: go test -race -v ./test/linearizability -run TestLinearizabilityUnderChaos -seed=%d -lin-iters=1): %v", seed, seed, err)
		}

		ops := rec.Operations()
		totalOps += len(ops)

		res, info := porcupine.CheckOperationsVerbose(kvModel, ops, 10*time.Second)
		if res != porcupine.Ok {
			outDir := filepath.Join("..", "..", "artifacts")
			_ = os.MkdirAll(outDir, 0o755)
			outFile := filepath.Join(outDir, fmt.Sprintf("lin_fail_%d.html", seed))
			_ = porcupine.VisualizePath(kvModel, info, outFile)
			t.Fatalf("seed=%d linearizability check returned %v (HTML timeline written to %s; replay: go test -race -v ./test/linearizability -run TestLinearizabilityUnderChaos -seed=%d -lin-iters=1)", seed, res, outFile, seed)
		}
	}

	t.Logf("Porcupine verified %d total operations across %d seeded chaos runs (baseSeed=%d) as 100%% linearizable", totalOps, iters, baseSeed)
}
