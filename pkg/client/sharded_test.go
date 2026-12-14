package client

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestShardedClientKeyRangeRoutingAndIsolatedFailover(t *testing.T) {
	// Create 4 independent 3-node Raft groups partitioned by key range:
	// ["", "g"), ["g", "n"), ["n", "t"), ["t", +inf).
	splits := []string{"", "g", "n", "t"}
	groups := make([]ShardGroup, len(splits))
	crashes := make([]func(uint64), len(splits))
	endpoints := make([]*localClusterEndpoint, len(splits))

	for i, startKey := range splits {
		_, ep, peers, crash := startLocalKVCluster(t, 3, int64(2100+i*100))
		cli, err := New(Config{
			ClientID: uint64(i + 1),
			Peers:    peers,
			Endpoint: ep,
			Seed:     int64(2100 + i),
		})
		if err != nil {
			t.Fatalf("shard %d client.New failed: %v", i, err)
		}
		groups[i] = ShardGroup{StartKey: startKey, Client: cli}
		crashes[i] = crash
		endpoints[i] = ep
	}

	sc, err := NewSharded(groups)
	if err != nil {
		t.Fatalf("NewSharded failed: %v", err)
	}

	// Verify deterministic range assignment.
	if sc.ShardForKey("apple") != 0 || sc.ShardForKey("mango") != 1 || sc.ShardForKey("orange") != 2 || sc.ShardForKey("zebra") != 3 {
		t.Fatalf("unexpected shard routing: apple=%d mango=%d orange=%d zebra=%d",
			sc.ShardForKey("apple"), sc.ShardForKey("mango"), sc.ShardForKey("orange"), sc.ShardForKey("zebra"))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	keys := []string{"apple", "mango", "orange", "zebra"}
	for _, k := range keys {
		if err := sc.Put(ctx, k, "val-"+k); err != nil {
			t.Fatalf("Put(%s) failed: %v", k, err)
		}
	}

	// Crash shard 0's leader; all shards (including shard 0 after failover) remain linearizable.
	if lid := findLeaderID(endpoints[0]); lid != 0 {
		crashes[0](lid)
	}

	for _, k := range keys {
		got, found, err := sc.Get(ctx, k)
		if err != nil || !found || got != "val-"+k {
			t.Fatalf("Get(%s) = (%q, %v, %v), want 'val-%s'", k, got, found, err, k)
		}
	}

	if err := sc.Delete(ctx, "mango"); err != nil {
		t.Fatalf("Delete(mango) failed: %v", err)
	}
	if _, found, err := sc.Get(ctx, "mango"); err != nil || found {
		t.Fatalf("Get(mango) after Delete = (found=%v, err=%v), want (false, nil)", found, err)
	}
}

func TestMultiRaftThroughputScaling1_2_4Shards(t *testing.T) {
	measure := func(numShards int) float64 {
		groups := make([]ShardGroup, numShards)
		for i := 0; i < numShards; i++ {
			_, ep, peers, _ := startLocalKVCluster(t, 3, int64(2200+numShards*100+i*10))
			cli, err := New(Config{
				ClientID: uint64(i + 1),
				Peers:    peers,
				Endpoint: ep,
				Seed:     int64(2200 + i),
			})
			if err != nil {
				t.Fatalf("client.New failed: %v", err)
			}
			groups[i] = ShardGroup{Client: cli} // FNV-1a hash routing
		}
		sc, err := NewSharded(groups)
		if err != nil {
			t.Fatalf("NewSharded failed: %v", err)
		}

		// Warm up all shards.
		warmCtx, warmCancel := context.WithTimeout(context.Background(), 3*time.Second)
		for i := 0; i < numShards*4; i++ {
			_ = sc.Put(warmCtx, fmt.Sprintf("warm-%d", i), "x")
		}
		warmCancel()

		const dur = 400 * time.Millisecond
		ctx, cancel := context.WithTimeout(context.Background(), dur)
		defer cancel()

		var ops atomic.Int64
		var wg sync.WaitGroup
		const workers = 8
		start := time.Now()
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(wid int) {
				defer wg.Done()
				i := 0
				for ctx.Err() == nil {
					i++
					key := fmt.Sprintf("w%d-k%d", wid, i%64)
					if err := sc.Put(ctx, key, "payload"); err == nil {
						ops.Add(1)
					}
				}
			}(w)
		}
		wg.Wait()
		return float64(ops.Load()) / time.Since(start).Seconds()
	}

	t1 := measure(1)
	t2 := measure(2)
	t4 := measure(4)
	t.Logf("Multi-Raft throughput (8 workers, 3-node mem groups): 1 shard = %.1f ops/s | 2 shards = %.1f ops/s | 4 shards = %.1f ops/s", t1, t2, t4)
	if t1 <= 0 || t2 <= 0 || t4 <= 0 {
		t.Fatalf("expected positive throughput across all shard counts, got %.1f, %.1f, %.1f", t1, t2, t4)
	}
}
