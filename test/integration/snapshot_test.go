package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/kv"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/simnet"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/storage"
)

func TestInstallSnapshotLaggingFollowerMultiChunkAndDedup(t *testing.T) {
	peers := []uint64{1, 2, 3}
	net := simnet.New(1401)
	baseDir := t.TempDir()
	sc := raft.NewSafetyChecker()

	stores := make(map[uint64]*storage.DiskStorage, 3)
	servers := make(map[uint64]*kv.Server, 3)

	for _, id := range peers {
		ds, err := storage.OpenDisk(filepath.Join(baseDir, fmt.Sprintf("node-%d", id)))
		if err != nil {
			t.Fatalf("OpenDisk(%d) failed: %v", id, err)
		}
		stores[id] = ds
		applyCh := make(chan raft.ApplyMsg, 256)
		node, err := raft.NewNode(raft.Config{
			ID:                 id,
			Peers:              peers,
			ElectionTimeoutMin: 200 * time.Millisecond,
			ElectionTimeoutMax: 400 * time.Millisecond,
			HeartbeatInterval:  45 * time.Millisecond,
			Seed:               1401 + int64(id)*100,
			Storage:            ds,
			ApplyCh:            applyCh,
		})
		if err != nil {
			t.Fatalf("NewNode(%d) failed: %v", id, err)
		}
		tr := net.Register(id, node)
		node.SetTransport(tr)
		servers[id] = kv.NewServerWithOptions(node, applyCh, kv.ServerOptions{SnapshotThreshold: 10})
		node.Start()
	}

	t.Cleanup(func() {
		for _, id := range peers {
			if s := servers[id]; s != nil {
				net.CrashNode(id)
				s.Node().Stop()
				s.Stop()
			}
			if st := stores[id]; st != nil {
				_ = st.Close()
			}
		}
	})

	waitLeader := func() uint64 {
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			for _, id := range peers {
				if _, ok := servers[id].Node().State(); ok {
					return id
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatal("timed out waiting for leader")
		return 0
	}

	doReq := func(req kv.ClientRequest) kv.ClientReply {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			lid := waitLeader()
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			rep := servers[lid].Handle(ctx, req)
			cancel()
			if rep.Err == kv.OK {
				return rep
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timed out executing %+v", req)
		return kv.ClientReply{}
	}

	leaderID := waitLeader()
	var lagging uint64
	for _, id := range peers {
		if id != leaderID {
			lagging = id
			break
		}
	}

	// Isolate lagging follower BEFORE writing > 80 KiB across 25 keys (forces multi-chunk
	// InstallSnapshot > 64 KiB and multiple snapshot compactions on the majority).
	net.Isolate(lagging)

	doReq(kv.ClientRequest{Op: kv.OpPut, Key: "dedup-key", Value: "old", ClientID: 5, SeqNum: 1})
	doReq(kv.ClientRequest{Op: kv.OpPut, Key: "dedup-key", Value: "new", ClientID: 6, SeqNum: 1})

	bigVal := strings.Repeat("Z", 4096) // 25 * 4 KiB = ~100 KiB > 64 KiB chunk size
	for i := 1; i <= 25; i++ {
		doReq(kv.ClientRequest{
			Op:       kv.OpPut,
			Key:      fmt.Sprintf("big-%d", i),
			Value:    fmt.Sprintf("%d-%s", i, bigVal),
			ClientID: 7,
			SeqNum:   uint64(i),
		})
	}

	leaderSnapIdx, _ := servers[waitLeader()].Node().SnapshotMeta()
	if leaderSnapIdx < 20 {
		t.Fatalf("expected leader to have compacted past index 20, got %d", leaderSnapIdx)
	}

	// Heal lagging follower and wait for it to receive InstallSnapshot and catch up.
	net.Heal()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		snapIdx, _ := servers[lagging].Node().SnapshotMeta()
		if snapIdx >= leaderSnapIdx {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	lagSnapIdx, _ := servers[lagging].Node().SnapshotMeta()
	if lagSnapIdx < leaderSnapIdx {
		t.Fatalf("lagging follower did not install snapshot: got %d, want >= %d", lagSnapIdx, leaderSnapIdx)
	}

	// Check all 5 Raft safety invariants across the converged cluster.
	snaps := make([]raft.NodeSnapshot, 0, len(peers))
	for _, id := range peers {
		snaps = append(snaps, servers[id].Node().DebugSnapshot())
	}
	if err := sc.CheckCluster(snaps); err != nil {
		t.Fatalf("safety check failed after InstallSnapshot: %v", err)
	}

	// Now isolate the old leader so the previously lagging follower participates in a new quorum
	// and verify both data and dedup table survived InstallSnapshot!
	oldLeader := waitLeader()
	if oldLeader != lagging {
		net.CrashNode(oldLeader)
		servers[oldLeader].Node().Stop()
		servers[oldLeader].Stop()
		servers[oldLeader] = nil
	}

	// Wait for a surviving leader (among remaining 2 nodes, which includes lagging).
	waitSurvivingLeader := func() uint64 {
		d := time.Now().Add(4 * time.Second)
		for time.Now().Before(d) {
			for _, id := range peers {
				if s := servers[id]; s != nil {
					if _, ok := s.Node().State(); ok {
						return id
					}
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatal("timed out waiting for surviving leader")
		return 0
	}

	surviveReq := func(req kv.ClientRequest) kv.ClientReply {
		d := time.Now().Add(4 * time.Second)
		for time.Now().Before(d) {
			lid := waitSurvivingLeader()
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			rep := servers[lid].Handle(ctx, req)
			cancel()
			if rep.Err == kv.OK {
				return rep
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timed out on surviving cluster for %+v", req)
		return kv.ClientReply{}
	}

	// Verify big-25 is readable and duplicate Client 5 Put(SeqNum=1) is still deduplicated.
	rep := surviveReq(kv.ClientRequest{Op: kv.OpGet, Key: "big-25", ClientID: 99, SeqNum: 1})
	if !rep.Found || !strings.HasPrefix(rep.Value, "25-ZZZ") {
		t.Fatalf("Get(big-25) on surviving quorum = (%v, len=%d), want found '25-ZZZ...'", rep.Found, len(rep.Value))
	}

	surviveReq(kv.ClientRequest{Op: kv.OpPut, Key: "dedup-key", Value: "old", ClientID: 5, SeqNum: 1})
	rep = surviveReq(kv.ClientRequest{Op: kv.OpGet, Key: "dedup-key", ClientID: 99, SeqNum: 2})
	if !rep.Found || rep.Value != "new" {
		t.Fatalf("dedup-key after InstallSnapshot + failover = %q, want 'new'", rep.Value)
	}
}
