package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/kv"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/simnet"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/storage"
)

func TestDynamicMembershipExpand3To5AndShrinkTo3(t *testing.T) {
	initialPeers := []uint64{1, 2, 3}
	net := simnet.New(2001)
	sc := raft.NewSafetyChecker()

	servers := make(map[uint64]*kv.Server)
	stores := make(map[uint64]*storage.MemStorage)

	startMember := func(id uint64, peers []uint64) {
		st := storage.NewMemStorage()
		stores[id] = st
		applyCh := make(chan raft.ApplyMsg, 256)
		node, err := raft.NewNode(raft.Config{
			ID:                 id,
			Peers:              peers,
			ElectionTimeoutMin: 60 * time.Millisecond,
			ElectionTimeoutMax: 120 * time.Millisecond,
			HeartbeatInterval:  20 * time.Millisecond,
			Seed:               2001 + int64(id)*100,
			Storage:            st,
			ApplyCh:            applyCh,
		})
		if err != nil {
			t.Fatalf("NewNode(%d) failed: %v", id, err)
		}
		tr := net.Register(id, node)
		node.SetTransport(tr)
		srv := kv.NewServer(node, applyCh)
		servers[id] = srv
		node.Start()
	}

	t.Cleanup(func() {
		for id, s := range servers {
			if s != nil {
				net.CrashNode(id)
				s.Node().Stop()
				s.Stop()
			}
		}
	})

	for _, id := range initialPeers {
		startMember(id, initialPeers)
	}

	waitLeader := func(candidates []uint64) uint64 {
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			for _, id := range candidates {
				if s := servers[id]; s != nil {
					if _, ok := s.Node().State(); ok {
						return id
					}
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for leader among %v", candidates)
		return 0
	}

	doKV := func(candidates []uint64, req kv.ClientRequest) kv.ClientReply {
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			lid := waitLeader(candidates)
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			rep := servers[lid].Handle(ctx, req)
			cancel()
			if rep.Err == kv.OK {
				return rep
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatalf("timed out executing %+v", req)
		return kv.ClientReply{}
	}

	waitCommitted := func(leaderID uint64, idx uint64) {
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if s := servers[leaderID]; s != nil && s.Node().DebugSnapshot().CommitIndex >= idx {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for config index %d to commit on leader %d", idx, leaderID)
	}

	checkSafety := func(ids []uint64) {
		var snaps []raft.NodeSnapshot
		for _, id := range ids {
			if s := servers[id]; s != nil {
				snaps = append(snaps, s.Node().DebugSnapshot())
			}
		}
		if err := sc.CheckCluster(snaps); err != nil {
			t.Fatalf("safety violation: %v", err)
		}
	}

	// 1. Write baseline data on 3-node cluster.
	for i := 1; i <= 5; i++ {
		doKV(initialPeers, kv.ClientRequest{
			Op: kv.OpPut, Key: fmt.Sprintf("k%d", i), Value: fmt.Sprintf("v%d", i),
			ClientID: 1, SeqNum: uint64(i),
		})
	}

	// 2. Dynamically expand 3 -> 4 -> 5 nodes (one server at a time per Raft §6).
	startMember(4, []uint64{1, 2, 3, 4})
	lid := waitLeader(initialPeers)
	cfgIdx, _, err := servers[lid].Node().AddServer(4)
	if err != nil {
		t.Fatalf("AddServer(4) failed: %v", err)
	}
	waitCommitted(lid, cfgIdx)

	startMember(5, []uint64{1, 2, 3, 4, 5})
	lid = waitLeader([]uint64{1, 2, 3, 4})
	cfgIdx, _, err = servers[lid].Node().AddServer(5)
	if err != nil {
		t.Fatalf("AddServer(5) failed: %v", err)
	}
	waitCommitted(lid, cfgIdx)

	fivePeers := []uint64{1, 2, 3, 4, 5}
	checkSafety(fivePeers)

	// Verify leader now sees all 5 voting members.
	if got := len(servers[lid].Node().Peers()); got != 5 {
		t.Fatalf("leader peer count after expansion = %d, want 5", got)
	}

	// 3. Write more keys on the 5-node cluster, then shrink 5 -> 4 -> 3 by removing nodes 1 and 2.
	doKV(fivePeers, kv.ClientRequest{Op: kv.OpPut, Key: "expanded", Value: "yes", ClientID: 2, SeqNum: 1})

	for _, removeID := range []uint64{1, 2} {
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			lid = waitLeader(fivePeers)
			idx, _, err := servers[lid].Node().RemoveServer(removeID)
			if err != nil {
				time.Sleep(20 * time.Millisecond)
				continue
			}
			// Wait until removal commits on a surviving node (note: lid may step down if lid == removeID).
			waitUntil := time.Now().Add(2 * time.Second)
			committed := false
			for time.Now().Before(waitUntil) {
				for _, cid := range []uint64{3, 4, 5} {
					if servers[cid].Node().DebugSnapshot().CommitIndex >= idx {
						committed = true
						break
					}
				}
				if committed {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if committed {
				break
			}
		}
		// Shut down removed node.
		net.CrashNode(removeID)
		servers[removeID].Node().Stop()
		servers[removeID].Stop()
		servers[removeID] = nil
	}

	// 4. Surviving 3-node cluster {3, 4, 5} must continue serving reads and writes cleanly.
	shrunkPeers := []uint64{3, 4, 5}
	rep := doKV(shrunkPeers, kv.ClientRequest{Op: kv.OpGet, Key: "expanded", ClientID: 3, SeqNum: 1})
	if !rep.Found || rep.Value != "yes" {
		t.Fatalf("Get(expanded) on shrunk cluster {3,4,5} = %+v, want 'yes'", rep)
	}
	doKV(shrunkPeers, kv.ClientRequest{Op: kv.OpPut, Key: "shrunk", Value: "ok", ClientID: 3, SeqNum: 2})
	rep = doKV(shrunkPeers, kv.ClientRequest{Op: kv.OpGet, Key: "shrunk", ClientID: 3, SeqNum: 3})
	if !rep.Found || rep.Value != "ok" {
		t.Fatalf("Get(shrunk) on shrunk cluster {3,4,5} = %+v, want 'ok'", rep)
	}
	checkSafety(shrunkPeers)
}
