package kv

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/simnet"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/storage"
)

type kvCluster struct {
	t       *testing.T
	peers   []uint64
	net     *simnet.Network
	servers map[uint64]*Server
	stores  map[uint64]*storage.MemStorage
}

func newKVCluster(t *testing.T, count int, seed int64) *kvCluster {
	t.Helper()
	peers := make([]uint64, count)
	for i := 0; i < count; i++ {
		peers[i] = uint64(i + 1)
	}
	kc := &kvCluster{
		t:       t,
		peers:   peers,
		net:     simnet.New(seed),
		servers: make(map[uint64]*Server, count),
		stores:  make(map[uint64]*storage.MemStorage, count),
	}
	for _, id := range peers {
		kc.stores[id] = storage.NewMemStorage()
		kc.startNode(id, seed+int64(id)*100)
	}
	t.Cleanup(func() {
		for _, id := range peers {
			if s := kc.servers[id]; s != nil {
				s.Node().Stop()
				s.Stop()
			}
		}
	})
	return kc
}

func (kc *kvCluster) startNode(id uint64, nodeSeed int64) {
	kc.t.Helper()
	applyCh := make(chan raft.ApplyMsg, 256)
	node, err := raft.NewNode(raft.Config{
		ID:                 id,
		Peers:              kc.peers,
		ElectionTimeoutMin: 60 * time.Millisecond,
		ElectionTimeoutMax: 120 * time.Millisecond,
		HeartbeatInterval:  20 * time.Millisecond,
		Seed:               nodeSeed,
		Storage:            kc.stores[id],
		ApplyCh:            applyCh,
	})
	if err != nil {
		kc.t.Fatalf("NewNode(%d) failed: %v", id, err)
	}
	tr := kc.net.Register(id, node)
	node.SetTransport(tr)
	srv := NewServer(node, applyCh)
	kc.servers[id] = srv
	node.Start()
}

func (kc *kvCluster) crashNode(id uint64) {
	kc.net.CrashNode(id)
	if s := kc.servers[id]; s != nil {
		s.Node().Stop()
		s.Stop()
		kc.servers[id] = nil
	}
}

func (kc *kvCluster) waitLeader(timeout time.Duration) uint64 {
	kc.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, id := range kc.peers {
			s := kc.servers[id]
			if s == nil {
				continue
			}
			if _, isLeader := s.Node().State(); isLeader {
				return id
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	kc.t.Fatal("timed out waiting for KV cluster leader")
	return 0
}

func TestCommandCodecRoundTrip(t *testing.T) {
	cases := []Command{
		{Op: OpGet, Key: "alpha", ClientID: 1, SeqNum: 1},
		{Op: OpPut, Key: "beta", Value: "hello world", ClientID: 42, SeqNum: 99},
		{Op: OpPut, Key: "empty", Value: "", ClientID: 7, SeqNum: 3},
		{Op: OpDelete, Key: "gamma", ClientID: 9, SeqNum: 10},
	}
	for _, want := range cases {
		raw := EncodeCommand(want)
		got, err := DecodeCommand(raw)
		if err != nil {
			t.Fatalf("DecodeCommand(%+v) failed: %v", want, err)
		}
		if got != want {
			t.Fatalf("DecodeCommand = %+v, want %+v", got, want)
		}
	}

	if _, err := DecodeCommand([]byte{1, 2, 3}); !errors.Is(err, ErrCorruptCommand) {
		t.Fatalf("expected ErrCorruptCommand for short buffer, got %v", err)
	}
}

func TestKVServerPutGetDeleteAndFollowerHint(t *testing.T) {
	kc := newKVCluster(t, 3, 1001)
	leaderID := kc.waitLeader(2 * time.Second)
	leader := kc.servers[leaderID]

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Missing key returns Found=false.
	rep := leader.Handle(ctx, ClientRequest{Op: OpGet, Key: "missing", ClientID: 1, SeqNum: 1})
	if rep.Err != OK || rep.Found {
		t.Fatalf("Get(missing) = %+v, want OK & Found=false", rep)
	}

	// Put and Get.
	rep = leader.Handle(ctx, ClientRequest{Op: OpPut, Key: "k1", Value: "v1", ClientID: 1, SeqNum: 2})
	if rep.Err != OK {
		t.Fatalf("Put(k1=v1) = %+v, want OK", rep)
	}
	rep = leader.Handle(ctx, ClientRequest{Op: OpGet, Key: "k1", ClientID: 1, SeqNum: 3})
	if rep.Err != OK || !rep.Found || rep.Value != "v1" {
		t.Fatalf("Get(k1) = %+v, want OK v1", rep)
	}

	// Overwrite and Delete.
	rep = leader.Handle(ctx, ClientRequest{Op: OpPut, Key: "k1", Value: "v2", ClientID: 1, SeqNum: 4})
	if rep.Err != OK {
		t.Fatalf("Put(k1=v2) = %+v, want OK", rep)
	}
	rep = leader.Handle(ctx, ClientRequest{Op: OpDelete, Key: "k1", ClientID: 1, SeqNum: 5})
	if rep.Err != OK {
		t.Fatalf("Delete(k1) = %+v, want OK", rep)
	}
	rep = leader.Handle(ctx, ClientRequest{Op: OpGet, Key: "k1", ClientID: 1, SeqNum: 6})
	if rep.Err != OK || rep.Found {
		t.Fatalf("Get(k1) after delete = %+v, want OK & Found=false", rep)
	}

	// Follower rejects with ErrNotLeader and provides LeaderHint.
	var followerID uint64
	for _, id := range kc.peers {
		if id != leaderID {
			followerID = id
			break
		}
	}
	rep = kc.servers[followerID].Handle(ctx, ClientRequest{Op: OpGet, Key: "k1", ClientID: 1, SeqNum: 7})
	if rep.Err != ErrNotLeader {
		t.Fatalf("follower Handle err = %v, want ErrNotLeader", rep.Err)
	}
	if rep.LeaderHint != leaderID {
		t.Fatalf("follower LeaderHint = %d, want %d", rep.LeaderHint, leaderID)
	}
}

func TestKVServerLeaderStepDownDuringInFlightProposal(t *testing.T) {
	kc := newKVCluster(t, 3, 1002)
	leaderID := kc.waitLeader(2 * time.Second)
	leader := kc.servers[leaderID]

	// Isolate the leader so its proposal cannot reach a quorum.
	kc.net.Isolate(leaderID)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	// Stale Get on isolated leader MUST NOT return OK (prevents stale reads!).
	rep := leader.Handle(ctx, ClientRequest{Op: OpGet, Key: "k1", ClientID: 1, SeqNum: 1})
	if rep.Err == OK {
		t.Fatalf("isolated leader served stale Get with OK: %+v", rep)
	}
}
