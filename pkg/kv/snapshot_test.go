package kv

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/simnet"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/storage"
)

func TestSnapshotCodecRoundTrip(t *testing.T) {
	data := map[string]string{
		"a": "1",
		"b": "hello",
		"c": "",
	}
	dedup := map[uint64]dedupEntry{
		1: {SeqNum: 10, Reply: ClientReply{Err: OK}},
		2: {SeqNum: 4, Reply: ClientReply{Err: OK, Value: "v", Found: true}},
	}

	raw := EncodeSnapshot(data, dedup)
	gotData, gotDedup, err := DecodeSnapshot(raw)
	if err != nil {
		t.Fatalf("DecodeSnapshot failed: %v", err)
	}
	if len(gotData) != len(data) {
		t.Fatalf("len(data) = %d, want %d", len(gotData), len(data))
	}
	for k, v := range data {
		if gotData[k] != v {
			t.Fatalf("data[%q] = %q, want %q", k, gotData[k], v)
		}
	}
	if len(gotDedup) != len(dedup) {
		t.Fatalf("len(dedup) = %d, want %d", len(gotDedup), len(dedup))
	}
	for cid, want := range dedup {
		if gotDedup[cid] != want {
			t.Fatalf("dedup[%d] = %+v, want %+v", cid, gotDedup[cid], want)
		}
	}

	if _, _, err := DecodeSnapshot([]byte{0, 1}); !errors.Is(err, ErrCorruptSnapshot) {
		t.Fatalf("expected ErrCorruptSnapshot for truncated buffer, got %v", err)
	}
}

func TestAutoSnapshotCompactionAndDedupPreservationAcrossRestart(t *testing.T) {
	peers := []uint64{1, 2, 3}
	net := simnet.New(1301)
	baseDir := t.TempDir()

	dirs := make(map[uint64]string, 3)
	stores := make(map[uint64]*storage.DiskStorage, 3)
	servers := make(map[uint64]*Server, 3)

	startNode := func(id uint64, seedOffset int64) {
		dir := filepath.Join(baseDir, fmt.Sprintf("node-%d", id))
		dirs[id] = dir
		ds, err := storage.OpenDisk(dir)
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
			Seed:               1301 + int64(id)*100 + seedOffset,
			Storage:            ds,
			ApplyCh:            applyCh,
		})
		if err != nil {
			t.Fatalf("NewNode(%d) failed: %v", id, err)
		}
		tr := net.Register(id, node)
		node.SetTransport(tr)
		srv := NewServerWithOptions(node, applyCh, ServerOptions{SnapshotThreshold: 10})
		servers[id] = srv
		node.Start()
	}

	stopAll := func() {
		for _, id := range peers {
			if s := servers[id]; s != nil {
				net.CrashNode(id)
				s.Node().Stop()
				s.Stop()
				servers[id] = nil
			}
			if st := stores[id]; st != nil {
				_ = st.Close()
				stores[id] = nil
			}
		}
	}
	t.Cleanup(stopAll)

	for _, id := range peers {
		startNode(id, 0)
	}

	waitLeader := func() uint64 {
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			for _, id := range peers {
				if s := servers[id]; s != nil {
					if _, ok := s.Node().State(); ok {
						return id
					}
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatal("timed out waiting for leader")
		return 0
	}

	doReq := func(req ClientRequest) ClientReply {
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			lid := waitLeader()
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			rep := servers[lid].Handle(ctx, req)
			cancel()
			if rep.Err == OK {
				return rep
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timed out executing %+v", req)
		return ClientReply{}
	}

	// Client 1 writes k0="old", then Client 2 overwrites k0="new", then write 30 more keys
	// so multiple snapshots trigger (threshold=10).
	doReq(ClientRequest{Op: OpPut, Key: "k0", Value: "old", ClientID: 1, SeqNum: 1})
	doReq(ClientRequest{Op: OpPut, Key: "k0", Value: "new", ClientID: 2, SeqNum: 1})
	for i := 1; i <= 30; i++ {
		doReq(ClientRequest{
			Op:       OpPut,
			Key:      fmt.Sprintf("k%d", i),
			Value:    fmt.Sprintf("v%d", i),
			ClientID: 3,
			SeqNum:   uint64(i),
		})
	}

	// Verify log compaction occurred on leader.
	lid := waitLeader()
	snapIdx, _ := servers[lid].Node().SnapshotMeta()
	if snapIdx < 20 {
		t.Fatalf("expected SnapshotMeta index >= 20 after 32 writes (threshold 10), got %d", snapIdx)
	}
	if logLen := servers[lid].Node().LogLength(); logLen > 15 {
		t.Fatalf("expected compacted LogLength <= 15, got %d", logLen)
	}

	// Full cluster reboot from DiskStorage (snapshot.bin + compacted wal.bin).
	stopAll()
	for _, id := range peers {
		startNode(id, 1)
	}

	// Verify keys survived snapshot recovery.
	for _, i := range []int{1, 15, 30} {
		rep := doReq(ClientRequest{Op: OpGet, Key: fmt.Sprintf("k%d", i), ClientID: 9, SeqNum: uint64(i)})
		want := fmt.Sprintf("v%d", i)
		if !rep.Found || rep.Value != want {
			t.Fatalf("after reboot Get(k%d) = (%q, %v), want %q", i, rep.Value, rep.Found, want)
		}
	}

	// Replay Client 1's duplicate (ClientID=1, SeqNum=1, k0="old") after snapshot reboot;
	// dedup table MUST have been preserved in snapshot.bin so k0 stays "new"!
	doReq(ClientRequest{Op: OpPut, Key: "k0", Value: "old", ClientID: 1, SeqNum: 1})
	rep := doReq(ClientRequest{Op: OpGet, Key: "k0", ClientID: 9, SeqNum: 99})
	if !rep.Found || rep.Value != "new" {
		t.Fatalf("dedup table lost across snapshot reboot: k0 = %q, want 'new'", rep.Value)
	}
}
