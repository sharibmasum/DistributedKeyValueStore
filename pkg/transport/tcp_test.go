package transport

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/client"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/kv"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/storage"
)

func TestTCPClusterPutGetDeleteAndLeaderFailover(t *testing.T) {
	peers := []uint64{1, 2, 3}
	baseDir := t.TempDir()

	transports := make(map[uint64]*TCPTransport, 3)
	addrs := make(map[uint64]string, 3)

	// Bind ephemeral loopback ports for all 3 nodes.
	for _, id := range peers {
		tr, err := NewTCP("127.0.0.1:0", nil)
		if err != nil {
			t.Fatalf("NewTCP(%d) failed: %v", id, err)
		}
		transports[id] = tr
		addrs[id] = tr.Addr()
	}
	for _, id := range peers {
		for pid, addr := range addrs {
			transports[id].SetPeer(pid, addr)
		}
	}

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
			Seed:               1901 + int64(id)*100,
			Transport:          transports[id],
			Storage:            ds,
			ApplyCh:            applyCh,
		})
		if err != nil {
			t.Fatalf("NewNode(%d) failed: %v", id, err)
		}
		srv := kv.NewServerWithOptions(node, applyCh, kv.ServerOptions{SnapshotThreshold: 20})
		transports[id].SetHandlers(node, srv)
		servers[id] = srv
		node.Start()
	}

	t.Cleanup(func() {
		for _, id := range peers {
			if tr := transports[id]; tr != nil {
				_ = tr.Close()
			}
			if s := servers[id]; s != nil {
				s.Node().Stop()
				s.Stop()
			}
			if st := stores[id]; st != nil {
				_ = st.Close()
			}
		}
	})

	cliTransport, err := NewTCP("", addrs)
	if err != nil {
		t.Fatalf("client NewTCP failed: %v", err)
	}
	defer cliTransport.Close()

	cli, err := client.New(client.Config{
		ClientID: 1,
		Peers:    peers,
		Endpoint: cliTransport,
		Seed:     1901,
	})
	if err != nil {
		t.Fatalf("client.New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := cli.Put(ctx, "transport", "tcp-v1"); err != nil {
		t.Fatalf("TCP Put failed: %v", err)
	}
	val, found, err := cli.Get(ctx, "transport")
	if err != nil || !found || val != "tcp-v1" {
		t.Fatalf("TCP Get = (%q, %v, %v), want ('tcp-v1', true, nil)", val, found, err)
	}

	// Kill the active leader's TCP listener and Raft node.
	var leaderID uint64
	for _, id := range peers {
		if _, ok := servers[id].Node().State(); ok {
			leaderID = id
			break
		}
	}
	if leaderID == 0 {
		t.Fatal("expected an active leader over TCP")
	}
	_ = transports[leaderID].Close()
	transports[leaderID] = nil
	servers[leaderID].Node().Stop()
	servers[leaderID].Stop()
	servers[leaderID] = nil

	// Client must fail over over TCP to the new leader without losing committed data.
	if err := cli.Put(ctx, "transport", "tcp-v2"); err != nil {
		t.Fatalf("TCP Put after leader kill failed: %v", err)
	}
	val, found, err = cli.Get(ctx, "transport")
	if err != nil || !found || val != "tcp-v2" {
		t.Fatalf("TCP Get after failover = (%q, %v, %v), want ('tcp-v2', true, nil)", val, found, err)
	}
	if err := cli.Delete(ctx, "transport"); err != nil {
		t.Fatalf("TCP Delete failed: %v", err)
	}
	_, found, err = cli.Get(ctx, "transport")
	if err != nil || found {
		t.Fatalf("TCP Get after Delete = (found=%v, err=%v), want (false, nil)", found, err)
	}
}
