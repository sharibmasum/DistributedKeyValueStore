package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/kv"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/simnet"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/storage"
)

type localClusterEndpoint struct {
	mu      sync.Mutex
	servers map[uint64]*kv.Server
}

func (e *localClusterEndpoint) Call(ctx context.Context, nodeID uint64, req kv.ClientRequest) (kv.ClientReply, error) {
	e.mu.Lock()
	srv := e.servers[nodeID]
	e.mu.Unlock()
	if srv == nil {
		return kv.ClientReply{}, errors.New("node crashed")
	}
	return srv.Handle(ctx, req), nil
}

type countingHook struct {
	starts atomic.Int64
	ends   atomic.Int64
}

func (h *countingHook) OnOpStart(_ uint64, _ kv.ClientRequest) any {
	h.starts.Add(1)
	return struct{}{}
}

func (h *countingHook) OnOpEnd(_ any, _ kv.ClientReply, _ error) {
	h.ends.Add(1)
}

func startLocalKVCluster(t *testing.T, count int, seed int64) (*simnet.Network, *localClusterEndpoint, []uint64, func(uint64)) {
	t.Helper()
	peers := make([]uint64, count)
	for i := 0; i < count; i++ {
		peers[i] = uint64(i + 1)
	}
	net := simnet.New(seed)
	ep := &localClusterEndpoint{servers: make(map[uint64]*kv.Server, count)}

	for _, id := range peers {
		applyCh := make(chan raft.ApplyMsg, 256)
		node, err := raft.NewNode(raft.Config{
			ID:                 id,
			Peers:              peers,
			ElectionTimeoutMin: 60 * time.Millisecond,
			ElectionTimeoutMax: 120 * time.Millisecond,
			HeartbeatInterval:  20 * time.Millisecond,
			Seed:               seed + int64(id)*100,
			Storage:            storage.NewMemStorage(),
			ApplyCh:            applyCh,
		})
		if err != nil {
			t.Fatalf("NewNode(%d) failed: %v", id, err)
		}
		tr := net.Register(id, node)
		node.SetTransport(tr)
		srv := kv.NewServer(node, applyCh)
		ep.servers[id] = srv
		node.Start()
	}

	crash := func(id uint64) {
		net.CrashNode(id)
		ep.mu.Lock()
		srv := ep.servers[id]
		delete(ep.servers, id)
		ep.mu.Unlock()
		if srv != nil {
			srv.Node().Stop()
			srv.Stop()
		}
	}

	t.Cleanup(func() {
		ep.mu.Lock()
		srvs := make([]*kv.Server, 0, len(ep.servers))
		for _, s := range ep.servers {
			srvs = append(srvs, s)
		}
		ep.mu.Unlock()
		for _, s := range srvs {
			s.Node().Stop()
			s.Stop()
		}
	})

	return net, ep, peers, crash
}

func findLeaderID(ep *localClusterEndpoint) uint64 {
	ep.mu.Lock()
	defer ep.mu.Unlock()
	for id, s := range ep.servers {
		if _, isLeader := s.Node().State(); isLeader {
			return id
		}
	}
	return 0
}

func TestClientPutGetDeleteThroughLeaderFailover(t *testing.T) {
	_, ep, peers, crash := startLocalKVCluster(t, 3, 1201)
	hook := &countingHook{}

	cli, err := New(Config{
		ClientID: 1,
		Peers:    peers,
		Endpoint: ep,
		Seed:     1201,
		Hook:     hook,
	})
	if err != nil {
		t.Fatalf("client.New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Initial Put discovers the leader automatically.
	if err := cli.Put(ctx, "lang", "go"); err != nil {
		t.Fatalf("Put(lang=go) failed: %v", err)
	}
	val, found, err := cli.Get(ctx, "lang")
	if err != nil || !found || val != "go" {
		t.Fatalf("Get(lang) = (%q, %v, %v), want ('go', true, nil)", val, found, err)
	}

	// Crash active leader; client must seamlessly fail over to the new leader.
	leaderID := findLeaderID(ep)
	if leaderID == 0 {
		t.Fatal("expected active leader before crash")
	}
	crash(leaderID)

	if err := cli.Put(ctx, "lang", "raft-go"); err != nil {
		t.Fatalf("Put after leader crash failed: %v", err)
	}
	val, found, err = cli.Get(ctx, "lang")
	if err != nil || !found || val != "raft-go" {
		t.Fatalf("Get after leader crash = (%q, %v, %v), want ('raft-go', true, nil)", val, found, err)
	}

	if err := cli.Delete(ctx, "lang"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	_, found, err = cli.Get(ctx, "lang")
	if err != nil || found {
		t.Fatalf("Get after Delete = (found=%v, err=%v), want (false, nil)", found, err)
	}

	if hook.starts.Load() != 6 || hook.ends.Load() != 6 {
		t.Fatalf("OpHook counts = (%d starts, %d ends), want (6, 6)", hook.starts.Load(), hook.ends.Load())
	}
}

func TestConcurrentClientsThroughPartitionAndHeal(t *testing.T) {
	net, ep, peers, _ := startLocalKVCluster(t, 5, 1202)

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	const numClients = 4
	const opsPerClient = 10

	var wg sync.WaitGroup
	errCh := make(chan error, numClients)

	// Trigger a transient leader isolation mid-workload, then heal.
	go func() {
		time.Sleep(80 * time.Millisecond)
		if lid := findLeaderID(ep); lid != 0 {
			net.Isolate(lid)
		}
		time.Sleep(150 * time.Millisecond)
		net.Heal()
	}()

	for c := 1; c <= numClients; c++ {
		wg.Add(1)
		go func(cid int) {
			defer wg.Done()
			cli, err := New(Config{
				ClientID: uint64(cid),
				Peers:    peers,
				Endpoint: ep,
				Seed:     int64(1202 + cid),
			})
			if err != nil {
				errCh <- err
				return
			}
			for i := 0; i < opsPerClient; i++ {
				key := fmt.Sprintf("c%d-k%d", cid, i)
				want := fmt.Sprintf("v-%d-%d", cid, i)
				if err := cli.Put(ctx, key, want); err != nil {
					errCh <- fmt.Errorf("client %d Put(%s): %w", cid, key, err)
					return
				}
				got, found, err := cli.Get(ctx, key)
				if err != nil || !found || got != want {
					errCh <- fmt.Errorf("client %d Get(%s) = (%q,%v,%v), want %q", cid, key, got, found, err, want)
					return
				}
			}
		}(c)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}
