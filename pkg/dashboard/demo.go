package dashboard

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/client"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/kv"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/simnet"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/storage"
)

// DemoCluster runs an in-process simulated Raft KV cluster implementing ClusterController
// for the live interactive dashboard (cmd/kvdash) and tests.
type DemoCluster struct {
	peers             []uint64
	net               *simnet.Network
	seed              int64
	snapshotThreshold int

	mu         sync.Mutex
	servers    map[uint64]*kv.Server
	stores     map[uint64]*storage.MemStorage
	alive      map[uint64]bool
	isolated   map[uint64]bool
	restartSeq int64
	cli        *client.Client
}

// NewDemoCluster creates a count-node simulated Raft KV cluster wired for the dashboard.
func NewDemoCluster(count int, seed int64, snapshotThreshold int) (*DemoCluster, error) {
	peers := make([]uint64, count)
	for i := 0; i < count; i++ {
		peers[i] = uint64(i + 1)
	}
	dc := &DemoCluster{
		peers:             peers,
		net:               simnet.New(seed),
		seed:              seed,
		snapshotThreshold: snapshotThreshold,
		servers:           make(map[uint64]*kv.Server, count),
		stores:            make(map[uint64]*storage.MemStorage, count),
		alive:             make(map[uint64]bool, count),
		isolated:          make(map[uint64]bool, count),
	}
	for _, id := range peers {
		dc.stores[id] = storage.NewMemStorage()
		if err := dc.startNode(id); err != nil {
			dc.Close()
			return nil, err
		}
	}
	cli, err := client.New(client.Config{
		ClientID: 1,
		Peers:    peers,
		Endpoint: dc,
		Seed:     seed + 1,
	})
	if err != nil {
		dc.Close()
		return nil, err
	}
	dc.cli = cli
	return dc, nil
}

func (dc *DemoCluster) startNode(id uint64) error {
	dc.mu.Lock()
	dc.restartSeq++
	nodeSeed := dc.seed + int64(id)*1000 + dc.restartSeq*17
	st := dc.stores[id]
	dc.mu.Unlock()

	applyCh := make(chan raft.ApplyMsg, 256)
	node, err := raft.NewNode(raft.Config{
		ID:                 id,
		Peers:              dc.peers,
		ElectionTimeoutMin: 120 * time.Millisecond,
		ElectionTimeoutMax: 240 * time.Millisecond,
		HeartbeatInterval:  35 * time.Millisecond,
		Seed:               nodeSeed,
		Storage:            st,
		ApplyCh:            applyCh,
	})
	if err != nil {
		return err
	}
	tr := dc.net.Register(id, node)
	node.SetTransport(tr)
	srv := kv.NewServerWithOptions(node, applyCh, kv.ServerOptions{
		SnapshotThreshold: dc.snapshotThreshold,
	})

	dc.mu.Lock()
	dc.servers[id] = srv
	dc.alive[id] = true
	dc.mu.Unlock()

	node.Start()
	return nil
}

// Call implements client.ServerEndpoint.
func (dc *DemoCluster) Call(ctx context.Context, nodeID uint64, req kv.ClientRequest) (kv.ClientReply, error) {
	dc.mu.Lock()
	srv := dc.servers[nodeID]
	alive := dc.alive[nodeID]
	dc.mu.Unlock()
	if !alive || srv == nil {
		return kv.ClientReply{}, errors.New("dashboard: node crashed")
	}
	return srv.Handle(ctx, req), nil
}

func (dc *DemoCluster) Status() ClusterStatus {
	dc.mu.Lock()
	nodes := make([]NodeStatus, 0, len(dc.peers))
	for _, id := range dc.peers {
		alive := dc.alive[id]
		iso := dc.isolated[id]
		srv := dc.servers[id]
		if !alive || srv == nil {
			nodes = append(nodes, NodeStatus{ID: id, Alive: false, Role: "Crashed", Isolated: iso})
			continue
		}
		snap := srv.Node().DebugSnapshot()
		nodes = append(nodes, NodeStatus{
			ID:            id,
			Alive:         true,
			Role:          snap.Role.String(),
			Term:          snap.Term,
			CommitIndex:   snap.CommitIndex,
			LastApplied:   snap.LastApplied,
			LogLength:     len(snap.Log),
			SnapshotIndex: snap.LastIncludedIndex,
			Isolated:      iso,
		})
	}
	dc.mu.Unlock()

	return ClusterStatus{
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		Nodes:     nodes,
	}
}

func (dc *DemoCluster) Crash(id uint64) error {
	dc.mu.Lock()
	srv, exists := dc.servers[id]
	if !exists {
		dc.mu.Unlock()
		return fmt.Errorf("unknown node %d", id)
	}
	dc.alive[id] = false
	dc.servers[id] = nil
	dc.mu.Unlock()

	dc.net.CrashNode(id)
	if srv != nil {
		srv.Node().Stop()
		srv.Stop()
	}
	return nil
}

func (dc *DemoCluster) Restart(id uint64) error {
	dc.mu.Lock()
	if _, exists := dc.stores[id]; !exists {
		dc.mu.Unlock()
		return fmt.Errorf("unknown node %d", id)
	}
	alive := dc.alive[id]
	dc.mu.Unlock()
	if alive {
		return nil
	}
	return dc.startNode(id)
}

func (dc *DemoCluster) Isolate(id uint64) error {
	dc.mu.Lock()
	if _, exists := dc.stores[id]; !exists {
		dc.mu.Unlock()
		return fmt.Errorf("unknown node %d", id)
	}
	dc.isolated[id] = true
	dc.mu.Unlock()
	dc.net.Isolate(id)
	return nil
}

func (dc *DemoCluster) Heal() error {
	dc.mu.Lock()
	clear(dc.isolated)
	dc.mu.Unlock()
	dc.net.Heal()
	return nil
}

func (dc *DemoCluster) Put(ctx context.Context, key, value string) error {
	return dc.cli.Put(ctx, key, value)
}

func (dc *DemoCluster) Get(ctx context.Context, key string) (string, bool, error) {
	return dc.cli.Get(ctx, key)
}

func (dc *DemoCluster) Delete(ctx context.Context, key string) error {
	return dc.cli.Delete(ctx, key)
}

// Close shuts down all nodes cleanly.
func (dc *DemoCluster) Close() {
	dc.mu.Lock()
	srvs := make([]*kv.Server, 0, len(dc.servers))
	for id, s := range dc.servers {
		if s != nil {
			srvs = append(srvs, s)
			dc.servers[id] = nil
			dc.alive[id] = false
		}
	}
	dc.mu.Unlock()
	for _, s := range srvs {
		s.Node().Stop()
		s.Stop()
	}
}
