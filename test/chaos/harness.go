package chaos

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/client"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/kv"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/simnet"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/storage"
)

// Config controls a single seeded chaos run.
type Config struct {
	Seed              int64
	Nodes             int
	Clients           int
	Keys              int
	Duration          time.Duration
	FaultInterval     time.Duration
	SnapshotThreshold int
	Hook              client.OpHook
}

// Result summarizes a completed chaos run.
type Result struct {
	Seed          int64
	CompletedOps  int64
	FaultsApplied int
}

// Cluster manages a simulated multi-node Raft KV cluster for fault injection.
type Cluster struct {
	seed              int64
	peers             []uint64
	net               *simnet.Network
	snapshotThreshold int

	mu          sync.Mutex
	servers     map[uint64]*kv.Server
	stores      map[uint64]*storage.MemStorage
	alive       map[uint64]bool
	restartSeq  int64
	safety      *raft.SafetyChecker
}

// NewCluster initializes a count-node simulated KV cluster driven by seed.
func NewCluster(count int, seed int64, snapshotThreshold int) (*Cluster, error) {
	peers := make([]uint64, count)
	for i := 0; i < count; i++ {
		peers[i] = uint64(i + 1)
	}
	c := &Cluster{
		seed:              seed,
		peers:             peers,
		net:               simnet.New(seed),
		snapshotThreshold: snapshotThreshold,
		servers:           make(map[uint64]*kv.Server, count),
		stores:            make(map[uint64]*storage.MemStorage, count),
		alive:             make(map[uint64]bool, count),
		safety:            raft.NewSafetyChecker(),
	}
	for _, id := range peers {
		c.stores[id] = storage.NewMemStorage()
		if err := c.startNode(id); err != nil {
			c.Shutdown()
			return nil, err
		}
	}
	return c, nil
}

func (c *Cluster) startNode(id uint64) error {
	c.mu.Lock()
	c.restartSeq++
	nodeSeed := c.seed + int64(id)*1000 + c.restartSeq*17
	st := c.stores[id]
	c.mu.Unlock()

	applyCh := make(chan raft.ApplyMsg, 256)
	node, err := raft.NewNode(raft.Config{
		ID:                 id,
		Peers:              c.peers,
		ElectionTimeoutMin: 60 * time.Millisecond,
		ElectionTimeoutMax: 120 * time.Millisecond,
		HeartbeatInterval:  20 * time.Millisecond,
		Seed:               nodeSeed,
		Storage:            st,
		ApplyCh:            applyCh,
	})
	if err != nil {
		return err
	}
	tr := c.net.Register(id, node)
	node.SetTransport(tr)
	srv := kv.NewServerWithOptions(node, applyCh, kv.ServerOptions{
		SnapshotThreshold: c.snapshotThreshold,
	})

	c.mu.Lock()
	c.servers[id] = srv
	c.alive[id] = true
	c.mu.Unlock()

	node.Start()
	return nil
}

// Call implements client.ServerEndpoint.
func (c *Cluster) Call(ctx context.Context, nodeID uint64, req kv.ClientRequest) (kv.ClientReply, error) {
	c.mu.Lock()
	srv := c.servers[nodeID]
	alive := c.alive[nodeID]
	c.mu.Unlock()
	if !alive || srv == nil {
		return kv.ClientReply{}, errors.New("chaos: node down")
	}
	return srv.Handle(ctx, req), nil
}

// CrashNode stops node id and drops its in-flight RPCs.
func (c *Cluster) CrashNode(id uint64) {
	c.net.CrashNode(id)
	c.mu.Lock()
	srv := c.servers[id]
	c.alive[id] = false
	c.servers[id] = nil
	c.mu.Unlock()
	if srv != nil {
		srv.Node().Stop()
		srv.Stop()
	}
}

// RestartNode brings node id back online using its persisted MemStorage.
func (c *Cluster) RestartNode(id uint64) error {
	return c.startNode(id)
}

// Shutdown cleanly terminates all live nodes.
func (c *Cluster) Shutdown() {
	c.mu.Lock()
	srvs := make([]*kv.Server, 0, len(c.servers))
	for id, s := range c.servers {
		if s != nil {
			srvs = append(srvs, s)
			c.servers[id] = nil
			c.alive[id] = false
		}
	}
	c.mu.Unlock()
	for _, s := range srvs {
		s.Node().Stop()
		s.Stop()
	}
}

// CheckSafety snapshots all live nodes and verifies Raft's safety invariants.
func (c *Cluster) CheckSafety() error {
	c.mu.Lock()
	nodes := make([]*raft.Node, 0, len(c.servers))
	for id, s := range c.servers {
		if c.alive[id] && s != nil {
			nodes = append(nodes, s.Node())
		}
	}
	c.mu.Unlock()

	snaps := make([]raft.NodeSnapshot, 0, len(nodes))
	for _, n := range nodes {
		snaps = append(snaps, n.DebugSnapshot())
	}
	return c.safety.CheckCluster(snaps)
}

func (c *Cluster) aliveIDs() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []uint64
	for _, id := range c.peers {
		if c.alive[id] {
			ids = append(ids, id)
		}
	}
	return ids
}

func (c *Cluster) deadIDs() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []uint64
	for _, id := range c.peers {
		if !c.alive[id] {
			ids = append(ids, id)
		}
	}
	return ids
}

func (c *Cluster) findLeader() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range c.peers {
		if c.alive[id] && c.servers[id] != nil {
			if _, ok := c.servers[id].Node().State(); ok {
				return id
			}
		}
	}
	return 0
}

// Run executes a full seeded chaos scenario with concurrent KV clients, randomized
// faults (crashes, restarts, partitions, drops, delays), continuous safety checks,
// and a post-heal recovery verification.
func Run(cfg Config) (*Result, error) {
	if cfg.Nodes <= 0 {
		cfg.Nodes = 5
	}
	if cfg.Clients <= 0 {
		cfg.Clients = 4
	}
	if cfg.Keys <= 0 {
		cfg.Keys = 4
	}
	if cfg.Duration <= 0 {
		cfg.Duration = 600 * time.Millisecond
	}
	if cfg.FaultInterval <= 0 {
		cfg.FaultInterval = 80 * time.Millisecond
	}
	if cfg.SnapshotThreshold <= 0 {
		cfg.SnapshotThreshold = 15
	}

	cluster, err := NewCluster(cfg.Nodes, cfg.Seed, cfg.SnapshotThreshold)
	if err != nil {
		return nil, err
	}
	defer cluster.Shutdown()

	rng := rand.New(rand.NewPCG(uint64(cfg.Seed)^0xa5a5a5a5, uint64(cfg.Seed)+1337))

	workCtx, cancelWork := context.WithTimeout(context.Background(), cfg.Duration)
	defer cancelWork()

	var completedOps atomic.Int64
	var clientWG sync.WaitGroup

	// Spawn concurrent KV clients issuing Get/Put/Delete.
	for i := 0; i < cfg.Clients; i++ {
		clientID := uint64(i + 1)
		cli, err := client.New(client.Config{
			ClientID:       clientID,
			Peers:          cluster.peers,
			Endpoint:       cluster,
			PerCallTimeout: 250 * time.Millisecond,
			InitialBackoff: 10 * time.Millisecond,
			MaxBackoff:     80 * time.Millisecond,
			Seed:           cfg.Seed + int64(clientID)*31,
			Hook:           cfg.Hook,
		})
		if err != nil {
			return nil, err
		}

		clientWG.Add(1)
		go func(cid uint64, cl *client.Client) {
			defer clientWG.Done()
			crng := rand.New(rand.NewPCG(uint64(cfg.Seed)+cid*97, cid*13+1))
			opNum := 0
			for workCtx.Err() == nil {
				opNum++
				key := fmt.Sprintf("k%d", crng.IntN(cfg.Keys))
				opCtx, opCancel := context.WithTimeout(workCtx, 400*time.Millisecond)
				var opErr error
				switch crng.IntN(3) {
				case 0:
					_, _, opErr = cl.Get(opCtx, key)
				case 1:
					opErr = cl.Put(opCtx, key, fmt.Sprintf("c%d-v%d", cid, opNum))
				case 2:
					opErr = cl.Delete(opCtx, key)
				}
				opCancel()
				if opErr == nil {
					completedOps.Add(1)
				}
			}
		}(clientID, cli)
	}

	// Inject seeded faults while keeping the cluster recoverable.
	faultsApplied := 0
	maxCrashed := (cfg.Nodes - 1) / 2
	ticker := time.NewTicker(cfg.FaultInterval)
	defer ticker.Stop()

	for {
		select {
		case <-workCtx.Done():
			goto recoverPhase
		case <-ticker.C:
			if err := cluster.CheckSafety(); err != nil {
				cancelWork()
				clientWG.Wait()
				return nil, fmt.Errorf("seed=%d: safety check failed during chaos: %w", cfg.Seed, err)
			}

			alive := cluster.aliveIDs()
			dead := cluster.deadIDs()
			action := rng.IntN(7)
			switch action {
			case 0: // Crash active leader if quorum still survives
				if len(dead) < maxCrashed {
					if lid := cluster.findLeader(); lid != 0 {
						cluster.CrashNode(lid)
						faultsApplied++
					}
				}
			case 1: // Crash a random follower
				if len(dead) < maxCrashed && len(alive) > 0 {
					victim := alive[rng.IntN(len(alive))]
					cluster.CrashNode(victim)
					faultsApplied++
				}
			case 2: // Restart a crashed node
				if len(dead) > 0 {
					id := dead[rng.IntN(len(dead))]
					if err := cluster.RestartNode(id); err != nil {
						cancelWork()
						clientWG.Wait()
						return nil, fmt.Errorf("seed=%d: restart node %d: %w", cfg.Seed, id, err)
					}
					faultsApplied++
				}
			case 3: // Symmetric partition (minority vs majority)
				perm := rng.Perm(len(cluster.peers))
				cut := len(cluster.peers) / 2
				groupA := make([]uint64, 0, cut)
				groupB := make([]uint64, 0, len(cluster.peers)-cut)
				for idx, p := range perm {
					if idx < cut {
						groupA = append(groupA, cluster.peers[p])
					} else {
						groupB = append(groupB, cluster.peers[p])
					}
				}
				cluster.net.Heal()
				cluster.net.Partition(groupA, groupB)
				faultsApplied++
			case 4: // Asymmetric link block
				a := cluster.peers[rng.IntN(len(cluster.peers))]
				b := cluster.peers[rng.IntN(len(cluster.peers))]
				if a != b {
					cluster.net.BlockLink(a, b)
					faultsApplied++
				}
			case 5: // Burst packet drops + bounded delays
				cluster.net.SetFaultConfig(simnet.FaultConfig{
					DropRate: 0.10 + rng.Float64()*0.15,
					MinDelay: 0,
					MaxDelay: 5 * time.Millisecond,
				})
				faultsApplied++
			case 6: // Full heal
				cluster.net.Heal()
				cluster.net.SetFaultConfig(simnet.FaultConfig{})
				faultsApplied++
			}
		}
	}

recoverPhase:
	clientWG.Wait()

	// Heal network and bring all crashed nodes back online.
	cluster.net.Heal()
	cluster.net.SetFaultConfig(simnet.FaultConfig{})
	for _, id := range cluster.deadIDs() {
		if err := cluster.RestartNode(id); err != nil {
			return nil, fmt.Errorf("seed=%d: final restart node %d: %w", cfg.Seed, id, err)
		}
	}

	// Verify cluster recovers liveness and accepts a post-chaos write + read.
	verifyClient, err := client.New(client.Config{
		ClientID: 9999,
		Peers:    cluster.peers,
		Endpoint: cluster,
		Seed:     cfg.Seed + 9999,
		Hook:     cfg.Hook,
	})
	if err != nil {
		return nil, err
	}

	verifyCtx, verifyCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer verifyCancel()

	wantVal := fmt.Sprintf("post-chaos-%d", cfg.Seed)
	if err := verifyClient.Put(verifyCtx, "verify-key", wantVal); err != nil {
		return nil, fmt.Errorf("seed=%d: post-chaos Put failed: %w", cfg.Seed, err)
	}
	gotVal, found, err := verifyClient.Get(verifyCtx, "verify-key")
	if err != nil || !found || gotVal != wantVal {
		return nil, fmt.Errorf("seed=%d: post-chaos Get = (%q, %v, %v), want %q", cfg.Seed, gotVal, found, err, wantVal)
	}

	if err := cluster.CheckSafety(); err != nil {
		return nil, fmt.Errorf("seed=%d: post-recovery safety check failed: %w", cfg.Seed, err)
	}

	return &Result{
		Seed:          cfg.Seed,
		CompletedOps:  completedOps.Load() + 2,
		FaultsApplied: faultsApplied,
	}, nil
}
