package integration

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/simnet"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/storage"
)

type testCluster struct {
	t        *testing.T
	seed     int64
	peers    []uint64
	net      *simnet.Network
	nodes    map[uint64]*raft.Node
	stores   map[uint64]raft.Storage
	diskDirs map[uint64]string
	alive    map[uint64]bool

	mu          sync.Mutex
	applied     map[uint64]map[uint64]raft.ApplyMsg
	onApplyHook func(nodeID uint64, msg raft.ApplyMsg)

	stopCh chan struct{}
	wg     sync.WaitGroup
}

func newTestCluster(t *testing.T, count int, seed int64) *testCluster {
	t.Helper()
	return buildTestCluster(t, count, seed, false)
}

func newDiskTestCluster(t *testing.T, count int, seed int64) *testCluster {
	t.Helper()
	return buildTestCluster(t, count, seed, true)
}

func buildTestCluster(t *testing.T, count int, seed int64, useDisk bool) *testCluster {
	t.Helper()

	peers := make([]uint64, count)
	for i := 0; i < count; i++ {
		peers[i] = uint64(i + 1)
	}

	c := &testCluster{
		t:        t,
		seed:     seed,
		peers:    peers,
		net:      simnet.New(seed),
		nodes:    make(map[uint64]*raft.Node, count),
		stores:   make(map[uint64]raft.Storage, count),
		diskDirs: make(map[uint64]string, count),
		alive:    make(map[uint64]bool, count),
		applied:  make(map[uint64]map[uint64]raft.ApplyMsg, count),
		stopCh:   make(chan struct{}),
	}

	var baseDir string
	if useDisk {
		baseDir = t.TempDir()
	}

	for _, id := range peers {
		if useDisk {
			dir := filepath.Join(baseDir, fmt.Sprintf("node-%d", id))
			c.diskDirs[id] = dir
			ds, err := storage.OpenDisk(dir)
			if err != nil {
				t.Fatalf("OpenDisk(%d) failed: %v", id, err)
			}
			c.stores[id] = ds
		} else {
			c.stores[id] = storage.NewMemStorage()
		}
		c.applied[id] = make(map[uint64]raft.ApplyMsg)
		c.startNode(id, seed+int64(id)*1000)
	}

	t.Cleanup(c.shutdown)
	return c
}

func (c *testCluster) startNode(id uint64, nodeSeed int64) {
	c.t.Helper()

	applyCh := make(chan raft.ApplyMsg, 256)
	var node *raft.Node
	var err error

	elecMin := 60 * time.Millisecond
	elecMax := 120 * time.Millisecond
	hb := 20 * time.Millisecond
	if _, isDisk := c.diskDirs[id]; isDisk {
		elecMin = 150 * time.Millisecond
		elecMax = 300 * time.Millisecond
		hb = 40 * time.Millisecond
	}

	// Register a placeholder transport; wire the node handler immediately after creation.
	node, err = raft.NewNode(raft.Config{
		ID:                 id,
		Peers:              c.peers,
		ElectionTimeoutMin: elecMin,
		ElectionTimeoutMax: elecMax,
		HeartbeatInterval:  hb,
		Seed:               nodeSeed,
		Storage:            c.stores[id],
		ApplyCh:            applyCh,
	})
	if err != nil {
		c.t.Fatalf("NewNode(%d) failed: %v", id, err)
	}

	tr := c.net.Register(id, node)
	node.SetTransport(tr)

	c.mu.Lock()
	c.nodes[id] = node
	c.alive[id] = true
	c.mu.Unlock()

	c.wg.Add(1)
	go func(nid uint64, ch <-chan raft.ApplyMsg) {
		defer c.wg.Done()
		for {
			select {
			case <-c.stopCh:
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}
				c.mu.Lock()
				if msg.CommandValid {
					c.applied[nid][msg.CommandIndex] = msg
				}
				hook := c.onApplyHook
				c.mu.Unlock()
				if hook != nil {
					hook(nid, msg)
				}
			}
		}
	}(id, applyCh)

	node.Start()
}

func (c *testCluster) shutdown() {
	select {
	case <-c.stopCh:
		return
	default:
		close(c.stopCh)
	}
	c.mu.Lock()
	nodes := make([]*raft.Node, 0, len(c.nodes))
	for _, n := range c.nodes {
		if n != nil {
			nodes = append(nodes, n)
		}
	}
	c.mu.Unlock()

	for _, n := range nodes {
		n.Stop()
	}
	c.wg.Wait()

	c.mu.Lock()
	for id, st := range c.stores {
		if st != nil {
			_ = st.Close()
			c.stores[id] = nil
		}
	}
	c.mu.Unlock()
}

func (c *testCluster) crash(id uint64) {
	c.net.CrashNode(id)
	c.mu.Lock()
	node := c.nodes[id]
	c.alive[id] = false
	c.nodes[id] = nil
	c.mu.Unlock()
	if node != nil {
		node.Stop()
	}
	if _, isDisk := c.diskDirs[id]; isDisk {
		c.mu.Lock()
		st := c.stores[id]
		c.stores[id] = nil
		c.mu.Unlock()
		if st != nil {
			_ = st.Close()
		}
	}
}

func (c *testCluster) restart(id uint64, seedOffset int64) {
	if dir, isDisk := c.diskDirs[id]; isDisk {
		ds, err := storage.OpenDisk(dir)
		if err != nil {
			c.t.Fatalf("reopen OpenDisk(%d) failed: %v", id, err)
		}
		c.mu.Lock()
		c.stores[id] = ds
		c.mu.Unlock()
	}
	// Reset volatile applied map for this node so tests verify fresh replay from disk/log.
	c.mu.Lock()
	c.applied[id] = make(map[uint64]raft.ApplyMsg)
	c.mu.Unlock()
	c.startNode(id, c.seed+int64(id)*1000+seedOffset)
}

func (c *testCluster) waitForLeader(timeout time.Duration) (uint64, uint64) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leadersByTerm := make(map[uint64][]uint64)
		c.mu.Lock()
		for id, n := range c.nodes {
			if n == nil || !c.alive[id] {
				continue
			}
			term, isLeader := n.State()
			if isLeader {
				leadersByTerm[term] = append(leadersByTerm[term], id)
			}
		}
		c.mu.Unlock()

		for term, ids := range leadersByTerm {
			if len(ids) > 1 {
				c.t.Fatalf("seed=%d: election safety violation: multiple leaders %v in term %d", c.seed, ids, term)
			}
		}
		if len(leadersByTerm) == 1 {
			for term, ids := range leadersByTerm {
				return ids[0], term
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("seed=%d: timed out after %v waiting for single leader", c.seed, timeout)
	return 0, 0
}

func (c *testCluster) waitForLeaderAmong(subset []uint64, timeout time.Duration) (uint64, uint64) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var foundID, foundTerm uint64
		count := 0
		c.mu.Lock()
		for _, id := range subset {
			n := c.nodes[id]
			if n == nil || !c.alive[id] {
				continue
			}
			term, isLeader := n.State()
			if isLeader {
				foundID = id
				foundTerm = term
				count++
			}
		}
		c.mu.Unlock()
		if count == 1 {
			return foundID, foundTerm
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("seed=%d: timed out waiting for leader in subset %v", c.seed, subset)
	return 0, 0
}

func (c *testCluster) assertNoLeaderAmong(subset []uint64, wait time.Duration) {
	c.t.Helper()
	time.Sleep(wait)
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range subset {
		n := c.nodes[id]
		if n == nil || !c.alive[id] {
			continue
		}
		if term, isLeader := n.State(); isLeader {
			c.t.Fatalf("seed=%d: minority node %d unexpectedly became leader in term %d", c.seed, id, term)
		}
	}
}

func (c *testCluster) node(id uint64) *raft.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *testCluster) waitForApplied(subset []uint64, index uint64, timeout time.Duration) map[uint64]raft.ApplyMsg {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		res := make(map[uint64]raft.ApplyMsg, len(subset))
		c.mu.Lock()
		allReady := true
		for _, id := range subset {
			msg, ok := c.applied[id][index]
			if !ok {
				allReady = false
				break
			}
			res[id] = msg
		}
		c.mu.Unlock()
		if allReady {
			return res
		}
		time.Sleep(10 * time.Millisecond)
	}
	snaps := c.snapshots()
	c.mu.Lock()
	appliedCounts := make(map[uint64]int, len(subset))
	for _, id := range subset {
		appliedCounts[id] = len(c.applied[id])
	}
	c.mu.Unlock()
	c.t.Fatalf("seed=%d: timed out waiting for nodes %v to apply index %d (appliedCounts=%v, snaps=%+v)", c.seed, subset, index, appliedCounts, snaps)
	return nil
}

func (c *testCluster) appliedCount(id uint64) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.applied[id])
}

func (c *testCluster) snapshots() []raft.NodeSnapshot {
	c.mu.Lock()
	nodes := make([]*raft.Node, 0, len(c.nodes))
	for id, n := range c.nodes {
		if n != nil && c.alive[id] {
			nodes = append(nodes, n)
		}
	}
	c.mu.Unlock()

	snaps := make([]raft.NodeSnapshot, 0, len(nodes))
	for _, n := range nodes {
		snaps = append(snaps, n.DebugSnapshot())
	}
	return snaps
}
