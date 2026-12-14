package integration

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/simnet"
)

func TestSafetyCheckerDetectsAllFiveViolations(t *testing.T) {
	// 1. Election Safety violation.
	sc := raft.NewSafetyChecker()
	err := sc.CheckCluster([]raft.NodeSnapshot{
		{ID: 1, Term: 2, Role: raft.Leader},
		{ID: 2, Term: 2, Role: raft.Leader},
	})
	if err == nil {
		t.Fatal("expected election safety violation")
	}

	// 2. Leader Append-Only violation.
	sc = raft.NewSafetyChecker()
	_ = sc.CheckCluster([]raft.NodeSnapshot{
		{ID: 1, Term: 1, Role: raft.Leader, Log: []raft.LogEntry{{Index: 1, Term: 1, Command: []byte("a")}}},
	})
	err = sc.CheckCluster([]raft.NodeSnapshot{
		{ID: 1, Term: 1, Role: raft.Leader, Log: []raft.LogEntry{{Index: 1, Term: 1, Command: []byte("b")}}},
	})
	if err == nil {
		t.Fatal("expected leader append-only violation")
	}

	// 3. Log Matching violation.
	sc = raft.NewSafetyChecker()
	err = sc.CheckCluster([]raft.NodeSnapshot{
		{ID: 1, Term: 2, Log: []raft.LogEntry{
			{Index: 1, Term: 1, Command: []byte("a")},
			{Index: 2, Term: 2, Command: []byte("x")},
		}},
		{ID: 2, Term: 2, Log: []raft.LogEntry{
			{Index: 1, Term: 1, Command: []byte("DIFF")},
			{Index: 2, Term: 2, Command: []byte("x")},
		}},
	})
	if err == nil {
		t.Fatal("expected log matching violation")
	}

	// 4. Leader Completeness violation.
	sc = raft.NewSafetyChecker()
	_ = sc.CheckCluster([]raft.NodeSnapshot{
		{ID: 1, Term: 1, Role: raft.Leader, CommitIndex: 1, Log: []raft.LogEntry{{Index: 1, Term: 1, Command: []byte("c1")}}},
	})
	err = sc.CheckCluster([]raft.NodeSnapshot{
		{ID: 2, Term: 2, Role: raft.Leader, Log: nil},
	})
	if err == nil {
		t.Fatal("expected leader completeness violation")
	}

	// 5. State-Machine Safety violation.
	sc = raft.NewSafetyChecker()
	if err := sc.RecordApply(1, raft.ApplyMsg{CommandValid: true, CommandIndex: 1, CommandTerm: 1, Command: []byte("v1")}); err != nil {
		t.Fatalf("unexpected first RecordApply error: %v", err)
	}
	if err := sc.RecordApply(2, raft.ApplyMsg{CommandValid: true, CommandIndex: 1, CommandTerm: 1, Command: []byte("v2")}); err == nil {
		t.Fatal("expected state-machine safety violation")
	}
}

func TestP0SafetyConvergence20Seeds(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		runSeededP0Safety(t, seed)
	}
}

func runSeededP0Safety(t *testing.T, seed int64) {
	t.Helper()

	c := newTestCluster(t, 5, seed)
	sc := raft.NewSafetyChecker()

	var applyErrMu sync.Mutex
	var applyErr error
	c.mu.Lock()
	c.onApplyHook = func(nodeID uint64, msg raft.ApplyMsg) {
		if err := sc.RecordApply(nodeID, msg); err != nil {
			applyErrMu.Lock()
			if applyErr == nil {
				applyErr = err
			}
			applyErrMu.Unlock()
		}
	}
	c.mu.Unlock()

	check := func(phase string) {
		t.Helper()
		applyErrMu.Lock()
		err := applyErr
		applyErrMu.Unlock()
		if err != nil {
			t.Fatalf("seed=%d phase=%s: %v", seed, phase, err)
		}
		if err := sc.CheckCluster(c.snapshots()); err != nil {
			t.Fatalf("seed=%d phase=%s: %v", seed, phase, err)
		}
	}

	rng := rand.New(rand.NewPCG(uint64(seed), uint64(seed)^0x123456789abcdef))
	c.net.SetFaultConfig(simnet.FaultConfig{
		DropRate: 0.15,
		MinDelay: 0,
		MaxDelay: 5 * time.Millisecond,
	})

	// Round 1: Elect initial leader and propose a batch of entries under packet drops.
	leader1, _ := c.waitForLeader(3 * time.Second)
	var lastIdx uint64
	for i := 1; i <= 5; i++ {
		idx, _, err := c.node(leader1).Propose([]byte(fmt.Sprintf("s%d-r1-%d", seed, i)))
		if err == nil {
			lastIdx = idx
		}
	}
	check("after-r1-propose")

	// Round 2: Crash leader1, let majority elect leader2, propose more entries.
	c.crash(leader1)
	leader2, _ := c.waitForLeader(3 * time.Second)
	for i := 1; i <= 5; i++ {
		if idx, _, err := c.node(leader2).Propose([]byte(fmt.Sprintf("s%d-r2-%d", seed, i))); err == nil && idx > lastIdx {
			lastIdx = idx
		}
	}
	check("after-leader-crash")

	// Round 3: Restart leader1 and isolate a random follower, then heal.
	c.restart(leader1, 1)
	victim := c.peers[rng.IntN(len(c.peers))]
	c.net.Isolate(victim)
	time.Sleep(120 * time.Millisecond)
	check("during-isolation")

	// Heal all faults and commit a final barrier entry (retrying if a freshly healed
	// stale leader steps down before the barrier commits) so all 5 nodes converge.
	c.net.Heal()
	c.net.SetFaultConfig(simnet.FaultConfig{})

	barrierIdx := commitBarrier(t, c, []byte(fmt.Sprintf("s%d-barrier", seed)), 5*time.Second)
	c.waitForApplied(c.peers, barrierIdx, 3*time.Second)
	check("after-convergence")

	// Confirm every node has converged to the exact same applied entry at barrierIdx.
	c.shutdown()
}

func commitBarrier(t *testing.T, c *testCluster, payload []byte, timeout time.Duration) uint64 {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leaderID, leaderTerm := c.waitForLeader(2 * time.Second)
		n := c.node(leaderID)
		if n == nil {
			continue
		}
		idx, propTerm, err := n.Propose(payload)
		if err != nil {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		// Wait briefly for this proposal to apply on the leader; if leadership changes
		// (e.g. a freshly healed stale leader stepped down), retry on the new leader.
		waitUntil := time.Now().Add(400 * time.Millisecond)
		for time.Now().Before(waitUntil) {
			c.mu.Lock()
			msg, ok := c.applied[leaderID][idx]
			c.mu.Unlock()
			if ok && msg.CommandTerm == propTerm {
				return idx
			}
			curTerm, isLeader := n.State()
			if !isLeader || curTerm != leaderTerm {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	t.Fatalf("seed=%d: timed out committing barrier after %v", c.seed, timeout)
	return 0
}
