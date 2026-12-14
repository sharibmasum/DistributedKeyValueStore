package integration

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/storage"
)

func TestDiskCrashRestartLeaderAndFollower(t *testing.T) {
	for _, useDisk := range []bool{false, true} {
		name := "mem"
		if useDisk {
			name = "disk"
		}
		t.Run(name, func(t *testing.T) {
			var c *testCluster
			if useDisk {
				c = newDiskTestCluster(t, 3, 901)
			} else {
				c = newTestCluster(t, 3, 901)
			}
			sc := raft.NewSafetyChecker()

			leader1, _ := c.waitForLeader(2 * time.Second)
			committed := make(map[uint64][]byte)

			for i := 1; i <= 10; i++ {
				val := []byte(fmt.Sprintf("batch1-%d", i))
				idx := proposeUntilAccepted(t, c, val, 3*time.Second)
				committed[idx] = val
			}
			for idx := range committed {
				c.waitForApplied(c.peers, idx, 3*time.Second)
			}
			if err := sc.CheckCluster(c.snapshots()); err != nil {
				t.Fatalf("safety check before crash failed: %v", err)
			}

			// Crash leader1, elect leader2, commit 10 more entries.
			leader1, _ = c.waitForLeader(3 * time.Second)
			c.crash(leader1)
			c.waitForLeader(3 * time.Second)
			var survivors []uint64
			for _, id := range c.peers {
				if id != leader1 {
					survivors = append(survivors, id)
				}
			}
			for i := 1; i <= 10; i++ {
				val := []byte(fmt.Sprintf("batch2-%d", i))
				idx := proposeUntilAccepted(t, c, val, 3*time.Second)
				committed[idx] = val
			}
			for idx := range committed {
				c.waitForApplied(survivors, idx, 3*time.Second)
			}

			// Restart leader1 from storage; it must recover and apply all 20 committed entries.
			c.restart(leader1, 1)
			for idx, want := range committed {
				msgs := c.waitForApplied(c.peers, idx, 3*time.Second)
				if !bytes.Equal(msgs[leader1].Command, want) {
					t.Fatalf("restarted leader1 applied %q at index %d, want %q", msgs[leader1].Command, idx, want)
				}
			}
			if err := sc.CheckCluster(c.snapshots()); err != nil {
				t.Fatalf("safety check after restart failed: %v", err)
			}
		})
	}
}

func TestDiskFullClusterRestartZeroLostWrites(t *testing.T) {
	c := newDiskTestCluster(t, 3, 955)
	sc := raft.NewSafetyChecker()

	c.waitForLeader(3 * time.Second)
	committed := make(map[uint64][]byte)

	for i := 1; i <= 12; i++ {
		val := []byte(fmt.Sprintf("durable-%d", i))
		idx := proposeUntilAccepted(t, c, val, 3*time.Second)
		committed[idx] = val
	}
	for idx := range committed {
		c.waitForApplied(c.peers, idx, 3*time.Second)
	}
	if err := sc.CheckCluster(c.snapshots()); err != nil {
		t.Fatalf("safety check before full crash failed: %v", err)
	}

	// Crash every single node in the cluster (total power loss).
	for _, id := range c.peers {
		c.crash(id)
	}

	// Reboot every node from its DiskStorage directory.
	for _, id := range c.peers {
		c.restart(id, 2)
	}

	// New leader must be elected and all 12 committed writes must be replayed on every node.
	c.waitForLeader(3 * time.Second)
	postVal := []byte("after-full-reboot")
	postIdx := proposeUntilAccepted(t, c, postVal, 3*time.Second)
	committed[postIdx] = postVal

	for idx, want := range committed {
		msgs := c.waitForApplied(c.peers, idx, 3*time.Second)
		for _, id := range c.peers {
			if !bytes.Equal(msgs[id].Command, want) {
				t.Fatalf("node %d after full reboot applied %q at index %d, want %q", id, msgs[id].Command, idx, want)
			}
		}
	}
	if err := sc.CheckCluster(c.snapshots()); err != nil {
		t.Fatalf("safety check after full reboot failed: %v", err)
	}
}

func TestPersistedVotedForPreventsDoubleVoteAfterCrash(t *testing.T) {
	dir := t.TempDir()

	ds1, err := storage.OpenDisk(dir)
	if err != nil {
		t.Fatalf("OpenDisk failed: %v", err)
	}
	n1, err := raft.NewNode(raft.Config{
		ID:      1,
		Peers:   []uint64{1, 2, 3},
		Storage: ds1,
		Seed:    1,
	})
	if err != nil {
		t.Fatalf("NewNode 1 failed: %v", err)
	}

	rep := n1.HandleRequestVote(context.Background(), raft.RequestVoteArgs{
		Term:        4,
		CandidateID: 2,
	})
	if !rep.VoteGranted {
		t.Fatalf("expected vote grant to candidate 2 in term 4, got %+v", rep)
	}
	n1.Stop()
	_ = ds1.Close()

	// Reboot node 1 from the same disk directory.
	ds2, err := storage.OpenDisk(dir)
	if err != nil {
		t.Fatalf("reopen OpenDisk failed: %v", err)
	}
	defer ds2.Close()

	n2, err := raft.NewNode(raft.Config{
		ID:      1,
		Peers:   []uint64{1, 2, 3},
		Storage: ds2,
		Seed:    2,
	})
	if err != nil {
		t.Fatalf("NewNode 2 failed: %v", err)
	}
	defer n2.Stop()

	// Candidate 3 in the same term 4 MUST be rejected.
	rep3 := n2.HandleRequestVote(context.Background(), raft.RequestVoteArgs{
		Term:        4,
		CandidateID: 3,
	})
	if rep3.VoteGranted {
		t.Fatalf("double-voted for candidate 3 in term 4 after crash/restart!")
	}
}

func proposeUntilAccepted(t *testing.T, c *testCluster, val []byte, timeout time.Duration) uint64 {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		lid, _ := c.waitForLeader(2 * time.Second)
		n := c.node(lid)
		if n == nil {
			continue
		}
		idx, _, err := n.Propose(val)
		if err == nil {
			return idx
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out proposing %q after %v", val, timeout)
	return 0
}
