package integration

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
)

func TestBasicLogReplication3And5Nodes(t *testing.T) {
	for _, n := range []int{3, 5} {
		c := newTestCluster(t, n, int64(400+n))
		leaderID, _ := c.waitForLeader(2 * time.Second)

		const numCmds = 20
		for i := 1; i <= numCmds; i++ {
			payload := []byte(fmt.Sprintf("cmd-%d", i))
			idx, _, err := c.node(leaderID).Propose(payload)
			if err != nil {
				t.Fatalf("%d-node Propose(%d) failed: %v", n, i, err)
			}
			if idx != uint64(i) {
				t.Fatalf("%d-node Propose(%d) index = %d, want %d", n, i, idx, i)
			}
		}

		// Every node must apply all 20 entries identically.
		for i := uint64(1); i <= numCmds; i++ {
			msgs := c.waitForApplied(c.peers, i, 2*time.Second)
			want := []byte(fmt.Sprintf("cmd-%d", i))
			for id, msg := range msgs {
				if !bytes.Equal(msg.Command, want) {
					t.Fatalf("node %d applied %q at index %d, want %q", id, msg.Command, i, want)
				}
			}
		}
	}
}

func TestProposeRejectedOnFollower(t *testing.T) {
	c := newTestCluster(t, 3, 450)
	leaderID, _ := c.waitForLeader(2 * time.Second)

	var followerID uint64
	for _, id := range c.peers {
		if id != leaderID {
			followerID = id
			break
		}
	}

	_, _, err := c.node(followerID).Propose([]byte("nope"))
	if !errors.Is(err, raft.ErrNotLeader) {
		t.Fatalf("follower Propose err = %v, want ErrNotLeader", err)
	}
}

func TestFollowerCatchUpAfterPartition(t *testing.T) {
	c := newTestCluster(t, 3, 501)
	leaderID, _ := c.waitForLeader(2 * time.Second)

	var isolated uint64
	var majority []uint64
	for _, id := range c.peers {
		if id != leaderID && isolated == 0 {
			isolated = id
		} else {
			majority = append(majority, id)
		}
	}

	c.net.Isolate(isolated)

	const numCmds = 15
	for i := 1; i <= numCmds; i++ {
		if _, _, err := c.node(leaderID).Propose([]byte(fmt.Sprintf("val-%d", i))); err != nil {
			t.Fatalf("Propose(%d) on majority leader failed: %v", i, err)
		}
	}
	c.waitForApplied(majority, numCmds, 2*time.Second)

	// Isolated follower must not have applied anything while partitioned.
	if got := c.appliedCount(isolated); got != 0 {
		t.Fatalf("isolated node applied %d entries while partitioned, want 0", got)
	}

	// Heal partition; isolated follower must catch up to index 15.
	c.net.Heal()
	msgs := c.waitForApplied(c.peers, numCmds, 2*time.Second)
	want := []byte(fmt.Sprintf("val-%d", numCmds))
	if !bytes.Equal(msgs[isolated].Command, want) {
		t.Fatalf("recovered follower applied %q at index %d, want %q", msgs[isolated].Command, numCmds, want)
	}
}

func TestConflictingUncommittedSuffixTruncation(t *testing.T) {
	c := newTestCluster(t, 5, 601)
	leader1, _ := c.waitForLeader(2 * time.Second)

	// Commit index 1 across all 5 nodes first.
	if _, _, err := c.node(leader1).Propose([]byte("base-1")); err != nil {
		t.Fatalf("Propose base-1 failed: %v", err)
	}
	c.waitForApplied(c.peers, 1, 2*time.Second)

	// Isolate old leader1; propose 5 divergent uncommitted entries to it.
	var majority []uint64
	for _, id := range c.peers {
		if id != leader1 {
			majority = append(majority, id)
		}
	}
	c.net.Isolate(leader1)

	for i := 0; i < 5; i++ {
		_, _, _ = c.node(leader1).Propose([]byte(fmt.Sprintf("stale-%d", i)))
	}

	// Majority elects a new leader and commits 3 entries at indices 2..4.
	leader2, _ := c.waitForLeaderAmong(majority, 2*time.Second)
	for i := 2; i <= 4; i++ {
		if _, _, err := c.node(leader2).Propose([]byte(fmt.Sprintf("real-%d", i))); err != nil {
			t.Fatalf("Propose real-%d failed: %v", i, err)
		}
	}
	c.waitForApplied(majority, 4, 2*time.Second)

	// Heal partition; leader1 must step down, truncate stale-0..4, and apply real-2..4.
	c.net.Heal()
	for idx := uint64(2); idx <= 4; idx++ {
		msgs := c.waitForApplied(c.peers, idx, 2*time.Second)
		want := []byte(fmt.Sprintf("real-%d", idx))
		if !bytes.Equal(msgs[leader1].Command, want) {
			t.Fatalf("old leader applied %q at index %d, want %q", msgs[leader1].Command, idx, want)
		}
	}
}

func TestFigure8CommitSafetyRule(t *testing.T) {
	// Exercise Raft §5.4.2: an entry from an older term replicated to a minority,
	// followed by leader failovers, must never be committed out-of-order or lost
	// once a current-term entry commits.
	c := newTestCluster(t, 5, 707)
	leader1, _ := c.waitForLeader(2 * time.Second)

	// Commit entry 1 across all nodes.
	if _, _, err := c.node(leader1).Propose([]byte("init")); err != nil {
		t.Fatalf("Propose init failed: %v", err)
	}
	c.waitForApplied(c.peers, 1, 2*time.Second)

	// Partition leader1 with just 1 follower (size 2 minority) vs 3 others (majority).
	var minority, majority []uint64
	minority = append(minority, leader1)
	for _, id := range c.peers {
		if id == leader1 {
			continue
		}
		if len(minority) < 2 {
			minority = append(minority, id)
		} else {
			majority = append(majority, id)
		}
	}
	c.net.Partition(minority, majority)

	// Old leader1 appends an entry in its old term (replicated only on minority size 2).
	_, _, _ = c.node(leader1).Propose([]byte("old-term-uncommitted"))
	time.Sleep(100 * time.Millisecond)

	// Majority elects a new leader and commits a new entry in the higher term.
	leader2, _ := c.waitForLeaderAmong(majority, 2*time.Second)
	if _, _, err := c.node(leader2).Propose([]byte("new-term-committed")); err != nil {
		t.Fatalf("Propose new-term-committed failed: %v", err)
	}
	c.waitForApplied(majority, 2, 2*time.Second)

	// Heal partition: all 5 nodes must agree on "new-term-committed" at index 2.
	c.net.Heal()
	msgs := c.waitForApplied(c.peers, 2, 2*time.Second)
	for id, msg := range msgs {
		if !bytes.Equal(msg.Command, []byte("new-term-committed")) {
			t.Fatalf("node %d applied %q at index 2, want new-term-committed", id, msg.Command)
		}
	}
}
