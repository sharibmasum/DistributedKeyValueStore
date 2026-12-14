package integration

import (
	"testing"
	"time"
)

func TestInitialElection3And5Nodes(t *testing.T) {
	for _, n := range []int{3, 5} {
		c := newTestCluster(t, n, int64(100+n))
		leader, term := c.waitForLeader(2 * time.Second)
		if leader == 0 || term == 0 {
			t.Fatalf("%d-node cluster elected invalid leader=%d term=%d", n, leader, term)
		}

		// Leadership should remain stable without unnecessary term churn.
		time.Sleep(250 * time.Millisecond)
		leaderAfter, termAfter := c.waitForLeader(1 * time.Second)
		if leaderAfter != leader || termAfter != term {
			t.Fatalf("%d-node cluster churned: before=(%d,t%d) after=(%d,t%d)", n, leader, term, leaderAfter, termAfter)
		}
	}
}

func TestReElectionAfterLeaderCrash(t *testing.T) {
	c := newTestCluster(t, 3, 202)
	leader1, term1 := c.waitForLeader(2 * time.Second)

	c.crash(leader1)

	leader2, term2 := c.waitForLeader(2 * time.Second)
	if leader2 == leader1 {
		t.Fatalf("crashed node %d still reported as leader", leader1)
	}
	if term2 <= term1 {
		t.Fatalf("expected new leader term > %d, got %d", term1, term2)
	}

	// Bring old leader back; it should rejoin as follower without disrupting the cluster.
	c.restart(leader1, 1)
	time.Sleep(200 * time.Millisecond)
	leader3, _ := c.waitForLeader(2 * time.Second)
	if leader3 == 0 {
		t.Fatal("expected valid leader after restarting old leader")
	}
}

func TestMinorityPartitionElectsNoLeader(t *testing.T) {
	c := newTestCluster(t, 5, 303)
	leader1, _ := c.waitForLeader(2 * time.Second)

	// Put the current leader + 1 follower in a minority of 2, and the other 3 in a majority.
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

	// Majority side must elect a new leader.
	majLeader, majTerm := c.waitForLeaderAmong(majority, 2*time.Second)
	if majLeader == 0 || majTerm == 0 {
		t.Fatal("majority partition failed to elect a leader")
	}

	// Crash old leader inside minority; remaining single node cannot elect a leader.
	c.crash(leader1)
	c.assertNoLeaderAmong(minority, 300*time.Millisecond)

	// Heal partition and restart crashed node; cluster converges to one leader.
	c.net.Heal()
	c.restart(leader1, 1)
	finalLeader, _ := c.waitForLeader(2 * time.Second)
	if finalLeader == 0 {
		t.Fatal("cluster failed to converge after partition heal")
	}
}

func TestSeededElectionStability20Seeds(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		c := newTestCluster(t, 3, seed)
		leader1, term1 := c.waitForLeader(2 * time.Second)
		c.crash(leader1)
		leader2, term2 := c.waitForLeader(2 * time.Second)
		if leader2 == leader1 || term2 <= term1 {
			t.Fatalf("seed=%d: failover failed: old=(%d,t%d) new=(%d,t%d)", seed, leader1, term1, leader2, term2)
		}
		c.shutdown()
	}
}
