package kv

import (
	"context"
	"testing"
	"time"
)

func TestDeduplicationPreventsStaleRetryOverwrite(t *testing.T) {
	kc := newKVCluster(t, 3, 1101)
	leaderID := kc.waitLeader(2 * time.Second)
	leader := kc.servers[leaderID]

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// Client 10 writes k="first" with SeqNum=1.
	rep := leader.Handle(ctx, ClientRequest{
		Op:       OpPut,
		Key:      "k",
		Value:    "first",
		ClientID: 10,
		SeqNum:   1,
	})
	if rep.Err != OK {
		t.Fatalf("Client 10 Put(1) failed: %+v", rep)
	}

	// Client 20 overwrites k="second" with SeqNum=1.
	rep = leader.Handle(ctx, ClientRequest{
		Op:       OpPut,
		Key:      "k",
		Value:    "second",
		ClientID: 20,
		SeqNum:   1,
	})
	if rep.Err != OK {
		t.Fatalf("Client 20 Put(1) failed: %+v", rep)
	}

	// Client 10 retries the duplicate (ClientID=10, SeqNum=1) request.
	// It must return OK from the dedup cache WITHOUT overwriting "second" with "first".
	rep = leader.Handle(ctx, ClientRequest{
		Op:       OpPut,
		Key:      "k",
		Value:    "first",
		ClientID: 10,
		SeqNum:   1,
	})
	if rep.Err != OK {
		t.Fatalf("duplicate Client 10 Put(1) failed: %+v", rep)
	}

	got := leader.Handle(ctx, ClientRequest{Op: OpGet, Key: "k", ClientID: 99, SeqNum: 1})
	if got.Err != OK || !got.Found || got.Value != "second" {
		t.Fatalf("Get(k) after duplicate retry = %+v, want 'second'", got)
	}
}

func TestDeduplicationSurvivesLeaderFailover(t *testing.T) {
	kc := newKVCluster(t, 3, 1102)
	leader1 := kc.waitLeader(2 * time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	// Client 1 deletes "x" after Client 2 writes "x=v1", then we crash leader1 and
	// replay Client 1's Delete on the new leader after Client 2 writes "x=v2".
	if rep := kc.servers[leader1].Handle(ctx, ClientRequest{
		Op: OpPut, Key: "x", Value: "v1", ClientID: 2, SeqNum: 1,
	}); rep.Err != OK {
		t.Fatalf("Put v1 failed: %+v", rep)
	}
	if rep := kc.servers[leader1].Handle(ctx, ClientRequest{
		Op: OpDelete, Key: "x", ClientID: 1, SeqNum: 1,
	}); rep.Err != OK {
		t.Fatalf("Delete failed: %+v", rep)
	}

	// Crash leader1 and wait for a new leader.
	kc.crashNode(leader1)
	leader2 := kc.waitLeader(2 * time.Second)

	// Client 2 writes "x=v2" on leader2.
	if rep := kc.servers[leader2].Handle(ctx, ClientRequest{
		Op: OpPut, Key: "x", Value: "v2", ClientID: 2, SeqNum: 2,
	}); rep.Err != OK {
		t.Fatalf("Put v2 on leader2 failed: %+v", rep)
	}

	// Duplicate retry of Client 1's Delete(SeqNum=1) arrives at leader2; must be ignored.
	if rep := kc.servers[leader2].Handle(ctx, ClientRequest{
		Op: OpDelete, Key: "x", ClientID: 1, SeqNum: 1,
	}); rep.Err != OK {
		t.Fatalf("duplicate Delete on leader2 failed: %+v", rep)
	}

	got := kc.servers[leader2].Handle(ctx, ClientRequest{Op: OpGet, Key: "x", ClientID: 99, SeqNum: 1})
	if got.Err != OK || !got.Found || got.Value != "v2" {
		t.Fatalf("Get(x) after leader failover + duplicate Delete = %+v, want 'v2'", got)
	}
}
