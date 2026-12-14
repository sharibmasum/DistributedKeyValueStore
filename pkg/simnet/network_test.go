package simnet

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
)

type stubHandler struct {
	mu             sync.Mutex
	onAppend       func(raft.AppendEntriesArgs) raft.AppendEntriesReply
	onVote         func(raft.RequestVoteArgs) raft.RequestVoteReply
	onInstallSnap  func(raft.InstallSnapshotArgs) raft.InstallSnapshotReply
	receivedAppend []raft.AppendEntriesArgs
	receivedSnap   []raft.InstallSnapshotArgs
}

func (s *stubHandler) HandleRequestVote(_ context.Context, args raft.RequestVoteArgs) raft.RequestVoteReply {
	s.mu.Lock()
	fn := s.onVote
	s.mu.Unlock()
	if fn != nil {
		return fn(args)
	}
	return raft.RequestVoteReply{Term: args.Term, VoteGranted: true}
}

func (s *stubHandler) HandleAppendEntries(_ context.Context, args raft.AppendEntriesArgs) raft.AppendEntriesReply {
	s.mu.Lock()
	s.receivedAppend = append(s.receivedAppend, args)
	fn := s.onAppend
	s.mu.Unlock()
	if fn != nil {
		return fn(args)
	}
	return raft.AppendEntriesReply{Term: args.Term, Success: true}
}

func (s *stubHandler) HandleInstallSnapshot(_ context.Context, args raft.InstallSnapshotArgs) raft.InstallSnapshotReply {
	s.mu.Lock()
	s.receivedSnap = append(s.receivedSnap, args)
	fn := s.onInstallSnap
	s.mu.Unlock()
	if fn != nil {
		return fn(args)
	}
	return raft.InstallSnapshotReply{Term: args.Term}
}

func TestDeepCopyIsolation(t *testing.T) {
	net := New(1)
	h2 := &stubHandler{
		onAppend: func(args raft.AppendEntriesArgs) raft.AppendEntriesReply {
			// Mutate receiver's slice in place; caller must not observe this.
			args.Entries[0].Command[0] = 'X'
			return raft.AppendEntriesReply{Term: args.Term, Success: true}
		},
		onInstallSnap: func(args raft.InstallSnapshotArgs) raft.InstallSnapshotReply {
			args.Data[0] = 0xFF
			return raft.InstallSnapshotReply{Term: args.Term}
		},
	}

	t1 := net.Register(1, &stubHandler{})
	net.Register(2, h2)

	origCmd := []byte("put k=v")
	aeArgs := raft.AppendEntriesArgs{
		Term: 3,
		Entries: []raft.LogEntry{
			{Index: 1, Term: 3, Command: origCmd},
		},
	}
	if _, err := t1.SendAppendEntries(context.Background(), 2, aeArgs); err != nil {
		t.Fatalf("SendAppendEntries failed: %v", err)
	}
	if !bytes.Equal(origCmd, []byte("put k=v")) {
		t.Fatalf("caller command mutated across node boundary: got %q", origCmd)
	}

	origSnap := []byte{1, 2, 3, 4}
	snapArgs := raft.InstallSnapshotArgs{
		Term: 3,
		Data: origSnap,
		Done: true,
	}
	if _, err := t1.SendInstallSnapshot(context.Background(), 2, snapArgs); err != nil {
		t.Fatalf("SendInstallSnapshot failed: %v", err)
	}
	if !bytes.Equal(origSnap, []byte{1, 2, 3, 4}) {
		t.Fatalf("caller snapshot mutated across node boundary: got %v", origSnap)
	}
}

func TestSeededDeterministicDrops(t *testing.T) {
	const seed int64 = 42
	const trials = 100

	runSequence := func(s int64) []bool {
		net := New(s)
		net.SetFaultConfig(FaultConfig{DropRate: 0.35})
		t1 := net.Register(1, &stubHandler{})
		net.Register(2, &stubHandler{})

		outcomes := make([]bool, trials)
		for i := 0; i < trials; i++ {
			_, err := t1.SendRequestVote(context.Background(), 2, raft.RequestVoteArgs{
				Term:        uint64(i + 1),
				CandidateID: 1,
			})
			outcomes[i] = (err == nil)
		}
		return outcomes
	}

	runA := runSequence(seed)
	runB := runSequence(seed)

	delivered := 0
	for i := range runA {
		if runA[i] != runB[i] {
			t.Fatalf("non-deterministic drop sequence at trial %d for seed %d", i, seed)
		}
		if runA[i] {
			delivered++
		}
	}
	if delivered == 0 || delivered == trials {
		t.Fatalf("expected mixed deliveries and drops at DropRate=0.35, got %d/%d delivered", delivered, trials)
	}
}

func TestPartitionAsymmetricBlockAndHeal(t *testing.T) {
	net := New(7)
	t1 := net.Register(1, &stubHandler{})
	t2 := net.Register(2, &stubHandler{})
	t3 := net.Register(3, &stubHandler{})

	// Symmetric partition: {1} vs {2, 3}.
	net.Partition([]uint64{1}, []uint64{2, 3})

	if _, err := t1.SendRequestVote(context.Background(), 2, raft.RequestVoteArgs{Term: 1}); !errors.Is(err, raft.ErrPeerUnreachable) {
		t.Fatalf("expected ErrPeerUnreachable across partition 1->2, got %v", err)
	}
	if _, err := t2.SendRequestVote(context.Background(), 1, raft.RequestVoteArgs{Term: 1}); !errors.Is(err, raft.ErrPeerUnreachable) {
		t.Fatalf("expected ErrPeerUnreachable across partition 2->1, got %v", err)
	}
	if _, err := t2.SendRequestVote(context.Background(), 3, raft.RequestVoteArgs{Term: 1}); err != nil {
		t.Fatalf("expected 2->3 to succeed inside same partition, got %v", err)
	}

	net.Heal()
	if _, err := t1.SendRequestVote(context.Background(), 2, raft.RequestVoteArgs{Term: 2}); err != nil {
		t.Fatalf("expected 1->2 to succeed after Heal, got %v", err)
	}

	// Asymmetric block: 2->1 blocked (so 1->2 request reaches 2, but reply 2->1 is dropped).
	net.BlockLink(2, 1)
	if _, err := t1.SendRequestVote(context.Background(), 2, raft.RequestVoteArgs{Term: 3}); !errors.Is(err, raft.ErrPeerUnreachable) {
		t.Fatalf("expected ErrPeerUnreachable when reply link 2->1 is blocked, got %v", err)
	}
	if _, err := t3.SendRequestVote(context.Background(), 1, raft.RequestVoteArgs{Term: 3}); err != nil {
		t.Fatalf("expected unaffected link 3->1 to succeed, got %v", err)
	}

	net.UnblockLink(2, 1)
	if _, err := t1.SendRequestVote(context.Background(), 2, raft.RequestVoteArgs{Term: 4}); err != nil {
		t.Fatalf("expected 1->2 to succeed after UnblockLink, got %v", err)
	}

	// Isolate node 3 completely.
	net.Isolate(3)
	if _, err := t3.SendRequestVote(context.Background(), 1, raft.RequestVoteArgs{Term: 5}); !errors.Is(err, raft.ErrPeerUnreachable) {
		t.Fatalf("expected isolated node 3->1 to fail, got %v", err)
	}
	if _, err := t1.SendRequestVote(context.Background(), 3, raft.RequestVoteArgs{Term: 5}); !errors.Is(err, raft.ErrPeerUnreachable) {
		t.Fatalf("expected 1->3 to fail while 3 is isolated, got %v", err)
	}
}

func TestCrashNodeDropsInFlightAndRestartRecovers(t *testing.T) {
	net := New(99)
	net.SetFaultConfig(FaultConfig{
		MinDelay: 25 * time.Millisecond,
		MaxDelay: 25 * time.Millisecond,
	})

	t1 := net.Register(1, &stubHandler{})
	net.Register(2, &stubHandler{})

	errCh := make(chan error, 1)
	go func() {
		_, err := t1.SendRequestVote(context.Background(), 2, raft.RequestVoteArgs{Term: 1})
		errCh <- err
	}()

	time.Sleep(5 * time.Millisecond)
	net.CrashNode(2)

	if err := <-errCh; !errors.Is(err, raft.ErrPeerUnreachable) {
		t.Fatalf("expected in-flight RPC to crashed node to fail with ErrPeerUnreachable, got %v", err)
	}

	// Restart node 2 and verify traffic succeeds again.
	net.SetFaultConfig(FaultConfig{})
	net.RestartNode(2, &stubHandler{})
	if _, err := t1.SendRequestVote(context.Background(), 2, raft.RequestVoteArgs{Term: 2}); err != nil {
		t.Fatalf("expected RPC after RestartNode to succeed, got %v", err)
	}
}

func TestContextCancellationDuringDelay(t *testing.T) {
	net := New(13)
	net.SetFaultConfig(FaultConfig{
		MinDelay: 200 * time.Millisecond,
		MaxDelay: 200 * time.Millisecond,
	})
	t1 := net.Register(1, &stubHandler{})
	net.Register(2, &stubHandler{})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	_, err := t1.SendAppendEntries(ctx, 2, raft.AppendEntriesArgs{Term: 1})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
}

func TestConcurrentRPCsRaceClean(t *testing.T) {
	net := New(2026)
	net.SetFaultConfig(FaultConfig{
		DropRate: 0.1,
		MinDelay: 0,
		MaxDelay: 2 * time.Millisecond,
	})

	transports := make([]raft.Transport, 4)
	for i := uint64(1); i <= 3; i++ {
		transports[i] = net.Register(i, &stubHandler{})
	}

	var wg sync.WaitGroup
	for from := uint64(1); from <= 3; from++ {
		for to := uint64(1); to <= 3; to++ {
			if from == to {
				continue
			}
			wg.Add(1)
			go func(f, dst uint64) {
				defer wg.Done()
				for i := 0; i < 20; i++ {
					_, _ = transports[f].SendAppendEntries(context.Background(), dst, raft.AppendEntriesArgs{
						Term: uint64(i),
						Entries: []raft.LogEntry{
							{Index: uint64(i + 1), Term: uint64(i), Command: []byte("cmd")},
						},
					})
				}
			}(from, to)
		}
	}
	wg.Wait()

	stats := net.Stats()
	if stats.Sent != 120 {
		t.Fatalf("Stats().Sent = %d, want 120", stats.Sent)
	}
	if stats.Delivered+stats.Dropped != stats.Sent {
		t.Fatalf("Delivered(%d) + Dropped(%d) != Sent(%d)", stats.Delivered, stats.Dropped, stats.Sent)
	}
}
