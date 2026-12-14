package raft

import (
	"context"
	"testing"
)

// memoryStore is a minimal in-package Storage stub for unit testing pkg/raft
// without importing pkg/storage (which imports pkg/raft).
type memoryStore struct {
	meta HardState
	log  []LogEntry
	snap Snapshot
}

func (m *memoryStore) SaveMeta(s HardState) error {
	m.meta = s
	return nil
}
func (m *memoryStore) LoadMeta() (HardState, error) { return m.meta, nil }
func (m *memoryStore) AppendLog(entries []LogEntry) error {
	m.log = append(m.log, entries...)
	return nil
}
func (m *memoryStore) TruncateLogFrom(index uint64) error {
	for i, e := range m.log {
		if e.Index >= index {
			m.log = m.log[:i]
			break
		}
	}
	return nil
}
func (m *memoryStore) LoadLog() ([]LogEntry, error) { return m.log, nil }
func (m *memoryStore) SaveSnapshot(s Snapshot) error {
	m.snap = s
	return nil
}
func (m *memoryStore) LoadSnapshot() (Snapshot, error) { return m.snap, nil }
func (m *memoryStore) Close() error                    { return nil }

func TestRaftLogSentinelIndexing(t *testing.T) {
	l := newRaftLog(10, 3, []LogEntry{
		{Index: 11, Term: 3, Command: []byte("a")},
		{Index: 12, Term: 4, Command: []byte("b")},
		{Index: 13, Term: 4, Command: []byte("c")},
	})

	if l.baseIndex() != 10 || l.baseTerm() != 3 {
		t.Fatalf("base = (%d,%d), want (10,3)", l.baseIndex(), l.baseTerm())
	}
	if l.lastIndex() != 13 || l.lastTerm() != 4 {
		t.Fatalf("last = (%d,%d), want (13,4)", l.lastIndex(), l.lastTerm())
	}
	if term, ok := l.termAt(10); !ok || term != 3 {
		t.Fatalf("termAt(10) = (%d,%v), want (3,true)", term, ok)
	}
	if _, ok := l.termAt(9); ok {
		t.Fatal("expected termAt(9) below sentinel to return false")
	}
	if first := l.firstIndexOfTerm(4, 13); first != 12 {
		t.Fatalf("firstIndexOfTerm(4, 13) = %d, want 12", first)
	}

	l.truncateFrom(12)
	if l.lastIndex() != 11 || l.lastTerm() != 3 {
		t.Fatalf("after truncateFrom(12), last = (%d,%d), want (11,3)", l.lastIndex(), l.lastTerm())
	}
}

func TestRequestVoteTermStepDownAndSingleVotePerTerm(t *testing.T) {
	store := &memoryStore{
		meta: HardState{CurrentTerm: 2, VotedFor: 0},
	}
	node, err := NewNode(Config{
		ID:      1,
		Peers:   []uint64{1, 2, 3},
		Storage: store,
		Seed:    1,
	})
	if err != nil {
		t.Fatalf("NewNode failed: %v", err)
	}
	defer node.Stop()

	// Stale term rejected.
	rep := node.HandleRequestVote(context.Background(), RequestVoteArgs{
		Term:        1,
		CandidateID: 2,
	})
	if rep.VoteGranted || rep.Term != 2 {
		t.Fatalf("stale term reply = %+v, want VoteGranted=false, Term=2", rep)
	}

	// First candidate in term 2 gets vote and state is persisted.
	rep = node.HandleRequestVote(context.Background(), RequestVoteArgs{
		Term:        2,
		CandidateID: 2,
	})
	if !rep.VoteGranted || rep.Term != 2 {
		t.Fatalf("first candidate reply = %+v, want granted", rep)
	}
	if store.meta.CurrentTerm != 2 || store.meta.VotedFor != 2 {
		t.Fatalf("persisted meta = %+v, want {2, 2}", store.meta)
	}

	// Different candidate in same term 2 is rejected.
	rep = node.HandleRequestVote(context.Background(), RequestVoteArgs{
		Term:        2,
		CandidateID: 3,
	})
	if rep.VoteGranted {
		t.Fatalf("expected second candidate in same term to be rejected, got %+v", rep)
	}

	// Idempotent retry from candidate 2 in same term 2 succeeds.
	rep = node.HandleRequestVote(context.Background(), RequestVoteArgs{
		Term:        2,
		CandidateID: 2,
	})
	if !rep.VoteGranted {
		t.Fatalf("expected idempotent retry from candidate 2 to succeed")
	}

	// Higher term 3 steps down, clears votedFor, and grants vote to candidate 3.
	rep = node.HandleRequestVote(context.Background(), RequestVoteArgs{
		Term:        3,
		CandidateID: 3,
	})
	if !rep.VoteGranted || rep.Term != 3 {
		t.Fatalf("higher term reply = %+v, want granted in term 3", rep)
	}
	if store.meta.CurrentTerm != 3 || store.meta.VotedFor != 3 {
		t.Fatalf("persisted meta after step-down = %+v, want {3, 3}", store.meta)
	}
}

func TestRequestVoteLogUpToDateRestriction(t *testing.T) {
	store := &memoryStore{
		meta: HardState{CurrentTerm: 3},
		log: []LogEntry{
			{Index: 1, Term: 1},
			{Index: 2, Term: 2},
			{Index: 3, Term: 2},
		},
	}
	node, err := NewNode(Config{
		ID:      1,
		Peers:   []uint64{1, 2, 3},
		Storage: store,
		Seed:    2,
	})
	if err != nil {
		t.Fatalf("NewNode failed: %v", err)
	}
	defer node.Stop()

	// Older lastLogTerm rejected even if candidate log is longer.
	rep := node.HandleRequestVote(context.Background(), RequestVoteArgs{
		Term:         4,
		CandidateID:  2,
		LastLogIndex: 10,
		LastLogTerm:  1,
	})
	if rep.VoteGranted {
		t.Fatal("granted vote to candidate with older lastLogTerm")
	}

	// Same lastLogTerm but shorter log rejected.
	rep = node.HandleRequestVote(context.Background(), RequestVoteArgs{
		Term:         4,
		CandidateID:  2,
		LastLogIndex: 2,
		LastLogTerm:  2,
	})
	if rep.VoteGranted {
		t.Fatal("granted vote to candidate with same lastLogTerm but shorter log")
	}

	// Higher lastLogTerm granted even if candidate log is shorter.
	rep = node.HandleRequestVote(context.Background(), RequestVoteArgs{
		Term:         5,
		CandidateID:  3,
		LastLogIndex: 1,
		LastLogTerm:  3,
	})
	if !rep.VoteGranted {
		t.Fatal("rejected candidate with strictly higher lastLogTerm")
	}
}
