package storage

import (
	"bytes"
	"testing"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
)

func TestMemStorageMetaRoundTrip(t *testing.T) {
	s := NewMemStorage()

	got, err := s.LoadMeta()
	if err != nil {
		t.Fatalf("LoadMeta empty failed: %v", err)
	}
	if got != (HardState{}) {
		t.Fatalf("initial HardState = %+v, want zero", got)
	}

	want := HardState{CurrentTerm: 4, VotedFor: 2}
	if err := s.SaveMeta(want); err != nil {
		t.Fatalf("SaveMeta failed: %v", err)
	}
	got, err = s.LoadMeta()
	if err != nil {
		t.Fatalf("LoadMeta failed: %v", err)
	}
	if got != want {
		t.Fatalf("LoadMeta = %+v, want %+v", got, want)
	}
}

func TestMemStorageLogAppendTruncateAndDeepCopy(t *testing.T) {
	s := NewMemStorage()

	cmd1 := []byte("put a=1")
	cmd2 := []byte("put b=2")
	cmd3 := []byte("del a")

	err := s.AppendLog([]raft.LogEntry{
		{Index: 1, Term: 1, Command: cmd1},
		{Index: 2, Term: 1, Command: cmd2},
		{Index: 3, Term: 2, Command: cmd3},
	})
	if err != nil {
		t.Fatalf("AppendLog failed: %v", err)
	}

	// Mutating caller slice must not corrupt stored log.
	cmd1[0] = 'X'

	entries, err := s.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog failed: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("len(LoadLog) = %d, want 3", len(entries))
	}
	if !bytes.Equal(entries[0].Command, []byte("put a=1")) {
		t.Fatalf("stored entry mutated by caller: got %q", entries[0].Command)
	}

	// Mutating returned slice must not corrupt stored log.
	entries[1].Command[0] = 'Y'
	entriesAgain, _ := s.LoadLog()
	if !bytes.Equal(entriesAgain[1].Command, []byte("put b=2")) {
		t.Fatalf("stored entry mutated via LoadLog slice: got %q", entriesAgain[1].Command)
	}

	// Truncating beyond end is a no-op.
	if err := s.TruncateLogFrom(99); err != nil {
		t.Fatalf("TruncateLogFrom(99) failed: %v", err)
	}
	entries, _ = s.LoadLog()
	if len(entries) != 3 {
		t.Fatalf("len after no-op truncate = %d, want 3", len(entries))
	}

	// Truncate from index 2 removes index 2 and 3.
	if err := s.TruncateLogFrom(2); err != nil {
		t.Fatalf("TruncateLogFrom(2) failed: %v", err)
	}
	entries, _ = s.LoadLog()
	if len(entries) != 1 || entries[0].Index != 1 {
		t.Fatalf("after TruncateLogFrom(2), got %+v, want only index 1", entries)
	}
}

func TestMemStorageSnapshotCompactionAndDeepCopy(t *testing.T) {
	s := NewMemStorage()
	_ = s.AppendLog([]raft.LogEntry{
		{Index: 1, Term: 1, Command: []byte("c1")},
		{Index: 2, Term: 1, Command: []byte("c2")},
		{Index: 3, Term: 2, Command: []byte("c3")},
		{Index: 4, Term: 2, Command: []byte("c4")},
	})

	snapBytes := []byte("kv-snapshot-payload")
	if err := s.SaveSnapshot(Snapshot{
		LastIncludedIndex: 2,
		LastIncludedTerm:  1,
		Data:              snapBytes,
	}); err != nil {
		t.Fatalf("SaveSnapshot failed: %v", err)
	}
	snapBytes[0] = 'Z'

	snap, err := s.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot failed: %v", err)
	}
	if snap.LastIncludedIndex != 2 || snap.LastIncludedTerm != 1 {
		t.Fatalf("snapshot metadata = (%d, %d), want (2, 1)", snap.LastIncludedIndex, snap.LastIncludedTerm)
	}
	if !bytes.Equal(snap.Data, []byte("kv-snapshot-payload")) {
		t.Fatalf("snapshot data mutated: got %q", snap.Data)
	}

	// Log entries <= 2 must have been compacted away.
	entries, err := s.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog failed: %v", err)
	}
	if len(entries) != 2 || entries[0].Index != 3 || entries[1].Index != 4 {
		t.Fatalf("expected remaining log indices [3, 4], got %+v", entries)
	}

	// Close must preserve state for simulated node restarts.
	if err := s.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	afterClose, _ := s.LoadSnapshot()
	if afterClose.LastIncludedIndex != 2 {
		t.Fatalf("state lost after Close: %+v", afterClose)
	}
}
