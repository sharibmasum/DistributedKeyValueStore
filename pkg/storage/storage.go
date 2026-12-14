package storage

import "github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"

// HardState holds the crash-critical Raft metadata that must be persisted
// before responding to any RPC that depends on it (Raft §5.2).
// VotedFor == 0 indicates the node has not voted in CurrentTerm.
type HardState struct {
	CurrentTerm uint64
	VotedFor    uint64
}

// Snapshot holds a point-in-time state-machine snapshot (KV map + client dedup table)
// along with the Raft log coordinates it covers.
type Snapshot struct {
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Data              []byte
}

// Storage defines the persistence boundary for Raft metadata, log entries, and snapshots.
// Both MemStorage (in-memory crash simulation) and DiskStorage (CRC32C WAL + atomic files)
// implement this interface.
type Storage interface {
	SaveMeta(state HardState) error
	LoadMeta() (HardState, error)

	AppendLog(entries []raft.LogEntry) error
	// TruncateLogFrom removes all persisted log entries with Index >= index.
	TruncateLogFrom(index uint64) error
	LoadLog() ([]raft.LogEntry, error)

	// SaveSnapshot atomically persists the snapshot and compacts any persisted
	// log entries with Index <= snap.LastIncludedIndex.
	SaveSnapshot(snap Snapshot) error
	LoadSnapshot() (Snapshot, error)

	Close() error
}
