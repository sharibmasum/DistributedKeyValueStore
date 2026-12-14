package storage

import "github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"

// HardState, Snapshot, and Storage are aliased from pkg/raft so storage
// implementations satisfy raft.Storage directly without circular imports.
type (
	HardState = raft.HardState
	Snapshot  = raft.Snapshot
	Storage   = raft.Storage
)
