package raft

import (
	"context"
	"errors"
)

// Common transport and Raft errors.
var (
	ErrPeerUnreachable     = errors.New("raft: peer unreachable")
	ErrNodeStopped         = errors.New("raft: node stopped")
	ErrNotLeader           = errors.New("raft: node is not leader")
	ErrConfigChangePending = errors.New("raft: previous configuration change not yet committed")
)

// Transport abstracts outbound RPC delivery from a Raft node to its peers.
// Implementations (e.g., pkg/simnet or a TCP transport) must not mutate or
// alias caller-owned slices after returning.
type Transport interface {
	SendRequestVote(ctx context.Context, peerID uint64, args RequestVoteArgs) (RequestVoteReply, error)
	SendAppendEntries(ctx context.Context, peerID uint64, args AppendEntriesArgs) (AppendEntriesReply, error)
	SendInstallSnapshot(ctx context.Context, peerID uint64, args InstallSnapshotArgs) (InstallSnapshotReply, error)
}

// RPCHandler receives inbound Raft RPCs from a Transport implementation.
type RPCHandler interface {
	HandleRequestVote(ctx context.Context, args RequestVoteArgs) RequestVoteReply
	HandleAppendEntries(ctx context.Context, args AppendEntriesArgs) AppendEntriesReply
	HandleInstallSnapshot(ctx context.Context, args InstallSnapshotArgs) InstallSnapshotReply
}
