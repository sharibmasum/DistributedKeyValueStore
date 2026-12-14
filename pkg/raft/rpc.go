package raft

// ConfigChangeType identifies a Raft §6 single-server membership change log entry.
type ConfigChangeType uint8

const (
	ConfigNone ConfigChangeType = iota
	ConfigAddServer
	ConfigRemoveServer
)

// LogEntry represents a single entry in the Raft replicated log.
// log[0] is always a sentinel entry carrying (LastIncludedIndex, LastIncludedTerm).
type LogEntry struct {
	Index      uint64
	Term       uint64
	Command    []byte
	NoOp       bool             // Raft §8 leader start-of-term barrier entry (never sent to ApplyCh)
	ConfigOp   ConfigChangeType // Raft §6 single-server membership change (never sent to ApplyCh)
	ConfigPeer uint64           // target peer ID when ConfigOp != ConfigNone
}

// RequestVoteArgs carries the parameters for the RequestVote RPC (Raft §5.2, §5.4.1).
type RequestVoteArgs struct {
	Term         uint64
	CandidateID  uint64
	LastLogIndex uint64
	LastLogTerm  uint64
}

// RequestVoteReply carries the response to a RequestVote RPC.
type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

// AppendEntriesArgs carries the parameters for the AppendEntries RPC (Raft §5.3).
type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     uint64
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
}

// AppendEntriesReply carries the response to an AppendEntries RPC, including
// Raft §5.3 fast conflict backtracking hints.
type AppendEntriesReply struct {
	Term          uint64
	Success       bool
	ConflictIndex uint64
	ConflictTerm  uint64
}

// InstallSnapshotArgs carries a snapshot chunk from leader to lagging follower (Raft §7).
type InstallSnapshotArgs struct {
	Term              uint64
	LeaderID          uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Offset            uint64
	Data              []byte
	Done              bool
}

// InstallSnapshotReply carries the response to an InstallSnapshot RPC.
type InstallSnapshotReply struct {
	Term uint64
}

// ApplyMsg is emitted by Raft to the state machine in strict ascending index order.
type ApplyMsg struct {
	CommandValid bool
	Command      []byte
	CommandIndex uint64
	CommandTerm  uint64

	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex uint64
	SnapshotTerm  uint64
}
