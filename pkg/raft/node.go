package raft

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

// Role is a Raft node's volatile server state.
type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// Config configures a Raft Node instance.
type Config struct {
	ID                 uint64
	Peers              []uint64 // all node IDs in the cluster (including ID)
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	Seed               int64
	Clock              Clock
	Transport          Transport
	Storage            Storage
	ApplyCh            chan<- ApplyMsg
}

func (c *Config) normalize() error {
	if c.ID == 0 {
		return fmt.Errorf("raft: node ID must be non-zero")
	}
	if len(c.Peers) == 0 {
		return fmt.Errorf("raft: Peers must contain at least this node")
	}
	if c.ElectionTimeoutMin <= 0 {
		c.ElectionTimeoutMin = 150 * time.Millisecond
	}
	if c.ElectionTimeoutMax <= c.ElectionTimeoutMin {
		c.ElectionTimeoutMax = c.ElectionTimeoutMin * 2
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 50 * time.Millisecond
	}
	if c.Clock == nil {
		c.Clock = NewRealClock()
	}
	return nil
}

// Node implements a single Raft consensus server.
type Node struct {
	mu sync.Mutex

	cfg   Config
	peers []uint64 // peer IDs excluding self
	rng   *rand.Rand

	// Persisted state (always saved to Storage before replying to dependent RPCs).
	currentTerm  uint64
	votedFor     uint64
	log          *raftLog
	snapshotData []byte

	// Volatile state on all servers.
	commitIndex uint64
	lastApplied uint64
	pendingSnap *Snapshot
	role        Role
	leaderID    uint64

	// Volatile state on leaders (reinitialized on election).
	nextIndex  map[uint64]uint64
	matchIndex map[uint64]uint64

	// Lifecycle and signaling.
	ctx             context.Context
	cancel          context.CancelFunc
	electionResetCh chan struct{}
	replicateCh     chan struct{}
	applyNotifyCh   chan struct{}
	stopCh          chan struct{}
	stopOnce        sync.Once
	started         bool
	wg              sync.WaitGroup
}

// NewNode constructs a Raft Node, restoring any persisted metadata, snapshot,
// and log entries from cfg.Storage.
func NewNode(cfg Config) (*Node, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}

	var peers []uint64
	for _, p := range cfg.Peers {
		if p != cfg.ID {
			peers = append(peers, p)
		}
	}

	var (
		meta HardState
		snap Snapshot
		logs []LogEntry
		err  error
	)
	if cfg.Storage != nil {
		if meta, err = cfg.Storage.LoadMeta(); err != nil {
			return nil, fmt.Errorf("raft: load meta: %w", err)
		}
		if snap, err = cfg.Storage.LoadSnapshot(); err != nil {
			return nil, fmt.Errorf("raft: load snapshot: %w", err)
		}
		if logs, err = cfg.Storage.LoadLog(); err != nil {
			return nil, fmt.Errorf("raft: load log: %w", err)
		}
	}

	s1 := uint64(cfg.Seed) ^ (cfg.ID * 0x9e3779b97f4a7c15)
	s2 := uint64(cfg.Seed)*0xbf58476d1ce4e5b9 + cfg.ID
	ctx, cancel := context.WithCancel(context.Background())

	var pendingSnap *Snapshot
	lastApplied := snap.LastIncludedIndex
	if snap.LastIncludedIndex > 0 {
		sCopy := Snapshot{
			LastIncludedIndex: snap.LastIncludedIndex,
			LastIncludedTerm:  snap.LastIncludedTerm,
			Data:              append([]byte(nil), snap.Data...),
		}
		pendingSnap = &sCopy
		// Deliver persisted snapshot to the state machine before applying post-snapshot entries.
		lastApplied = 0
	}

	n := &Node{
		cfg:             cfg,
		peers:           peers,
		rng:             rand.New(rand.NewPCG(s1, s2)),
		currentTerm:     meta.CurrentTerm,
		votedFor:        meta.VotedFor,
		log:             newRaftLog(snap.LastIncludedIndex, snap.LastIncludedTerm, logs),
		snapshotData:    append([]byte(nil), snap.Data...),
		commitIndex:     snap.LastIncludedIndex,
		lastApplied:     lastApplied,
		pendingSnap:     pendingSnap,
		role:            Follower,
		ctx:             ctx,
		cancel:          cancel,
		electionResetCh: make(chan struct{}, 1),
		replicateCh:     make(chan struct{}, 1),
		applyNotifyCh:   make(chan struct{}, 1),
		stopCh:          make(chan struct{}),
	}
	return n, nil
}

// ID returns this node's cluster identifier.
func (n *Node) ID() uint64 {
	return n.cfg.ID
}

// SetTransport attaches or replaces the outbound Transport before Start is called.
func (n *Node) SetTransport(t Transport) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cfg.Transport = t
}

// State returns the node's current term and whether it believes it is leader.
func (n *Node) State() (uint64, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.role == Leader
}

// Role returns the node's current volatile role.
func (n *Node) Role() Role {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role
}

// LeaderID returns the last known leader ID (0 if unknown).
func (n *Node) LeaderID() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

// DebugSnapshot returns a point-in-time deep copy of this node's observable Raft
// state for safety invariant verification and diagnostics.
func (n *Node) DebugSnapshot() NodeSnapshot {
	n.mu.Lock()
	defer n.mu.Unlock()
	return NodeSnapshot{
		ID:                n.cfg.ID,
		Term:              n.currentTerm,
		Role:              n.role,
		CommitIndex:       n.commitIndex,
		LastApplied:       n.lastApplied,
		LastIncludedIndex: n.log.baseIndex(),
		LastIncludedTerm:  n.log.baseTerm(),
		Log:               n.log.cloneAll(),
	}
}

// quorumSize returns the strict majority count for the cluster.
func (n *Node) quorumSize() int {
	return len(n.cfg.Peers)/2 + 1
}

// nextElectionTimeoutLocked picks a randomized election timeout using the node's local PRNG.
func (n *Node) nextElectionTimeoutLocked() time.Duration {
	min := n.cfg.ElectionTimeoutMin
	max := n.cfg.ElectionTimeoutMax
	if max <= min {
		return min
	}
	span := max - min
	return min + time.Duration(n.rng.Int64N(int64(span)+1))
}

func (n *Node) resetElectionTimer() {
	select {
	case n.electionResetCh <- struct{}{}:
	default:
	}
}

func (n *Node) triggerReplication() {
	select {
	case n.replicateCh <- struct{}{}:
	default:
	}
}

func (n *Node) notifyApply() {
	select {
	case n.applyNotifyCh <- struct{}{}:
	default:
	}
}

// Start launches the background election, replication, and apply loops.
func (n *Node) Start() {
	n.mu.Lock()
	if n.started {
		n.mu.Unlock()
		return
	}
	n.started = true
	hasPending := n.pendingSnap != nil
	n.mu.Unlock()

	if hasPending {
		n.notifyApply()
	}

	n.wg.Add(3)
	go n.electionLoop()
	go n.heartbeatLoop()
	go n.applyLoop()
}

// Propose appends cmd to the leader's log and triggers immediate replication.
// Returns (index, term, nil) on the leader or (0, currentTerm, ErrNotLeader) otherwise.
func (n *Node) Propose(cmd []byte) (uint64, uint64, error) {
	n.mu.Lock()
	if n.role != Leader {
		term := n.currentTerm
		n.mu.Unlock()
		return 0, term, ErrNotLeader
	}

	entry := LogEntry{
		Index:   n.log.lastIndex() + 1,
		Term:    n.currentTerm,
		Command: append([]byte(nil), cmd...),
	}
	n.log.append(entry)
	n.persistAppendLocked([]LogEntry{entry})

	if n.quorumSize() <= 1 && entry.Index > n.commitIndex {
		n.commitIndex = entry.Index
		n.notifyApply()
	}
	n.triggerReplication()
	n.mu.Unlock()
	return entry.Index, entry.Term, nil
}

// applyLoop emits committed log entries to ApplyCh in strict ascending index order
// without holding n.mu across channel sends.
func (n *Node) applyLoop() {
	defer n.wg.Done()

	for {
		select {
		case <-n.stopCh:
			return
		case <-n.applyNotifyCh:
			for {
				n.mu.Lock()
				if n.pendingSnap != nil {
					snap := *n.pendingSnap
					n.pendingSnap = nil
					applyCh := n.cfg.ApplyCh
					n.mu.Unlock()

					if applyCh != nil {
						select {
						case applyCh <- ApplyMsg{
							SnapshotValid: true,
							Snapshot:      append([]byte(nil), snap.Data...),
							SnapshotIndex: snap.LastIncludedIndex,
							SnapshotTerm:  snap.LastIncludedTerm,
						}:
						case <-n.stopCh:
							return
						}
					}
					n.mu.Lock()
					if snap.LastIncludedIndex > n.lastApplied {
						n.lastApplied = snap.LastIncludedIndex
					}
					n.mu.Unlock()
					continue
				}
				if n.lastApplied >= n.commitIndex {
					n.mu.Unlock()
					break
				}
				start := n.lastApplied + 1
				end := n.commitIndex
				batch := make([]ApplyMsg, 0, end-start+1)
				for idx := start; idx <= end; idx++ {
					entry, ok := n.log.entryAt(idx)
					if !ok {
						break
					}
					batch = append(batch, ApplyMsg{
						CommandValid: !entry.NoOp,
						Command:      append([]byte(nil), entry.Command...),
						CommandIndex: entry.Index,
						CommandTerm:  entry.Term,
					})
				}
				applyCh := n.cfg.ApplyCh
				n.mu.Unlock()

				if len(batch) == 0 {
					break
				}
				for _, msg := range batch {
					if msg.CommandValid && applyCh != nil {
						select {
						case applyCh <- msg:
						case <-n.stopCh:
							return
						}
					}
					n.mu.Lock()
					if msg.CommandIndex > n.lastApplied {
						n.lastApplied = msg.CommandIndex
					}
					n.mu.Unlock()
				}
			}
		}
	}
}

func (n *Node) persistMetaLocked() {
	if n.cfg.Storage == nil {
		return
	}
	if err := n.cfg.Storage.SaveMeta(HardState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
	}); err != nil {
		panic(fmt.Sprintf("raft: node %d failed to persist meta: %v", n.cfg.ID, err))
	}
}

func (n *Node) persistAppendLocked(entries []LogEntry) {
	if n.cfg.Storage == nil || len(entries) == 0 {
		return
	}
	if err := n.cfg.Storage.AppendLog(entries); err != nil {
		panic(fmt.Sprintf("raft: node %d failed to persist log append: %v", n.cfg.ID, err))
	}
}

func (n *Node) persistTruncateLocked(fromIndex uint64) {
	if n.cfg.Storage == nil {
		return
	}
	if err := n.cfg.Storage.TruncateLogFrom(fromIndex); err != nil {
		panic(fmt.Sprintf("raft: node %d failed to persist log truncate: %v", n.cfg.ID, err))
	}
}

// stepDownLocked transitions the node to Follower in newTerm (clearing votedFor
// when the term advances) and persists HardState immediately.
func (n *Node) stepDownLocked(newTerm uint64) {
	changed := false
	if newTerm > n.currentTerm {
		n.currentTerm = newTerm
		n.votedFor = 0
		n.leaderID = 0
		changed = true
	}
	n.role = Follower
	if changed {
		n.persistMetaLocked()
	}
}

// HandleInstallSnapshot processes an inbound InstallSnapshot RPC.
// Full snapshot installation is implemented in P2 (RAFT-14).
func (n *Node) HandleInstallSnapshot(_ context.Context, args InstallSnapshotArgs) InstallSnapshotReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term)
	}
	return InstallSnapshotReply{Term: n.currentTerm}
}

// Stop shuts down background goroutines cleanly.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		n.cancel()
		close(n.stopCh)
	})
	n.wg.Wait()
}
