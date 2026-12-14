package kv

import (
	"context"
	"sync"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
)

type applyResult struct {
	term  uint64
	reply ClientReply
}

// dedupEntry caches the highest applied sequence number and reply for a client
// to guarantee at-most-once write semantics across retries and leader failovers.
type dedupEntry struct {
	SeqNum uint64
	Reply  ClientReply
}

// ServerOptions configures optional KV server behavior such as automatic snapshotting.
type ServerOptions struct {
	// SnapshotThreshold triggers log compaction whenever the number of entries
	// applied since the last snapshot reaches or exceeds this value. 0 disables auto-snapshotting.
	SnapshotThreshold int
}

// Server wraps a Raft Node with a linearizable in-memory key-value state machine.
type Server struct {
	mu                sync.Mutex
	node              *raft.Node
	applyCh           <-chan raft.ApplyMsg
	data              map[string]string
	dedup             map[uint64]dedupEntry
	lastApplied       uint64
	lastSnapshotIndex uint64
	snapshotThreshold int
	waiters           map[uint64]chan applyResult
	earlyResults      map[uint64]applyResult

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewServer creates a KV Server bound to node and its ApplyCh and starts its apply loop.
func NewServer(node *raft.Node, applyCh <-chan raft.ApplyMsg) *Server {
	return NewServerWithOptions(node, applyCh, ServerOptions{})
}

// NewServerWithOptions creates a KV Server with explicit snapshot configuration.
func NewServerWithOptions(node *raft.Node, applyCh <-chan raft.ApplyMsg, opts ServerOptions) *Server {
	s := &Server{
		node:              node,
		applyCh:           applyCh,
		data:              make(map[string]string),
		dedup:             make(map[uint64]dedupEntry),
		snapshotThreshold: opts.SnapshotThreshold,
		waiters:           make(map[uint64]chan applyResult),
		earlyResults:      make(map[uint64]applyResult),
		stopCh:            make(chan struct{}),
	}
	s.wg.Add(1)
	go s.applyLoop()
	return s
}

// Node returns the underlying Raft Node.
func (s *Server) Node() *raft.Node {
	return s.node
}

// Stop halts the KV apply loop cleanly. Callers are responsible for stopping the
// underlying Raft node as well (or calling Stop after node.Stop).
func (s *Server) Stop() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
	})
	s.wg.Wait()
}

// Handle executes a linearizable Get, Put, or Delete request through Raft consensus.
func (s *Server) Handle(ctx context.Context, req ClientRequest) ClientReply {
	select {
	case <-s.stopCh:
		return ClientReply{Err: ErrStopped}
	default:
	}

	cmd := Command{
		Op:       req.Op,
		Key:      req.Key,
		Value:    req.Value,
		ClientID: req.ClientID,
		SeqNum:   req.SeqNum,
	}
	encoded := EncodeCommand(cmd)

	index, term, err := s.node.Propose(encoded)
	if err != nil {
		return ClientReply{
			Err:        ErrNotLeader,
			LeaderHint: s.node.LeaderID(),
		}
	}

	s.mu.Lock()
	if early, ok := s.earlyResults[index]; ok {
		delete(s.earlyResults, index)
		s.mu.Unlock()
		if early.term != term {
			return ClientReply{Err: ErrWrongTerm, LeaderHint: s.node.LeaderID()}
		}
		return early.reply
	}
	ch := make(chan applyResult, 1)
	s.waiters[index] = ch
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		if s.waiters[index] == ch {
			delete(s.waiters, index)
		}
		s.mu.Unlock()
	}()

	ticker := time.NewTicker(30 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case res := <-ch:
			if res.term != term {
				return ClientReply{
					Err:        ErrWrongTerm,
					LeaderHint: s.node.LeaderID(),
				}
			}
			return res.reply
		case <-ctx.Done():
			return ClientReply{
				Err:        ErrTimeout,
				LeaderHint: s.node.LeaderID(),
			}
		case <-s.stopCh:
			return ClientReply{Err: ErrStopped}
		case <-ticker.C:
			curTerm, isLeader := s.node.State()
			if !isLeader || curTerm != term {
				return ClientReply{
					Err:        ErrNotLeader,
					LeaderHint: s.node.LeaderID(),
				}
			}
		}
	}
}

func (s *Server) applyLoop() {
	defer s.wg.Done()

	for {
		select {
		case <-s.stopCh:
			return
		case msg, ok := <-s.applyCh:
			if !ok {
				return
			}
			if msg.SnapshotValid {
				data, dedup, err := DecodeSnapshot(msg.Snapshot)
				if err != nil {
					continue
				}
				s.mu.Lock()
				if msg.SnapshotIndex > s.lastApplied {
					s.data = data
					s.dedup = dedup
					s.lastApplied = msg.SnapshotIndex
					s.lastSnapshotIndex = msg.SnapshotIndex
				}
				s.mu.Unlock()
				continue
			}
			if !msg.CommandValid {
				continue
			}

			cmd, err := DecodeCommand(msg.Command)
			if err != nil {
				continue
			}

			var (
				needSnap  bool
				snapIndex uint64
				snapBytes []byte
			)

			s.mu.Lock()
			if msg.CommandIndex <= s.lastApplied {
				s.mu.Unlock()
				continue
			}

			reply := s.applyCommandLocked(cmd)
			s.lastApplied = msg.CommandIndex

			res := applyResult{
				term:  msg.CommandTerm,
				reply: reply,
			}
			if ch, ok := s.waiters[msg.CommandIndex]; ok {
				delete(s.waiters, msg.CommandIndex)
				ch <- res
			} else {
				s.earlyResults[msg.CommandIndex] = res
				if len(s.earlyResults) > 128 {
					for k := range s.earlyResults {
						if k+64 < msg.CommandIndex {
							delete(s.earlyResults, k)
						}
					}
				}
			}

			if s.snapshotThreshold > 0 && int(s.lastApplied-s.lastSnapshotIndex) >= s.snapshotThreshold {
				needSnap = true
				snapIndex = s.lastApplied
				snapBytes = EncodeSnapshot(s.data, s.dedup)
				s.lastSnapshotIndex = snapIndex
			}
			s.mu.Unlock()

			// Persist snapshot outside s.mu to avoid holding locks across disk I/O.
			if needSnap {
				_ = s.node.Snapshot(snapIndex, snapBytes)
			}
		}
	}
}

func (s *Server) applyCommandLocked(cmd Command) ClientReply {
	if cmd.Op == OpGet {
		val, found := s.data[cmd.Key]
		return ClientReply{
			Err:   OK,
			Value: val,
			Found: found,
		}
	}

	// Enforce at-most-once semantics for mutating operations (Put, Delete).
	if cmd.ClientID != 0 && cmd.SeqNum > 0 {
		if prev, ok := s.dedup[cmd.ClientID]; ok && cmd.SeqNum <= prev.SeqNum {
			return prev.Reply
		}
	}

	var reply ClientReply
	switch cmd.Op {
	case OpPut:
		s.data[cmd.Key] = cmd.Value
		reply = ClientReply{Err: OK}
	case OpDelete:
		delete(s.data, cmd.Key)
		reply = ClientReply{Err: OK}
	default:
		reply = ClientReply{Err: OK}
	}

	if cmd.ClientID != 0 && cmd.SeqNum > 0 {
		s.dedup[cmd.ClientID] = dedupEntry{
			SeqNum: cmd.SeqNum,
			Reply:  reply,
		}
	}
	return reply
}
