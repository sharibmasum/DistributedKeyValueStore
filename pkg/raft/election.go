package raft

import (
	"context"
	"sync/atomic"
)

// HandleRequestVote implements the RequestVote RPC receiver rules (Raft §5.2, §5.4.1).
// Persists currentTerm and votedFor before returning VoteGranted == true.
func (n *Node) HandleRequestVote(_ context.Context, args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := RequestVoteReply{
		Term:        n.currentTerm,
		VoteGranted: false,
	}

	if args.Term < n.currentTerm {
		return reply
	}

	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term)
		reply.Term = n.currentTerm
	}

	canVote := n.votedFor == 0 || n.votedFor == args.CandidateID
	if canVote && n.log.isUpToDate(args.LastLogIndex, args.LastLogTerm) {
		n.votedFor = args.CandidateID
		n.persistMetaLocked()
		n.resetElectionTimer()
		reply.VoteGranted = true
	}

	return reply
}

// electionLoop runs the randomized election timer while the node is alive.
func (n *Node) electionLoop() {
	defer n.wg.Done()

	n.mu.Lock()
	timeout := n.nextElectionTimeoutLocked()
	n.mu.Unlock()

	timer := n.cfg.Clock.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-n.electionResetCh:
			n.mu.Lock()
			next := n.nextElectionTimeoutLocked()
			n.mu.Unlock()
			if !timer.Stop() {
				select {
				case <-timer.C():
				default:
				}
			}
			timer.Reset(next)
		case <-timer.C():
			n.mu.Lock()
			isLeader := n.role == Leader
			next := n.nextElectionTimeoutLocked()
			n.mu.Unlock()

			timer.Reset(next)
			if !isLeader {
				n.startElection()
			}
		}
	}
}

// startElection transitions to Candidate, persists the new term and self-vote,
// and broadcasts RequestVote RPCs to all peers in parallel without holding n.mu.
func (n *Node) startElection() {
	n.mu.Lock()
	if n.role == Leader || !n.isMemberLocked(n.cfg.ID) {
		n.mu.Unlock()
		return
	}
	n.currentTerm++
	n.role = Candidate
	n.votedFor = n.cfg.ID
	n.leaderID = 0
	n.persistMetaLocked()

	savedTerm := n.currentTerm
	args := RequestVoteArgs{
		Term:         savedTerm,
		CandidateID:  n.cfg.ID,
		LastLogIndex: n.log.lastIndex(),
		LastLogTerm:  n.log.lastTerm(),
	}
	quorum := n.quorumSize()

	// Single-node cluster wins immediately.
	if quorum <= 1 {
		n.becomeLeaderLocked()
		n.mu.Unlock()
		return
	}
	peers := append([]uint64(nil), n.peers...)
	transport := n.cfg.Transport
	n.mu.Unlock()

	if transport == nil {
		return
	}

	var votes int32 = 1 // self-vote
	for _, peerID := range peers {
		n.wg.Add(1)
		go func(pid uint64) {
			defer n.wg.Done()

			rpcCtx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeoutMin)
			defer cancel()

			reply, err := transport.SendRequestVote(rpcCtx, pid, args)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			if reply.Term > n.currentTerm {
				n.stepDownLocked(reply.Term)
				n.resetElectionTimer()
				return
			}
			if n.role != Candidate || n.currentTerm != savedTerm {
				return
			}
			if reply.VoteGranted {
				if int(atomic.AddInt32(&votes, 1)) == quorum {
					n.becomeLeaderLocked()
				}
			}
		}(peerID)
	}
}

// becomeLeaderLocked initializes volatile leader state, appends a Raft §8 no-op
// entry for the new term (so prior-term entries can be committed promptly without
// violating §5.4.2), and triggers immediate replication.
func (n *Node) becomeLeaderLocked() {
	n.role = Leader
	n.leaderID = n.cfg.ID

	noOp := LogEntry{
		Index: n.log.lastIndex() + 1,
		Term:  n.currentTerm,
		NoOp:  true,
	}
	n.log.append(noOp)
	n.persistAppendLocked([]LogEntry{noOp})

	n.nextIndex = make(map[uint64]uint64, len(n.peers))
	n.matchIndex = make(map[uint64]uint64, len(n.peers))
	for _, p := range n.peers {
		n.nextIndex[p] = noOp.Index
		n.matchIndex[p] = 0
	}
	if n.quorumSize() <= 1 && noOp.Index > n.commitIndex {
		n.commitIndex = noOp.Index
		n.notifyApply()
	}
	n.triggerReplication()
}
