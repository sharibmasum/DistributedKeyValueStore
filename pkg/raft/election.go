package raft

import "context"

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
