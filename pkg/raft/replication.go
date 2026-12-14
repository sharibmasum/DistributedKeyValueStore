package raft

import "context"

// HandleAppendEntries implements the AppendEntries RPC receiver rules (Raft §5.3),
// including fast conflict backtracking hints and durable truncation/append before replying.
func (n *Node) HandleAppendEntries(_ context.Context, args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := AppendEntriesReply{
		Term:    n.currentTerm,
		Success: false,
	}

	if args.Term < n.currentTerm {
		return reply
	}

	if args.Term > n.currentTerm || n.role != Follower {
		n.stepDownLocked(args.Term)
		reply.Term = n.currentTerm
	}
	n.leaderID = args.LeaderID
	n.resetElectionTimer()

	// Consistency check on PrevLogIndex / PrevLogTerm.
	if args.PrevLogIndex > n.log.lastIndex() {
		reply.ConflictIndex = n.log.lastIndex() + 1
		reply.ConflictTerm = 0
		return reply
	}

	entries := args.Entries
	if args.PrevLogIndex < n.log.baseIndex() {
		// Delayed RPC whose PrevLogIndex predates our snapshot sentinel.
		skip := n.log.baseIndex() - args.PrevLogIndex
		if skip >= uint64(len(entries)) {
			// Entire batch is already covered by our snapshot.
			reply.Success = true
			return reply
		}
		entries = entries[skip:]
	} else {
		prevTerm, ok := n.log.termAt(args.PrevLogIndex)
		if !ok || prevTerm != args.PrevLogTerm {
			reply.ConflictTerm = prevTerm
			reply.ConflictIndex = n.log.firstIndexOfTerm(prevTerm, args.PrevLogIndex)
			return reply
		}
	}

	// Scan incoming entries: truncate only on an actual term conflict, then append new entries.
	logModified := false
	for i, e := range entries {
		if e.Index <= n.log.baseIndex() {
			continue
		}
		if existingTerm, ok := n.log.termAt(e.Index); ok {
			if existingTerm != e.Term {
				n.log.truncateFrom(e.Index)
				n.persistTruncateLocked(e.Index)
				toAppend := entries[i:]
				n.log.append(toAppend...)
				n.persistAppendLocked(toAppend)
				logModified = true
				break
			}
			continue
		}
		toAppend := entries[i:]
		n.log.append(toAppend...)
		n.persistAppendLocked(toAppend)
		logModified = true
		break
	}
	if logModified {
		n.recomputeMembersLocked()
	}

	// Advance commitIndex up to min(LeaderCommit, index of last new entry).
	lastNewIndex := args.PrevLogIndex + uint64(len(args.Entries))
	if args.LeaderCommit > n.commitIndex {
		newCommit := args.LeaderCommit
		if lastNewIndex < newCommit {
			newCommit = lastNewIndex
		}
		if newCommit > n.commitIndex {
			n.commitIndex = newCommit
			n.notifyApply()
		}
	}

	reply.Success = true
	return reply
}

// heartbeatLoop periodically broadcasts AppendEntries while this node is Leader,
// and immediately broadcasts whenever triggerReplication() fires.
func (n *Node) heartbeatLoop() {
	defer n.wg.Done()

	timer := n.cfg.Clock.NewTimer(n.cfg.HeartbeatInterval)
	defer timer.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-n.replicateCh:
			n.broadcastAppendEntries()
			if !timer.Stop() {
				select {
				case <-timer.C():
				default:
				}
			}
			timer.Reset(n.cfg.HeartbeatInterval)
		case <-timer.C():
			n.broadcastAppendEntries()
			timer.Reset(n.cfg.HeartbeatInterval)
		}
	}
}

func (n *Node) broadcastAppendEntries() {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}
	savedTerm := n.currentTerm
	peers := append([]uint64(nil), n.peers...)
	transport := n.cfg.Transport
	n.mu.Unlock()

	if transport == nil {
		return
	}

	for _, peerID := range peers {
		n.wg.Add(1)
		go func(pid uint64) {
			defer n.wg.Done()
			n.sendAppendEntriesToPeer(pid, savedTerm, transport)
		}(peerID)
	}
}

func (n *Node) sendAppendEntriesToPeer(peerID uint64, savedTerm uint64, transport Transport) {
	n.mu.Lock()
	if n.role != Leader || n.currentTerm != savedTerm {
		n.mu.Unlock()
		return
	}
	nextIdx := n.nextIndex[peerID]
	if nextIdx <= n.log.baseIndex() {
		n.mu.Unlock()
		n.sendInstallSnapshotToPeer(peerID, savedTerm, transport)
		return
	}
	prevIdx := nextIdx - 1
	prevTerm, _ := n.log.termAt(prevIdx)
	entries := n.log.sliceFrom(nextIdx)

	args := AppendEntriesArgs{
		Term:         savedTerm,
		LeaderID:     n.cfg.ID,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	rpcCtx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeoutMin)
	defer cancel()

	reply, err := transport.SendAppendEntries(rpcCtx, peerID, args)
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
	if n.role != Leader || n.currentTerm != savedTerm {
		return
	}

	if reply.Success {
		matched := args.PrevLogIndex + uint64(len(args.Entries))
		if matched > n.matchIndex[peerID] {
			n.matchIndex[peerID] = matched
			n.nextIndex[peerID] = matched + 1
			n.advanceCommitIndexLocked()
		}
		return
	}

	// Fast conflict backtracking (Raft §5.3).
	if reply.ConflictTerm == 0 {
		n.nextIndex[peerID] = reply.ConflictIndex
	} else {
		// Look for the last entry in leader's log with ConflictTerm.
		found := uint64(0)
		for idx := n.log.lastIndex(); idx > n.log.baseIndex(); idx-- {
			if term, ok := n.log.termAt(idx); ok && term == reply.ConflictTerm {
				found = idx
				break
			}
		}
		if found > 0 {
			n.nextIndex[peerID] = found + 1
		} else {
			n.nextIndex[peerID] = reply.ConflictIndex
		}
	}
	if n.nextIndex[peerID] < 1 {
		n.nextIndex[peerID] = 1
	}
}

// advanceCommitIndexLocked enforces Raft §5.4.2 (Figure-8 rule): a leader may only
// advance commitIndex for entries whose Term == currentTerm.
func (n *Node) advanceCommitIndexLocked() {
	quorum := n.quorumSize()
	for idx := n.log.lastIndex(); idx > n.commitIndex; idx-- {
		term, ok := n.log.termAt(idx)
		if !ok || term != n.currentTerm {
			continue
		}
		replicated := 0
		if n.isMemberLocked(n.cfg.ID) {
			replicated = 1
		}
		for _, p := range n.peers {
			if n.matchIndex[p] >= idx {
				replicated++
			}
		}
		if replicated >= quorum {
			n.commitIndex = idx
			n.notifyApply()
			// If this leader just committed its own removal, step down cleanly.
			if n.commitIndex >= n.pendingConfigIndex && !n.isMemberLocked(n.cfg.ID) {
				n.stepDownLocked(n.currentTerm)
			}
			return
		}
	}
}
