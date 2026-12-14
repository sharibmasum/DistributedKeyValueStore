package raft

import "context"

// heartbeatLoop periodically broadcasts AppendEntries heartbeats while this node is Leader,
// and immediately broadcasts whenever triggerReplication() fires (e.g., on election win).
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
		nextIdx = n.log.baseIndex() + 1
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
}
