package raft

import (
	"fmt"
	"slices"
)

// Peers returns a sorted copy of all active voting cluster member IDs (including self if member).
func (n *Node) Peers() []uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]uint64, 0, len(n.members))
	for id := range n.members {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

// AddServer proposes a Raft §6 single-server configuration change adding peerID to the cluster.
// At most one configuration change may be uncommitted at a time.
func (n *Node) AddServer(peerID uint64) (uint64, uint64, error) {
	if peerID == 0 {
		return 0, 0, fmt.Errorf("raft: peerID must be non-zero")
	}
	return n.proposeConfigChange(ConfigAddServer, peerID)
}

// RemoveServer proposes a Raft §6 single-server configuration change removing peerID from the cluster.
// At most one configuration change may be uncommitted at a time.
func (n *Node) RemoveServer(peerID uint64) (uint64, uint64, error) {
	if peerID == 0 {
		return 0, 0, fmt.Errorf("raft: peerID must be non-zero")
	}
	return n.proposeConfigChange(ConfigRemoveServer, peerID)
}

func (n *Node) proposeConfigChange(op ConfigChangeType, peerID uint64) (uint64, uint64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader {
		return 0, n.currentTerm, ErrNotLeader
	}
	if n.pendingConfigIndex > n.commitIndex {
		return 0, n.currentTerm, ErrConfigChangePending
	}
	if op == ConfigAddServer {
		if _, exists := n.members[peerID]; exists {
			return n.log.lastIndex(), n.currentTerm, nil
		}
	}
	if op == ConfigRemoveServer {
		if _, exists := n.members[peerID]; !exists {
			return n.log.lastIndex(), n.currentTerm, nil
		}
		if len(n.members) <= 1 {
			return 0, n.currentTerm, fmt.Errorf("raft: cannot remove the last remaining cluster member")
		}
	}

	entry := LogEntry{
		Index:      n.log.lastIndex() + 1,
		Term:       n.currentTerm,
		ConfigOp:   op,
		ConfigPeer: peerID,
	}
	n.log.append(entry)
	n.persistAppendLocked([]LogEntry{entry})
	n.recomputeMembersLocked()

	if n.quorumSize() <= 1 && entry.Index > n.commitIndex {
		n.commitIndex = entry.Index
		n.notifyApply()
	}
	n.triggerReplication()
	return entry.Index, entry.Term, nil
}

// recomputeMembersLocked derives the active voting set, peer slice, pendingConfigIndex,
// and leader nextIndex/matchIndex entries deterministically from initialMembers + log.
func (n *Node) recomputeMembersLocked() {
	members := make(map[uint64]struct{}, len(n.initialMembers))
	for _, id := range n.initialMembers {
		members[id] = struct{}{}
	}
	var lastCfgIdx uint64
	for i := 1; i < len(n.log.entries); i++ {
		e := n.log.entries[i]
		switch e.ConfigOp {
		case ConfigAddServer:
			members[e.ConfigPeer] = struct{}{}
			lastCfgIdx = e.Index
		case ConfigRemoveServer:
			delete(members, e.ConfigPeer)
			lastCfgIdx = e.Index
		}
	}

	n.members = members
	n.pendingConfigIndex = lastCfgIdx

	peers := make([]uint64, 0, len(members))
	for id := range members {
		if id != n.cfg.ID {
			peers = append(peers, id)
		}
	}
	slices.Sort(peers)
	n.peers = peers

	if n.role == Leader {
		if n.nextIndex == nil {
			n.nextIndex = make(map[uint64]uint64, len(peers))
		}
		if n.matchIndex == nil {
			n.matchIndex = make(map[uint64]uint64, len(peers))
		}
		for _, p := range peers {
			if _, ok := n.nextIndex[p]; !ok {
				n.nextIndex[p] = 1
				n.matchIndex[p] = 0
			}
		}
		for p := range n.nextIndex {
			if _, ok := members[p]; !ok {
				delete(n.nextIndex, p)
				delete(n.matchIndex, p)
			}
		}
	}
}

func (n *Node) isMemberLocked(id uint64) bool {
	_, ok := n.members[id]
	return ok
}
