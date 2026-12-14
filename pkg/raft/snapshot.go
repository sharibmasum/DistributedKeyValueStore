package raft

import "fmt"

// Snapshot persists a state-machine snapshot covering log entries up through index
// and compacts the in-memory and on-disk Raft log prefix.
func (n *Node) Snapshot(index uint64, data []byte) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if index <= n.log.baseIndex() || index > n.commitIndex {
		return nil
	}
	term, ok := n.log.termAt(index)
	if !ok {
		return nil
	}

	copied := append([]byte(nil), data...)
	snap := Snapshot{
		LastIncludedIndex: index,
		LastIncludedTerm:  term,
		Data:              copied,
	}
	if n.cfg.Storage != nil {
		if err := n.cfg.Storage.SaveSnapshot(snap); err != nil {
			return fmt.Errorf("raft: node %d save snapshot: %w", n.cfg.ID, err)
		}
	}

	n.snapshotData = copied
	n.log.compactTo(index, term)
	return nil
}

// LogLength returns the number of uncompacted log entries currently held by this node.
func (n *Node) LogLength() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.log.entryCount()
}

// SnapshotMeta returns the node's current (lastIncludedIndex, lastIncludedTerm).
func (n *Node) SnapshotMeta() (uint64, uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.log.baseIndex(), n.log.baseTerm()
}
