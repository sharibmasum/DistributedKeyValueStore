package raft

import (
	"context"
	"fmt"
)

const snapshotChunkSize = 64 * 1024 // 64 KiB per InstallSnapshot RPC chunk

type incomingSnapshot struct {
	lastIncludedIndex uint64
	lastIncludedTerm  uint64
	buf               []byte
}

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

// HandleInstallSnapshot implements the InstallSnapshot RPC receiver rules (Raft §7),
// supporting chunked streaming, durable persistence before replying, and ordered delivery to ApplyCh.
func (n *Node) HandleInstallSnapshot(_ context.Context, args InstallSnapshotArgs) InstallSnapshotReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := InstallSnapshotReply{Term: n.currentTerm}
	if args.Term < n.currentTerm {
		return reply
	}

	if args.Term > n.currentTerm || n.role != Follower {
		n.stepDownLocked(args.Term)
		reply.Term = n.currentTerm
	}
	n.leaderID = args.LeaderID
	n.resetElectionTimer()

	// Ignore stale snapshots already covered by our committed state or current snapshot.
	if args.LastIncludedIndex <= n.commitIndex || args.LastIncludedIndex <= n.log.baseIndex() {
		return reply
	}

	if args.Offset == 0 {
		n.incomingSnap = incomingSnapshot{
			lastIncludedIndex: args.LastIncludedIndex,
			lastIncludedTerm:  args.LastIncludedTerm,
			buf:               append([]byte(nil), args.Data...),
		}
	} else {
		if n.incomingSnap.lastIncludedIndex != args.LastIncludedIndex ||
			n.incomingSnap.lastIncludedTerm != args.LastIncludedTerm ||
			uint64(len(n.incomingSnap.buf)) != args.Offset {
			// Out-of-order or mismatched chunk; wait for a fresh Offset=0 stream.
			return reply
		}
		n.incomingSnap.buf = append(n.incomingSnap.buf, args.Data...)
	}

	if !args.Done {
		return reply
	}

	snap := Snapshot{
		LastIncludedIndex: n.incomingSnap.lastIncludedIndex,
		LastIncludedTerm:  n.incomingSnap.lastIncludedTerm,
		Data:              append([]byte(nil), n.incomingSnap.buf...),
	}
	n.incomingSnap = incomingSnapshot{}

	if n.cfg.Storage != nil {
		if err := n.cfg.Storage.SaveSnapshot(snap); err != nil {
			panic(fmt.Sprintf("raft: node %d failed to persist installed snapshot: %v", n.cfg.ID, err))
		}
	}

	n.snapshotData = append([]byte(nil), snap.Data...)
	n.log.compactTo(snap.LastIncludedIndex, snap.LastIncludedTerm)
	if snap.LastIncludedIndex > n.commitIndex {
		n.commitIndex = snap.LastIncludedIndex
	}

	snapCopy := snap
	n.pendingSnap = &snapCopy
	n.notifyApply()
	return reply
}

// sendInstallSnapshotToPeer streams the leader's latest snapshot to a lagging peer in chunks.
func (n *Node) sendInstallSnapshotToPeer(peerID uint64, savedTerm uint64, transport Transport) {
	n.mu.Lock()
	if n.role != Leader || n.currentTerm != savedTerm {
		n.mu.Unlock()
		return
	}
	lastIdx := n.log.baseIndex()
	lastTerm := n.log.baseTerm()
	data := append([]byte(nil), n.snapshotData...)
	leaderID := n.cfg.ID
	n.mu.Unlock()

	if lastIdx == 0 {
		return
	}

	total := len(data)
	for offset := 0; offset < total || (total == 0 && offset == 0); offset += snapshotChunkSize {
		end := offset + snapshotChunkSize
		if end > total {
			end = total
		}
		done := end >= total

		args := InstallSnapshotArgs{
			Term:              savedTerm,
			LeaderID:          leaderID,
			LastIncludedIndex: lastIdx,
			LastIncludedTerm:  lastTerm,
			Offset:            uint64(offset),
			Data:              data[offset:end],
			Done:              done,
		}

		rpcCtx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeoutMin*2)
		reply, err := transport.SendInstallSnapshot(rpcCtx, peerID, args)
		cancel()
		if err != nil {
			return
		}

		n.mu.Lock()
		if reply.Term > n.currentTerm {
			n.stepDownLocked(reply.Term)
			n.resetElectionTimer()
			n.mu.Unlock()
			return
		}
		if n.role != Leader || n.currentTerm != savedTerm {
			n.mu.Unlock()
			return
		}
		if done {
			if lastIdx > n.matchIndex[peerID] {
				n.matchIndex[peerID] = lastIdx
			}
			if lastIdx+1 > n.nextIndex[peerID] {
				n.nextIndex[peerID] = lastIdx + 1
			}
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()

		if total == 0 {
			return
		}
	}
}
