package raft

import (
	"bytes"
	"fmt"
	"sync"
)

// NodeSnapshot is a deep-copied view of a single node's Raft state at a point in time.
type NodeSnapshot struct {
	ID                uint64
	Term              uint64
	Role              Role
	CommitIndex       uint64
	LastApplied       uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Log               []LogEntry
}

type leaderTermKey struct {
	term   uint64
	nodeID uint64
}

type committedRecord struct {
	entry     LogEntry
	firstTerm uint64 // term in which this entry was observed committed
}

// SafetyChecker continuously verifies Raft's five safety properties (Figure 3 of the
// extended Raft paper):
//  1. Election Safety
//  2. Leader Append-Only
//  3. Log Matching
//  4. Leader Completeness
//  5. State-Machine Safety
type SafetyChecker struct {
	mu            sync.Mutex
	leadersByTerm map[uint64]uint64
	leaderLogs    map[leaderTermKey][]LogEntry
	committed     map[uint64]committedRecord
	applied       map[uint64]ApplyMsg
}

// NewSafetyChecker constructs a fresh SafetyChecker for a test run.
func NewSafetyChecker() *SafetyChecker {
	return &SafetyChecker{
		leadersByTerm: make(map[uint64]uint64),
		leaderLogs:    make(map[leaderTermKey][]LogEntry),
		committed:     make(map[uint64]committedRecord),
		applied:       make(map[uint64]ApplyMsg),
	}
}

// RecordApply verifies State-Machine Safety: no two servers may ever apply
// different commands at the same log index.
func (sc *SafetyChecker) RecordApply(nodeID uint64, msg ApplyMsg) error {
	if !msg.CommandValid {
		return nil
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()

	if prev, ok := sc.applied[msg.CommandIndex]; ok {
		if prev.CommandTerm != msg.CommandTerm || !bytes.Equal(prev.Command, msg.Command) {
			return fmt.Errorf(
				"state-machine safety violation at index %d: node %d applied (term=%d, cmd=%q), previously observed (term=%d, cmd=%q)",
				msg.CommandIndex, nodeID, msg.CommandTerm, msg.Command, prev.CommandTerm, prev.Command,
			)
		}
		return nil
	}

	copied := msg
	copied.Command = append([]byte(nil), msg.Command...)
	sc.applied[msg.CommandIndex] = copied
	return nil
}

// CheckCluster verifies Election Safety, Leader Append-Only, Log Matching, and
// Leader Completeness across a slice of NodeSnapshots captured from the cluster.
func (sc *SafetyChecker) CheckCluster(snaps []NodeSnapshot) error {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	// 1. Election Safety & 2. Leader Append-Only & record newly committed entries.
	for _, s := range snaps {
		if s.Role == Leader {
			if prevLeader, ok := sc.leadersByTerm[s.Term]; ok && prevLeader != s.ID {
				return fmt.Errorf("election safety violation: nodes %d and %d both leaders in term %d", prevLeader, s.ID, s.Term)
			}
			sc.leadersByTerm[s.Term] = s.ID

			key := leaderTermKey{term: s.Term, nodeID: s.ID}
			if prevLog, ok := sc.leaderLogs[key]; ok {
				if err := checkAppendOnly(s.ID, s.Term, s.LastIncludedIndex, prevLog, s.Log); err != nil {
					return err
				}
			}
			sc.leaderLogs[key] = cloneSlice(s.Log)
		}

		// Track every entry observed at index <= CommitIndex.
		for _, e := range s.Log {
			if e.Index > s.CommitIndex {
				break
			}
			if existing, ok := sc.committed[e.Index]; ok {
				if existing.entry.Term != e.Term || !bytes.Equal(existing.entry.Command, e.Command) {
					return fmt.Errorf(
						"committed entry mismatch at index %d: node %d has (term=%d, cmd=%q), previously committed (term=%d, cmd=%q)",
						e.Index, s.ID, e.Term, e.Command, existing.entry.Term, existing.entry.Command,
					)
				}
			} else {
				sc.committed[e.Index] = committedRecord{
					entry:     cloneEntry(e),
					firstTerm: s.Term,
				}
			}
		}
	}

	// 3. Log Matching: pairwise check across all snapshots.
	for i := 0; i < len(snaps); i++ {
		for j := i + 1; j < len(snaps); j++ {
			if err := checkLogMatching(snaps[i], snaps[j]); err != nil {
				return err
			}
		}
	}

	// 4. Leader Completeness (Raft Figure 3): every entry observed as committed
	// in term T must be present in the logs of leaders for all higher-numbered terms T' > T.
	for _, s := range snaps {
		if s.Role != Leader {
			continue
		}
		logByIndex := make(map[uint64]LogEntry, len(s.Log))
		for _, e := range s.Log {
			logByIndex[e.Index] = e
		}
		for idx, rec := range sc.committed {
			if idx <= s.LastIncludedIndex {
				continue
			}
			if s.Term <= rec.firstTerm {
				continue
			}
			e, ok := logByIndex[idx]
			if !ok {
				return fmt.Errorf(
					"leader completeness violation: leader %d (term %d) missing committed index %d (committed in term %d)",
					s.ID, s.Term, idx, rec.firstTerm,
				)
			}
			if e.Term != rec.entry.Term || !bytes.Equal(e.Command, rec.entry.Command) {
				return fmt.Errorf(
					"leader completeness violation: leader %d (term %d) has mismatched entry at index %d: got (term=%d, cmd=%q), want (term=%d, cmd=%q)",
					s.ID, s.Term, idx, e.Term, e.Command, rec.entry.Term, rec.entry.Command,
				)
			}
		}
	}

	return nil
}

func checkAppendOnly(nodeID, term, lastIncludedIndex uint64, prev, curr []LogEntry) error {
	if len(prev) == 0 {
		return nil
	}
	currByIdx := make(map[uint64]LogEntry, len(curr))
	for _, e := range curr {
		currByIdx[e.Index] = e
	}
	for _, pe := range prev {
		if pe.Index <= lastIncludedIndex {
			continue // compacted into a committed snapshot
		}
		ce, ok := currByIdx[pe.Index]
		if !ok {
			return fmt.Errorf("leader append-only violation: leader %d (term %d) deleted log index %d", nodeID, term, pe.Index)
		}
		if ce.Term != pe.Term || !bytes.Equal(ce.Command, pe.Command) {
			return fmt.Errorf("leader append-only violation: leader %d (term %d) overwrote index %d", nodeID, term, pe.Index)
		}
	}
	return nil
}

func checkLogMatching(a, b NodeSnapshot) error {
	mapA := make(map[uint64]LogEntry, len(a.Log))
	for _, e := range a.Log {
		mapA[e.Index] = e
	}

	// Find highest common index where both logs share the same term.
	var highestMatch uint64
	for _, eb := range b.Log {
		if ea, ok := mapA[eb.Index]; ok && ea.Term == eb.Term {
			if eb.Index > highestMatch {
				highestMatch = eb.Index
			}
		}
	}
	if highestMatch == 0 {
		return nil
	}

	// All entries at indices <= highestMatch present in both logs must be identical.
	for _, eb := range b.Log {
		if eb.Index > highestMatch {
			continue
		}
		ea, ok := mapA[eb.Index]
		if !ok {
			continue // below a's snapshot base
		}
		if ea.Term != eb.Term || !bytes.Equal(ea.Command, eb.Command) {
			return fmt.Errorf(
				"log matching violation: nodes %d and %d match at index %d but differ at earlier index %d: (%d,%q) vs (%d,%q)",
				a.ID, b.ID, highestMatch, eb.Index, ea.Term, ea.Command, eb.Term, eb.Command,
			)
		}
	}
	return nil
}

func cloneSlice(src []LogEntry) []LogEntry {
	if len(src) == 0 {
		return nil
	}
	out := make([]LogEntry, len(src))
	for i, e := range src {
		out[i] = cloneEntry(e)
	}
	return out
}
