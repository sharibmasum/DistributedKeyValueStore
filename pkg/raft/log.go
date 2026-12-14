package raft

// raftLog manages the in-memory Raft log with a permanent sentinel entry at
// entries[0] carrying (lastIncludedIndex, lastIncludedTerm).
// All callers must access entries through these methods rather than indexing
// the underlying slice directly.
type raftLog struct {
	entries []LogEntry
}

func newRaftLog(lastIncludedIndex, lastIncludedTerm uint64, persisted []LogEntry) *raftLog {
	l := &raftLog{
		entries: make([]LogEntry, 1, 1+len(persisted)),
	}
	l.entries[0] = LogEntry{
		Index: lastIncludedIndex,
		Term:  lastIncludedTerm,
	}
	for _, e := range persisted {
		if e.Index <= lastIncludedIndex {
			continue
		}
		l.entries = append(l.entries, cloneEntry(e))
	}
	return l
}

func cloneEntry(e LogEntry) LogEntry {
	var cmd []byte
	if e.Command != nil {
		cmd = make([]byte, len(e.Command))
		copy(cmd, e.Command)
	}
	return LogEntry{
		Index:      e.Index,
		Term:       e.Term,
		Command:    cmd,
		NoOp:       e.NoOp,
		ConfigOp:   e.ConfigOp,
		ConfigPeer: e.ConfigPeer,
	}
}

func (l *raftLog) baseIndex() uint64 {
	return l.entries[0].Index
}

func (l *raftLog) baseTerm() uint64 {
	return l.entries[0].Term
}

func (l *raftLog) lastIndex() uint64 {
	return l.entries[len(l.entries)-1].Index
}

func (l *raftLog) lastTerm() uint64 {
	return l.entries[len(l.entries)-1].Term
}

func (l *raftLog) sliceIndex(raftIndex uint64) (int, bool) {
	base := l.baseIndex()
	if raftIndex < base {
		return 0, false
	}
	idx := int(raftIndex - base)
	if idx >= len(l.entries) {
		return 0, false
	}
	return idx, true
}

func (l *raftLog) entryAt(raftIndex uint64) (LogEntry, bool) {
	idx, ok := l.sliceIndex(raftIndex)
	if !ok {
		return LogEntry{}, false
	}
	return l.entries[idx], true
}

func (l *raftLog) termAt(raftIndex uint64) (uint64, bool) {
	idx, ok := l.sliceIndex(raftIndex)
	if !ok {
		return 0, false
	}
	return l.entries[idx].Term, true
}

// sliceFrom returns a deep copy of all entries starting at raftIndex through lastIndex.
func (l *raftLog) sliceFrom(raftIndex uint64) []LogEntry {
	idx, ok := l.sliceIndex(raftIndex)
	if !ok || idx == 0 {
		if raftIndex == l.baseIndex()+1 && len(l.entries) == 1 {
			return nil
		}
		if !ok {
			return nil
		}
	}
	out := make([]LogEntry, len(l.entries)-idx)
	for i := idx; i < len(l.entries); i++ {
		out[i-idx] = cloneEntry(l.entries[i])
	}
	return out
}

func (l *raftLog) append(entries ...LogEntry) {
	for _, e := range entries {
		l.entries = append(l.entries, cloneEntry(e))
	}
}

// truncateFrom drops all entries with Index >= raftIndex (preserving sentinel entries[0]).
func (l *raftLog) truncateFrom(raftIndex uint64) {
	if raftIndex <= l.baseIndex() {
		l.entries = l.entries[:1]
		return
	}
	idx, ok := l.sliceIndex(raftIndex)
	if !ok {
		return
	}
	l.entries = l.entries[:idx]
}

// isUpToDate reports whether a candidate's (lastLogIndex, lastLogTerm) is at least
// as up-to-date as this log (Raft §5.4.1).
func (l *raftLog) isUpToDate(candidateLastIndex, candidateLastTerm uint64) bool {
	myLastTerm := l.lastTerm()
	if candidateLastTerm != myLastTerm {
		return candidateLastTerm > myLastTerm
	}
	return candidateLastIndex >= l.lastIndex()
}

// firstIndexOfTerm returns the lowest index >= baseIndex+1 whose term equals targetTerm.
func (l *raftLog) firstIndexOfTerm(targetTerm uint64, upTo uint64) uint64 {
	idx, ok := l.sliceIndex(upTo)
	if !ok {
		idx = len(l.entries) - 1
	}
	for idx > 1 && l.entries[idx-1].Term == targetTerm {
		idx--
	}
	return l.entries[idx].Index
}

// cloneAll returns a deep copy of all non-sentinel entries in ascending index order.
func (l *raftLog) cloneAll() []LogEntry {
	if len(l.entries) <= 1 {
		return nil
	}
	out := make([]LogEntry, len(l.entries)-1)
	for i := 1; i < len(l.entries); i++ {
		out[i-1] = cloneEntry(l.entries[i])
	}
	return out
}

// compactTo discards all log entries up through index and updates sentinel entries[0]
// to (index, term). If an entry at index already exists with matching term, its suffix
// is preserved; otherwise the entire log is replaced by the new sentinel.
func (l *raftLog) compactTo(index, term uint64) {
	if index <= l.baseIndex() {
		return
	}
	if idx, ok := l.sliceIndex(index); ok && l.entries[idx].Term == term {
		suffix := l.entries[idx+1:]
		next := make([]LogEntry, 1, 1+len(suffix))
		next[0] = LogEntry{Index: index, Term: term}
		next = append(next, suffix...)
		l.entries = next
		return
	}
	l.entries = []LogEntry{{Index: index, Term: term}}
}

// entryCount returns the number of non-sentinel log entries currently in memory.
func (l *raftLog) entryCount() int {
	return len(l.entries) - 1
}
