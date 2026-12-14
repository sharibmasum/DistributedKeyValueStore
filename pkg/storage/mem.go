package storage

import (
	"sync"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
)

// MemStorage is a thread-safe, in-memory Storage implementation that retains
// persisted state across simulated node crashes and restarts.
type MemStorage struct {
	mu   sync.Mutex
	meta HardState
	log  []raft.LogEntry
	snap Snapshot
}

// NewMemStorage creates an empty MemStorage.
func NewMemStorage() *MemStorage {
	return &MemStorage{}
}

func cloneBytes(src []byte) []byte {
	if src == nil {
		return nil
	}
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}

func cloneEntries(src []raft.LogEntry) []raft.LogEntry {
	if len(src) == 0 {
		return nil
	}
	dst := make([]raft.LogEntry, len(src))
	for i, e := range src {
		dst[i] = raft.LogEntry{
			Index:      e.Index,
			Term:       e.Term,
			Command:    cloneBytes(e.Command),
			NoOp:       e.NoOp,
			ConfigOp:   e.ConfigOp,
			ConfigPeer: e.ConfigPeer,
		}
	}
	return dst
}

func (m *MemStorage) SaveMeta(state HardState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.meta = state
	return nil
}

func (m *MemStorage) LoadMeta() (HardState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.meta, nil
}

func (m *MemStorage) AppendLog(entries []raft.LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.log = append(m.log, cloneEntries(entries)...)
	return nil
}

func (m *MemStorage) TruncateLogFrom(index uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cut := len(m.log)
	for i, e := range m.log {
		if e.Index >= index {
			cut = i
			break
		}
	}
	if cut < len(m.log) {
		m.log = append([]raft.LogEntry(nil), m.log[:cut]...)
	}
	return nil
}

func (m *MemStorage) LoadLog() ([]raft.LogEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return cloneEntries(m.log), nil
}

func (m *MemStorage) SaveSnapshot(snap Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.snap = Snapshot{
		LastIncludedIndex: snap.LastIncludedIndex,
		LastIncludedTerm:  snap.LastIncludedTerm,
		Data:              cloneBytes(snap.Data),
	}

	// Compact any persisted log entries covered by the snapshot.
	keepFrom := len(m.log)
	for i, e := range m.log {
		if e.Index > snap.LastIncludedIndex {
			keepFrom = i
			break
		}
	}
	if keepFrom == len(m.log) {
		m.log = nil
	} else if keepFrom > 0 {
		m.log = append([]raft.LogEntry(nil), m.log[keepFrom:]...)
	}
	return nil
}

func (m *MemStorage) LoadSnapshot() (Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return Snapshot{
		LastIncludedIndex: m.snap.LastIncludedIndex,
		LastIncludedTerm:  m.snap.LastIncludedTerm,
		Data:              cloneBytes(m.snap.Data),
	}, nil
}

// Close is a no-op for MemStorage so simulated restarts can reuse persisted state.
func (m *MemStorage) Close() error {
	return nil
}
