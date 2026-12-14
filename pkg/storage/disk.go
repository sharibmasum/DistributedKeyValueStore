package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
)

const (
	metaFileName     = "meta.bin"
	walFileName      = "wal.bin"
	snapshotFileName = "snapshot.bin"
	metaFileSize     = 4 + 2 + 8 + 8 + 4 // magic + ver + term + votedFor + crc32c
	snapHeaderSize   = 4 + 2 + 8 + 8 + 8 // magic + ver + idx + term + dataLen
	fileFormatVer    = uint16(1)
)

var (
	metaMagic          = [4]byte{'R', 'K', 'V', 'M'}
	snapMagic          = [4]byte{'R', 'K', 'V', 'S'}
	ErrCorruptMeta     = errors.New("storage: corrupt meta.bin")
	ErrCorruptSnapshot = errors.New("storage: corrupt snapshot.bin")
)

// DiskOptions configures DiskStorage durability behavior.
type DiskOptions struct {
	// SyncWrites calls fsync on every metadata, WAL, and snapshot write when true.
	// Defaults to true via OpenDisk; set false only for explicit benchmark ablations.
	SyncWrites bool
}

// DiskStorage implements Storage using crash-safe atomic files (meta.bin, snapshot.bin)
// and an append-only CRC32C-checked WAL (wal.bin).
type DiskStorage struct {
	mu         sync.Mutex
	dir        string
	syncWrites bool

	walFile *os.File
	walSize int64

	meta HardState
	log  []raft.LogEntry
	snap Snapshot
}

// OpenDisk opens or initializes a DiskStorage directory with SyncWrites enabled.
func OpenDisk(dir string) (*DiskStorage, error) {
	return OpenDiskWithOptions(dir, DiskOptions{SyncWrites: true})
}

// OpenDiskWithOptions opens or initializes a DiskStorage directory with custom options.
func OpenDiskWithOptions(dir string, opts DiskOptions) (*DiskStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("storage: mkdir %s: %w", dir, err)
	}

	d := &DiskStorage{
		dir:        dir,
		syncWrites: opts.SyncWrites,
	}

	if err := d.loadMetaFromDisk(); err != nil {
		return nil, err
	}
	if err := d.loadSnapshotFromDisk(); err != nil {
		return nil, err
	}

	walPath := filepath.Join(dir, walFileName)
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("storage: open wal: %w", err)
	}

	entries, validSize, err := replayWAL(f, opts.SyncWrites)
	if err != nil {
		_ = f.Close()
		return nil, err
	}

	// Filter out any WAL entries already covered by the latest persisted snapshot.
	var filtered []raft.LogEntry
	for _, e := range entries {
		if e.Index > d.snap.LastIncludedIndex {
			filtered = append(filtered, e)
		}
	}

	d.walFile = f
	d.walSize = validSize
	d.log = filtered
	return d, nil
}

// WALSizeBytes returns the current on-disk size of wal.bin in bytes.
func (d *DiskStorage) WALSizeBytes() int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.walSize
}

func (d *DiskStorage) SaveMeta(state HardState) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	var buf [metaFileSize]byte
	copy(buf[0:4], metaMagic[:])
	binary.LittleEndian.PutUint16(buf[4:6], fileFormatVer)
	binary.LittleEndian.PutUint64(buf[6:14], state.CurrentTerm)
	binary.LittleEndian.PutUint64(buf[14:22], state.VotedFor)
	crc := crc32.Checksum(buf[:22], crc32cTable)
	binary.LittleEndian.PutUint32(buf[22:26], crc)

	if err := writeFileAtomic(d.dir, metaFileName, buf[:], d.syncWrites); err != nil {
		return err
	}
	d.meta = state
	return nil
}

func (d *DiskStorage) LoadMeta() (HardState, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.meta, nil
}

func (d *DiskStorage) AppendLog(entries []raft.LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	var batch []byte
	for _, e := range entries {
		frame := encodeWALRecord(walRecAppend, encodeAppendPayload(e))
		batch = append(batch, frame...)
	}

	n, err := d.walFile.Write(batch)
	if err != nil {
		return fmt.Errorf("storage: write wal append: %w", err)
	}
	if d.syncWrites {
		if err := d.walFile.Sync(); err != nil {
			return fmt.Errorf("storage: sync wal append: %w", err)
		}
	}
	d.walSize += int64(n)
	d.log = append(d.log, cloneEntries(entries)...)
	return nil
}

func (d *DiskStorage) TruncateLogFrom(index uint64) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	frame := encodeWALRecord(walRecTruncate, encodeTruncatePayload(index))
	n, err := d.walFile.Write(frame)
	if err != nil {
		return fmt.Errorf("storage: write wal truncate: %w", err)
	}
	if d.syncWrites {
		if err := d.walFile.Sync(); err != nil {
			return fmt.Errorf("storage: sync wal truncate: %w", err)
		}
	}
	d.walSize += int64(n)

	cut := len(d.log)
	for i, e := range d.log {
		if e.Index >= index {
			cut = i
			break
		}
	}
	if cut < len(d.log) {
		d.log = append([]raft.LogEntry(nil), d.log[:cut]...)
	}
	return nil
}

func (d *DiskStorage) LoadLog() ([]raft.LogEntry, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return cloneEntries(d.log), nil
}

func (d *DiskStorage) SaveSnapshot(snap Snapshot) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	buf := make([]byte, snapHeaderSize+len(snap.Data)+4)
	copy(buf[0:4], snapMagic[:])
	binary.LittleEndian.PutUint16(buf[4:6], fileFormatVer)
	binary.LittleEndian.PutUint64(buf[6:14], snap.LastIncludedIndex)
	binary.LittleEndian.PutUint64(buf[14:22], snap.LastIncludedTerm)
	binary.LittleEndian.PutUint64(buf[22:30], uint64(len(snap.Data)))
	copy(buf[30:30+len(snap.Data)], snap.Data)
	crc := crc32.Checksum(buf[:30+len(snap.Data)], crc32cTable)
	binary.LittleEndian.PutUint32(buf[30+len(snap.Data):], crc)

	if err := writeFileAtomic(d.dir, snapshotFileName, buf, d.syncWrites); err != nil {
		return err
	}

	d.snap = Snapshot{
		LastIncludedIndex: snap.LastIncludedIndex,
		LastIncludedTerm:  snap.LastIncludedTerm,
		Data:              cloneBytes(snap.Data),
	}

	// Compact in-memory log and rewrite wal.bin atomically with only post-snapshot entries.
	var remaining []raft.LogEntry
	for _, e := range d.log {
		if e.Index > snap.LastIncludedIndex {
			remaining = append(remaining, e)
		}
	}
	if err := d.rewriteWALLocked(remaining); err != nil {
		return err
	}
	d.log = remaining
	return nil
}

func (d *DiskStorage) LoadSnapshot() (Snapshot, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return Snapshot{
		LastIncludedIndex: d.snap.LastIncludedIndex,
		LastIncludedTerm:  d.snap.LastIncludedTerm,
		Data:              cloneBytes(d.snap.Data),
	}, nil
}

func (d *DiskStorage) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.walFile == nil {
		return nil
	}
	err := d.walFile.Close()
	d.walFile = nil
	return err
}

func (d *DiskStorage) rewriteWALLocked(entries []raft.LogEntry) error {
	var buf []byte
	var hdr [walHeaderSize]byte
	copy(hdr[0:4], walMagic[:])
	binary.LittleEndian.PutUint16(hdr[4:6], walFormatVer)
	buf = append(buf, hdr[:]...)
	for _, e := range entries {
		buf = append(buf, encodeWALRecord(walRecAppend, encodeAppendPayload(e))...)
	}

	if d.walFile != nil {
		if err := d.walFile.Close(); err != nil {
			return err
		}
		d.walFile = nil
	}

	if err := writeFileAtomic(d.dir, walFileName, buf, d.syncWrites); err != nil {
		return err
	}

	f, err := os.OpenFile(filepath.Join(d.dir, walFileName), os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	d.walFile = f
	d.walSize = int64(len(buf))
	return nil
}

func (d *DiskStorage) loadMetaFromDisk() error {
	data, err := os.ReadFile(filepath.Join(d.dir, metaFileName))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(data) != metaFileSize {
		return fmt.Errorf("%w: unexpected size %d", ErrCorruptMeta, len(data))
	}
	if data[0] != metaMagic[0] || data[1] != metaMagic[1] || data[2] != metaMagic[2] || data[3] != metaMagic[3] {
		return fmt.Errorf("%w: invalid magic %q", ErrCorruptMeta, data[0:4])
	}
	if ver := binary.LittleEndian.Uint16(data[4:6]); ver != fileFormatVer {
		return fmt.Errorf("%w: unsupported version %d", ErrCorruptMeta, ver)
	}
	wantCRC := binary.LittleEndian.Uint32(data[22:26])
	gotCRC := crc32.Checksum(data[:22], crc32cTable)
	if gotCRC != wantCRC {
		return fmt.Errorf("%w: CRC mismatch", ErrCorruptMeta)
	}
	d.meta = HardState{
		CurrentTerm: binary.LittleEndian.Uint64(data[6:14]),
		VotedFor:    binary.LittleEndian.Uint64(data[14:22]),
	}
	return nil
}

func (d *DiskStorage) loadSnapshotFromDisk() error {
	data, err := os.ReadFile(filepath.Join(d.dir, snapshotFileName))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(data) < snapHeaderSize+4 {
		return fmt.Errorf("%w: truncated (%d bytes)", ErrCorruptSnapshot, len(data))
	}
	if data[0] != snapMagic[0] || data[1] != snapMagic[1] || data[2] != snapMagic[2] || data[3] != snapMagic[3] {
		return fmt.Errorf("%w: invalid magic %q", ErrCorruptSnapshot, data[0:4])
	}
	if ver := binary.LittleEndian.Uint16(data[4:6]); ver != fileFormatVer {
		return fmt.Errorf("%w: unsupported version %d", ErrCorruptSnapshot, ver)
	}
	dataLen := binary.LittleEndian.Uint64(data[22:30])
	if uint64(len(data)) != snapHeaderSize+dataLen+4 {
		return fmt.Errorf("%w: length mismatch", ErrCorruptSnapshot)
	}
	wantCRC := binary.LittleEndian.Uint32(data[snapHeaderSize+dataLen:])
	gotCRC := crc32.Checksum(data[:snapHeaderSize+dataLen], crc32cTable)
	if gotCRC != wantCRC {
		return fmt.Errorf("%w: CRC mismatch", ErrCorruptSnapshot)
	}
	payload := make([]byte, dataLen)
	copy(payload, data[snapHeaderSize:snapHeaderSize+dataLen])
	d.snap = Snapshot{
		LastIncludedIndex: binary.LittleEndian.Uint64(data[6:14]),
		LastIncludedTerm:  binary.LittleEndian.Uint64(data[14:22]),
		Data:              payload,
	}
	return nil
}

// writeFileAtomic writes data to <name>.tmp, fsyncs the temp file, atomically
// renames it over <name>, and fsyncs the parent directory.
func writeFileAtomic(dir, name string, data []byte, syncWrites bool) error {
	tmpPath := filepath.Join(dir, name+".tmp")
	finalPath := filepath.Join(dir, name)

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if syncWrites {
		if err := f.Sync(); err != nil {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return err
		}
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if syncWrites {
		dirFile, err := os.Open(dir)
		if err != nil {
			return err
		}
		syncErr := dirFile.Sync()
		closeErr := dirFile.Close()
		if syncErr != nil {
			return syncErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}
