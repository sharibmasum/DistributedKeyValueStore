package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
)

func TestDiskStorageRoundTripAcrossReopen(t *testing.T) {
	dir := t.TempDir()

	d, err := OpenDisk(dir)
	if err != nil {
		t.Fatalf("OpenDisk failed: %v", err)
	}

	if err := d.SaveMeta(HardState{CurrentTerm: 5, VotedFor: 3}); err != nil {
		t.Fatalf("SaveMeta failed: %v", err)
	}
	if err := d.AppendLog([]raft.LogEntry{
		{Index: 1, Term: 1, NoOp: true},
		{Index: 2, Term: 1, Command: []byte("put k1=v1")},
		{Index: 3, Term: 2, Command: []byte("put k2=v2")},
		{Index: 4, Term: 2, Command: []byte("stale")},
	}); err != nil {
		t.Fatalf("AppendLog failed: %v", err)
	}
	if err := d.TruncateLogFrom(4); err != nil {
		t.Fatalf("TruncateLogFrom failed: %v", err)
	}
	if err := d.AppendLog([]raft.LogEntry{
		{Index: 4, Term: 3, Command: []byte("put k3=v3")},
	}); err != nil {
		t.Fatalf("AppendLog after truncate failed: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen from disk and verify exact state.
	d2, err := OpenDisk(dir)
	if err != nil {
		t.Fatalf("reopen OpenDisk failed: %v", err)
	}
	defer d2.Close()

	meta, err := d2.LoadMeta()
	if err != nil || meta != (HardState{CurrentTerm: 5, VotedFor: 3}) {
		t.Fatalf("reopened meta = (%+v, %v), want {5 3}", meta, err)
	}

	entries, err := d2.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog failed: %v", err)
	}
	if len(entries) != 4 {
		t.Fatalf("len(entries) = %d, want 4", len(entries))
	}
	if !entries[0].NoOp || entries[0].Index != 1 {
		t.Fatalf("entry[0] = %+v, want NoOp at index 1", entries[0])
	}
	if entries[3].Term != 3 || !bytes.Equal(entries[3].Command, []byte("put k3=v3")) {
		t.Fatalf("entry[3] = %+v, want term 3 'put k3=v3'", entries[3])
	}
}

func TestDiskStorageTornTailTruncatedCleanly(t *testing.T) {
	dir := t.TempDir()
	d, err := OpenDisk(dir)
	if err != nil {
		t.Fatalf("OpenDisk failed: %v", err)
	}
	if err := d.AppendLog([]raft.LogEntry{
		{Index: 1, Term: 1, Command: []byte("ok-1")},
		{Index: 2, Term: 1, Command: []byte("ok-2")},
	}); err != nil {
		t.Fatalf("AppendLog failed: %v", err)
	}
	validSize := d.WALSizeBytes()
	_ = d.Close()

	// Simulate a power-loss torn write by appending partial garbage bytes to wal.bin.
	walPath := filepath.Join(dir, walFileName)
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open wal for torn tail failed: %v", err)
	}
	_, _ = f.Write([]byte{0x20, 0x00, 0x00, 0x00, 0x01, 0xde, 0xad})
	_ = f.Close()

	// Reopen must recover entries 1..2 and truncate the torn tail back to validSize.
	d2, err := OpenDisk(dir)
	if err != nil {
		t.Fatalf("reopen after torn tail failed: %v", err)
	}
	defer d2.Close()

	if d2.WALSizeBytes() != validSize {
		t.Fatalf("WALSizeBytes after recovery = %d, want %d", d2.WALSizeBytes(), validSize)
	}
	entries, _ := d2.LoadLog()
	if len(entries) != 2 || !bytes.Equal(entries[1].Command, []byte("ok-2")) {
		t.Fatalf("recovered entries = %+v, want 2 valid entries", entries)
	}
}

func TestDiskStorageMidFileCorruptionFailsClosed(t *testing.T) {
	dir := t.TempDir()
	d, err := OpenDisk(dir)
	if err != nil {
		t.Fatalf("OpenDisk failed: %v", err)
	}
	if err := d.AppendLog([]raft.LogEntry{
		{Index: 1, Term: 1, Command: []byte("first")},
		{Index: 2, Term: 1, Command: []byte("second")},
	}); err != nil {
		t.Fatalf("AppendLog failed: %v", err)
	}
	_ = d.Close()

	// Flip a byte inside the first record (mid-file, since record 2 follows it).
	walPath := filepath.Join(dir, walFileName)
	raw, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("ReadFile wal failed: %v", err)
	}
	raw[walHeaderSize+6] ^= 0xFF
	if err := os.WriteFile(walPath, raw, 0o644); err != nil {
		t.Fatalf("WriteFile wal failed: %v", err)
	}

	if _, err := OpenDisk(dir); !errors.Is(err, ErrCorruptWAL) {
		t.Fatalf("expected ErrCorruptWAL on mid-file corruption, got %v", err)
	}
}

func TestDiskStorageCorruptHeaderAndMetaFailClosed(t *testing.T) {
	dir := t.TempDir()
	d, err := OpenDisk(dir)
	if err != nil {
		t.Fatalf("OpenDisk failed: %v", err)
	}
	_ = d.SaveMeta(HardState{CurrentTerm: 2, VotedFor: 1})
	_ = d.Close()

	// Corrupt meta.bin CRC.
	metaPath := filepath.Join(dir, metaFileName)
	raw, _ := os.ReadFile(metaPath)
	raw[len(raw)-1] ^= 0x01
	_ = os.WriteFile(metaPath, raw, 0o644)

	if _, err := OpenDisk(dir); !errors.Is(err, ErrCorruptMeta) {
		t.Fatalf("expected ErrCorruptMeta, got %v", err)
	}

	// Restore valid meta and corrupt wal.bin magic.
	raw[len(raw)-1] ^= 0x01
	_ = os.WriteFile(metaPath, raw, 0o644)

	walPath := filepath.Join(dir, walFileName)
	walRaw, _ := os.ReadFile(walPath)
	walRaw[0] = 'X'
	_ = os.WriteFile(walPath, walRaw, 0o644)

	if _, err := OpenDisk(dir); !errors.Is(err, ErrCorruptWAL) {
		t.Fatalf("expected ErrCorruptWAL on bad magic, got %v", err)
	}
}

func TestDiskStorageSnapshotCompactsWALAndIgnoresTmpFiles(t *testing.T) {
	dir := t.TempDir()
	// Plant a leftover .tmp file as if a previous atomic write crashed mid-flight.
	_ = os.WriteFile(filepath.Join(dir, metaFileName+".tmp"), []byte("garbage"), 0o644)

	d, err := OpenDisk(dir)
	if err != nil {
		t.Fatalf("OpenDisk with leftover .tmp failed: %v", err)
	}
	for i := uint64(1); i <= 10; i++ {
		_ = d.AppendLog([]raft.LogEntry{{Index: i, Term: 1, Command: bytes.Repeat([]byte("a"), 128)}})
	}
	sizeBefore := d.WALSizeBytes()

	if err := d.SaveSnapshot(Snapshot{
		LastIncludedIndex: 8,
		LastIncludedTerm:  1,
		Data:              []byte("snap-8"),
	}); err != nil {
		t.Fatalf("SaveSnapshot failed: %v", err)
	}
	sizeAfter := d.WALSizeBytes()
	if sizeAfter >= sizeBefore {
		t.Fatalf("expected WAL compaction to shrink wal.bin: before=%d after=%d", sizeBefore, sizeAfter)
	}
	_ = d.Close()

	d2, err := OpenDisk(dir)
	if err != nil {
		t.Fatalf("reopen after snapshot failed: %v", err)
	}
	defer d2.Close()

	snap, _ := d2.LoadSnapshot()
	if snap.LastIncludedIndex != 8 || !bytes.Equal(snap.Data, []byte("snap-8")) {
		t.Fatalf("reopened snapshot = %+v, want idx=8 'snap-8'", snap)
	}
	entries, _ := d2.LoadLog()
	if len(entries) != 2 || entries[0].Index != 9 || entries[1].Index != 10 {
		t.Fatalf("reopened post-snapshot entries = %+v, want [9, 10]", entries)
	}
}
