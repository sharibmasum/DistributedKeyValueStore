package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
)

const (
	walHeaderSize   = 6
	walFormatVer    = uint16(1)
	walRecAppend    = uint8(1)
	walRecTruncate  = uint8(2)
	walFlagNoOp       = uint8(1 << 0)
	walFlagConfigAdd  = uint8(1 << 1)
	walFlagConfigRem  = uint8(1 << 2)
	walRecordHeader   = 4 // uint32 RecordLen
	walRecordCRC    = 4 // uint32 CRC32C
)

var (
	walMagic      = [4]byte{'R', 'K', 'V', 'L'}
	crc32cTable   = crc32.MakeTable(crc32.Castagnoli)
	ErrCorruptWAL = errors.New("storage: corrupt WAL")
)

func encodeAppendPayload(e raft.LogEntry) []byte {
	// Index(8) + Term(8) + Flags(1) + CmdLen(4) + Command
	cmd := e.Command
	var flags uint8
	if e.NoOp {
		flags |= walFlagNoOp
	}
	if e.ConfigOp == raft.ConfigAddServer || e.ConfigOp == raft.ConfigRemoveServer {
		if e.ConfigOp == raft.ConfigAddServer {
			flags |= walFlagConfigAdd
		} else {
			flags |= walFlagConfigRem
		}
		var peerBuf [8]byte
		binary.LittleEndian.PutUint64(peerBuf[:], e.ConfigPeer)
		cmd = peerBuf[:]
	}
	buf := make([]byte, 8+8+1+4+len(cmd))
	binary.LittleEndian.PutUint64(buf[0:8], e.Index)
	binary.LittleEndian.PutUint64(buf[8:16], e.Term)
	buf[16] = flags
	binary.LittleEndian.PutUint32(buf[17:21], uint32(len(cmd)))
	copy(buf[21:], cmd)
	return buf
}

func decodeAppendPayload(payload []byte) (raft.LogEntry, error) {
	if len(payload) < 21 {
		return raft.LogEntry{}, fmt.Errorf("%w: append payload too short (%d bytes)", ErrCorruptWAL, len(payload))
	}
	idx := binary.LittleEndian.Uint64(payload[0:8])
	term := binary.LittleEndian.Uint64(payload[8:16])
	flags := payload[16]
	cmdLen := binary.LittleEndian.Uint32(payload[17:21])
	if int(cmdLen) != len(payload)-21 {
		return raft.LogEntry{}, fmt.Errorf("%w: append command length mismatch", ErrCorruptWAL)
	}
	var (
		cmd        []byte
		configOp   raft.ConfigChangeType
		configPeer uint64
	)
	if (flags & walFlagConfigAdd) != 0 {
		configOp = raft.ConfigAddServer
	} else if (flags & walFlagConfigRem) != 0 {
		configOp = raft.ConfigRemoveServer
	}
	if configOp != raft.ConfigNone {
		if cmdLen != 8 {
			return raft.LogEntry{}, fmt.Errorf("%w: config change payload length %d != 8", ErrCorruptWAL, cmdLen)
		}
		configPeer = binary.LittleEndian.Uint64(payload[21:29])
	} else if cmdLen > 0 {
		cmd = make([]byte, cmdLen)
		copy(cmd, payload[21:])
	}
	return raft.LogEntry{
		Index:      idx,
		Term:       term,
		Command:    cmd,
		NoOp:       (flags & walFlagNoOp) != 0,
		ConfigOp:   configOp,
		ConfigPeer: configPeer,
	}, nil
}

func encodeTruncatePayload(fromIndex uint64) []byte {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], fromIndex)
	return buf[:]
}

func decodeTruncatePayload(payload []byte) (uint64, error) {
	if len(payload) != 8 {
		return 0, fmt.Errorf("%w: truncate payload length %d != 8", ErrCorruptWAL, len(payload))
	}
	return binary.LittleEndian.Uint64(payload), nil
}

func encodeWALRecord(recType uint8, payload []byte) []byte {
	recLen := uint32(1 + len(payload))
	frame := make([]byte, walRecordHeader+int(recLen)+walRecordCRC)
	binary.LittleEndian.PutUint32(frame[0:4], recLen)
	frame[4] = recType
	copy(frame[5:5+len(payload)], payload)
	checksum := crc32.Checksum(frame[:walRecordHeader+int(recLen)], crc32cTable)
	binary.LittleEndian.PutUint32(frame[walRecordHeader+int(recLen):], checksum)
	return frame
}

func writeWALHeader(f *os.File) error {
	var hdr [walHeaderSize]byte
	copy(hdr[0:4], walMagic[:])
	binary.LittleEndian.PutUint16(hdr[4:6], walFormatVer)
	_, err := f.Write(hdr[:])
	return err
}

// replayWAL scans wal.bin from byte 0, validates its header, replays valid records
// into an in-memory log slice, and truncates any torn tail record to the last valid offset.
// Corrupt headers or mid-file corruption fail closed with ErrCorruptWAL.
func replayWAL(f *os.File, syncFile bool) ([]raft.LogEntry, int64, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, 0, err
	}
	fileSize := info.Size()
	if fileSize == 0 {
		if err := writeWALHeader(f); err != nil {
			return nil, 0, err
		}
		if syncFile {
			if err := f.Sync(); err != nil {
				return nil, 0, err
			}
		}
		return nil, walHeaderSize, nil
	}
	if fileSize < walHeaderSize {
		return nil, 0, fmt.Errorf("%w: header truncated (%d bytes)", ErrCorruptWAL, fileSize)
	}

	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, 0, err
	}
	var hdr [walHeaderSize]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		return nil, 0, err
	}
	if hdr[0] != walMagic[0] || hdr[1] != walMagic[1] || hdr[2] != walMagic[2] || hdr[3] != walMagic[3] {
		return nil, 0, fmt.Errorf("%w: invalid magic %q", ErrCorruptWAL, hdr[0:4])
	}
	if ver := binary.LittleEndian.Uint16(hdr[4:6]); ver != walFormatVer {
		return nil, 0, fmt.Errorf("%w: unsupported version %d", ErrCorruptWAL, ver)
	}

	var entries []raft.LogEntry
	offset := int64(walHeaderSize)

	for offset < fileSize {
		remaining := fileSize - offset
		if remaining < walRecordHeader {
			// Torn tail: partial record length prefix at EOF.
			if err := truncateWAL(f, offset, syncFile); err != nil {
				return nil, 0, err
			}
			return entries, offset, nil
		}

		var lenBuf [walRecordHeader]byte
		if _, err := f.ReadAt(lenBuf[:], offset); err != nil {
			return nil, 0, err
		}
		recLen := binary.LittleEndian.Uint32(lenBuf[:])
		if recLen < 1 {
			if offset+walRecordHeader >= fileSize {
				if err := truncateWAL(f, offset, syncFile); err != nil {
					return nil, 0, err
				}
				return entries, offset, nil
			}
			return nil, 0, fmt.Errorf("%w: zero-length record mid-file at offset %d", ErrCorruptWAL, offset)
		}

		totalFrame := int64(walRecordHeader) + int64(recLen) + int64(walRecordCRC)
		if offset+totalFrame > fileSize {
			// Torn tail: declared record extends past EOF.
			if err := truncateWAL(f, offset, syncFile); err != nil {
				return nil, 0, err
			}
			return entries, offset, nil
		}

		frame := make([]byte, totalFrame)
		if _, err := f.ReadAt(frame, offset); err != nil {
			return nil, 0, err
		}

		wantCRC := binary.LittleEndian.Uint32(frame[totalFrame-walRecordCRC:])
		gotCRC := crc32.Checksum(frame[:totalFrame-walRecordCRC], crc32cTable)
		if gotCRC != wantCRC {
			if offset+totalFrame == fileSize {
				// Torn tail: CRC mismatch on the very last record.
				if err := truncateWAL(f, offset, syncFile); err != nil {
					return nil, 0, err
				}
				return entries, offset, nil
			}
			// Mid-file corruption: bytes exist after this corrupt record.
			return nil, 0, fmt.Errorf("%w: CRC mismatch mid-file at offset %d", ErrCorruptWAL, offset)
		}

		recType := frame[4]
		payload := frame[5 : totalFrame-walRecordCRC]
		switch recType {
		case walRecAppend:
			e, err := decodeAppendPayload(payload)
			if err != nil {
				return nil, 0, err
			}
			entries = append(entries, e)
		case walRecTruncate:
			fromIdx, err := decodeTruncatePayload(payload)
			if err != nil {
				return nil, 0, err
			}
			cut := len(entries)
			for i, e := range entries {
				if e.Index >= fromIdx {
					cut = i
					break
				}
			}
			entries = entries[:cut]
		default:
			return nil, 0, fmt.Errorf("%w: unknown record type %d at offset %d", ErrCorruptWAL, recType, offset)
		}

		offset += totalFrame
	}

	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return nil, 0, err
	}
	return entries, offset, nil
}

func truncateWAL(f *os.File, validOffset int64, syncFile bool) error {
	if err := f.Truncate(validOffset); err != nil {
		return err
	}
	if _, err := f.Seek(validOffset, io.SeekStart); err != nil {
		return err
	}
	if syncFile {
		return f.Sync()
	}
	return nil
}
