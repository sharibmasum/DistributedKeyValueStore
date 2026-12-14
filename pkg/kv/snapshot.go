package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
)

const kvSnapVersion = uint16(1)

var ErrCorruptSnapshot = errors.New("kv: corrupt snapshot payload")

// EncodeSnapshot deterministically encodes both the KV map and the client
// deduplication table into a binary snapshot payload.
func EncodeSnapshot(data map[string]string, dedup map[uint64]dedupEntry) []byte {
	var buf []byte
	var tmp8 [8]byte

	// Version (2 bytes)
	buf = binary.LittleEndian.AppendUint16(buf, kvSnapVersion)

	// Sorted KV entries
	keys := make([]string, 0, len(data))
	for k := range data {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(keys)))
	for _, k := range keys {
		v := data[k]
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(k)))
		buf = append(buf, k...)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(v)))
		buf = append(buf, v...)
	}

	// Sorted dedup entries
	cids := make([]uint64, 0, len(dedup))
	for cid := range dedup {
		cids = append(cids, cid)
	}
	slices.Sort(cids)

	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(cids)))
	for _, cid := range cids {
		d := dedup[cid]
		binary.LittleEndian.PutUint64(tmp8[:], cid)
		buf = append(buf, tmp8[:]...)
		binary.LittleEndian.PutUint64(tmp8[:], d.SeqNum)
		buf = append(buf, tmp8[:]...)
		buf = append(buf, byte(d.Reply.Err))
		if d.Reply.Found {
			buf = append(buf, 1)
		} else {
			buf = append(buf, 0)
		}
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(d.Reply.Value)))
		buf = append(buf, d.Reply.Value...)
	}

	return buf
}

// DecodeSnapshot reconstructs the KV map and client deduplication table from
// a binary payload produced by EncodeSnapshot.
func DecodeSnapshot(raw []byte) (map[string]string, map[uint64]dedupEntry, error) {
	if len(raw) < 2+4+4 {
		return nil, nil, fmt.Errorf("%w: buffer too short (%d bytes)", ErrCorruptSnapshot, len(raw))
	}
	pos := 0
	ver := binary.LittleEndian.Uint16(raw[pos : pos+2])
	pos += 2
	if ver != kvSnapVersion {
		return nil, nil, fmt.Errorf("%w: unsupported version %d", ErrCorruptSnapshot, ver)
	}

	kvCount := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
	pos += 4
	data := make(map[string]string, kvCount)
	for i := 0; i < kvCount; i++ {
		if pos+4 > len(raw) {
			return nil, nil, fmt.Errorf("%w: truncated key length", ErrCorruptSnapshot)
		}
		kLen := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		if pos+kLen+4 > len(raw) {
			return nil, nil, fmt.Errorf("%w: truncated key", ErrCorruptSnapshot)
		}
		k := string(raw[pos : pos+kLen])
		pos += kLen

		vLen := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		if pos+vLen > len(raw) {
			return nil, nil, fmt.Errorf("%w: truncated value", ErrCorruptSnapshot)
		}
		v := string(raw[pos : pos+vLen])
		pos += vLen
		data[k] = v
	}

	if pos+4 > len(raw) {
		return nil, nil, fmt.Errorf("%w: truncated dedup count", ErrCorruptSnapshot)
	}
	dedupCount := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
	pos += 4
	dedup := make(map[uint64]dedupEntry, dedupCount)
	for i := 0; i < dedupCount; i++ {
		if pos+8+8+1+1+4 > len(raw) {
			return nil, nil, fmt.Errorf("%w: truncated dedup entry header", ErrCorruptSnapshot)
		}
		cid := binary.LittleEndian.Uint64(raw[pos : pos+8])
		pos += 8
		seq := binary.LittleEndian.Uint64(raw[pos : pos+8])
		pos += 8
		errCode := ErrorCode(raw[pos])
		pos++
		found := raw[pos] != 0
		pos++
		vLen := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		if pos+vLen > len(raw) {
			return nil, nil, fmt.Errorf("%w: truncated dedup reply value", ErrCorruptSnapshot)
		}
		val := string(raw[pos : pos+vLen])
		pos += vLen
		dedup[cid] = dedupEntry{
			SeqNum: seq,
			Reply: ClientReply{
				Err:   errCode,
				Found: found,
				Value: val,
			},
		}
	}

	if pos != len(raw) {
		return nil, nil, fmt.Errorf("%w: %d trailing bytes", ErrCorruptSnapshot, len(raw)-pos)
	}
	return data, dedup, nil
}
