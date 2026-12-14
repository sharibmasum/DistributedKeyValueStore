package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
)

var ErrCorruptCommand = errors.New("kv: corrupt encoded command")

// EncodeCommand serializes a Command into a compact little-endian binary frame:
// Op(1) | ClientID(8) | SeqNum(8) | KeyLen(4) | ValLen(4) | Key | Value.
func EncodeCommand(cmd Command) []byte {
	keyLen := len(cmd.Key)
	valLen := len(cmd.Value)
	buf := make([]byte, 1+8+8+4+4+keyLen+valLen)
	buf[0] = byte(cmd.Op)
	binary.LittleEndian.PutUint64(buf[1:9], cmd.ClientID)
	binary.LittleEndian.PutUint64(buf[9:17], cmd.SeqNum)
	binary.LittleEndian.PutUint32(buf[17:21], uint32(keyLen))
	binary.LittleEndian.PutUint32(buf[21:25], uint32(valLen))
	copy(buf[25:25+keyLen], cmd.Key)
	copy(buf[25+keyLen:], cmd.Value)
	return buf
}

// DecodeCommand deserializes a binary frame produced by EncodeCommand.
func DecodeCommand(data []byte) (Command, error) {
	if len(data) < 25 {
		return Command{}, fmt.Errorf("%w: buffer too short (%d bytes)", ErrCorruptCommand, len(data))
	}
	op := OpType(data[0])
	if op != OpGet && op != OpPut && op != OpDelete {
		return Command{}, fmt.Errorf("%w: invalid op %d", ErrCorruptCommand, op)
	}
	clientID := binary.LittleEndian.Uint64(data[1:9])
	seqNum := binary.LittleEndian.Uint64(data[9:17])
	keyLen := binary.LittleEndian.Uint32(data[17:21])
	valLen := binary.LittleEndian.Uint32(data[21:25])

	expected := 25 + int(keyLen) + int(valLen)
	if len(data) != expected {
		return Command{}, fmt.Errorf("%w: length %d != expected %d", ErrCorruptCommand, len(data), expected)
	}
	key := string(data[25 : 25+keyLen])
	val := string(data[25+keyLen:])
	return Command{
		Op:       op,
		Key:      key,
		Value:    val,
		ClientID: clientID,
		SeqNum:   seqNum,
	}, nil
}
