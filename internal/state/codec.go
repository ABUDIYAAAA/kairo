package state

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
)

const (
	binCmdMagic  byte = 0xCA
	binSnapMagic byte = 0xCB

	cmdOpPut    byte = 1
	cmdOpGet    byte = 2
	cmdOpDelete byte = 3

	cmdFlagClientID        byte = 1 << 4
	cmdFlagExpectedVersion byte = 1 << 5
	cmdFlagSeqNum          byte = 1 << 6
)

// AppendCommand encodes cmd in compact binary format into buf and returns the extended slice.
func AppendCommand(buf []byte, cmd *Command) []byte {
	var opByte byte
	switch cmd.Op {
	case OpPut:
		opByte = cmdOpPut
	case OpGet:
		opByte = cmdOpGet
	case OpDelete:
		opByte = cmdOpDelete
	}
	if cmd.ClientID != "" {
		opByte |= cmdFlagClientID
	}
	if cmd.SequenceNum != 0 {
		opByte |= cmdFlagSeqNum
	}
	if cmd.ExpectedVersion != nil {
		opByte |= cmdFlagExpectedVersion
	}

	buf = append(buf, binCmdMagic, opByte)
	buf = binary.AppendUvarint(buf, uint64(len(cmd.Key)))
	buf = append(buf, cmd.Key...)

	if cmd.Op == OpPut {
		buf = binary.AppendUvarint(buf, uint64(len(cmd.Value)))
		buf = append(buf, cmd.Value...)
	}

	if cmd.ClientID != "" {
		buf = binary.AppendUvarint(buf, uint64(len(cmd.ClientID)))
		buf = append(buf, cmd.ClientID...)
	}
	if cmd.SequenceNum != 0 {
		buf = binary.LittleEndian.AppendUint64(buf, cmd.SequenceNum)
	}

	if cmd.ExpectedVersion != nil {
		buf = binary.LittleEndian.AppendUint64(buf, *cmd.ExpectedVersion)
	}

	return buf
}

// EncodeCommand encodes cmd into a freshly sized binary slice.
func EncodeCommand(cmd *Command) []byte {
	est := 16 + len(cmd.Key) + len(cmd.Value) + len(cmd.ClientID)
	if cmd.ExpectedVersion != nil {
		est += 8
	}
	buf := make([]byte, 0, est)
	return AppendCommand(buf, cmd)
}

// DecodeCommand decodes a binary (or legacy JSON) encoded Command into out.
func DecodeCommand(data []byte, out *Command) error {
	if len(data) == 0 {
		return fmt.Errorf("%w: empty command", ErrInvalidCommand)
	}
	if data[0] != binCmdMagic {
		if err := json.Unmarshal(data, out); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidCommand, err)
		}
		return nil
	}
	if len(data) < 2 {
		return fmt.Errorf("%w: truncated header", ErrInvalidCommand)
	}

	opAndFlags := data[1]
	opCode := opAndFlags & 0x0F
	switch opCode {
	case cmdOpPut:
		out.Op = OpPut
	case cmdOpGet:
		out.Op = OpGet
	case cmdOpDelete:
		out.Op = OpDelete
	default:
		return fmt.Errorf("%w: unknown op code %d", ErrInvalidCommand, opCode)
	}

	pos := 2

	keyLen, n := binary.Uvarint(data[pos:])
	if n <= 0 || pos+n+int(keyLen) > len(data) {
		return fmt.Errorf("%w: invalid key length", ErrInvalidCommand)
	}
	pos += n
	out.Key = string(data[pos : pos+int(keyLen)])
	pos += int(keyLen)

	if opCode == cmdOpPut {
		valLen, n := binary.Uvarint(data[pos:])
		if n <= 0 || pos+n+int(valLen) > len(data) {
			return fmt.Errorf("%w: invalid value length", ErrInvalidCommand)
		}
		pos += n
		out.Value = string(data[pos : pos+int(valLen)])
		pos += int(valLen)
	} else {
		out.Value = ""
	}

	if opAndFlags&cmdFlagClientID != 0 {
		cidLen, n := binary.Uvarint(data[pos:])
		if n <= 0 || pos+n+int(cidLen) > len(data) {
			return fmt.Errorf("%w: invalid client id", ErrInvalidCommand)
		}
		pos += n
		out.ClientID = string(data[pos : pos+int(cidLen)])
		pos += int(cidLen)
	} else {
		out.ClientID = ""
	}
	if opAndFlags&cmdFlagSeqNum != 0 {
		if pos+8 > len(data) {
			return fmt.Errorf("%w: truncated sequence num", ErrInvalidCommand)
		}
		out.SequenceNum = binary.LittleEndian.Uint64(data[pos : pos+8])
		pos += 8
	} else {
		out.SequenceNum = 0
	}

	if opAndFlags&cmdFlagExpectedVersion != 0 {
		if pos+8 > len(data) {
			return fmt.Errorf("%w: truncated expected version", ErrInvalidCommand)
		}
		ev := binary.LittleEndian.Uint64(data[pos : pos+8])
		out.ExpectedVersion = &ev
	} else {
		out.ExpectedVersion = nil
	}

	return nil
}

// EncodeSnapshot encodes SnapshotState in compact binary format.
func EncodeSnapshot(snap *SnapshotState) []byte {
	est := 32 + len(snap.Data)*48 + len(snap.ClientSessions)*48
	buf := make([]byte, 0, est)
	buf = append(buf, binSnapMagic)
	buf = binary.LittleEndian.AppendUint64(buf, snap.Revision)

	buf = binary.AppendUvarint(buf, uint64(len(snap.Data)))
	for k, item := range snap.Data {
		buf = binary.AppendUvarint(buf, uint64(len(k)))
		buf = append(buf, k...)
		buf = binary.AppendUvarint(buf, uint64(len(item.Value)))
		buf = append(buf, item.Value...)
		buf = binary.LittleEndian.AppendUint64(buf, item.Version)
		buf = binary.LittleEndian.AppendUint64(buf, item.ModRevision)
	}

	buf = binary.AppendUvarint(buf, uint64(len(snap.ClientSessions)))
	for cid, sess := range snap.ClientSessions {
		buf = binary.AppendUvarint(buf, uint64(len(cid)))
		buf = append(buf, cid...)
		buf = binary.LittleEndian.AppendUint64(buf, sess.SequenceNum)
		buf = binary.AppendUvarint(buf, uint64(len(sess.Item.Value)))
		buf = append(buf, sess.Item.Value...)
		buf = binary.LittleEndian.AppendUint64(buf, sess.Item.Version)
		buf = binary.LittleEndian.AppendUint64(buf, sess.Item.ModRevision)
	}
	return buf
}

// DecodeSnapshot decodes a binary (or legacy JSON) SnapshotState.
func DecodeSnapshot(data []byte) (*SnapshotState, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("empty snapshot data")
	}
	if data[0] != binSnapMagic {
		var snap SnapshotState
		if err := json.Unmarshal(data, &snap); err != nil {
			return nil, fmt.Errorf("failed to unmarshal snapshot: %w", err)
		}
		return &snap, nil
	}
	if len(data) < 9 {
		return nil, fmt.Errorf("truncated binary snapshot header")
	}

	pos := 1
	rev := binary.LittleEndian.Uint64(data[pos : pos+8])
	pos += 8

	count, n := binary.Uvarint(data[pos:])
	if n <= 0 {
		return nil, fmt.Errorf("invalid binary snapshot data count")
	}
	pos += n

	kvData := make(map[string]Item, count)
	for i := uint64(0); i < count; i++ {
		kLen, n := binary.Uvarint(data[pos:])
		if n <= 0 || pos+n+int(kLen) > len(data) {
			return nil, fmt.Errorf("truncated snapshot key")
		}
		pos += n
		k := string(data[pos : pos+int(kLen)])
		pos += int(kLen)

		vLen, n := binary.Uvarint(data[pos:])
		if n <= 0 || pos+n+int(vLen)+16 > len(data) {
			return nil, fmt.Errorf("truncated snapshot item")
		}
		pos += n
		v := string(data[pos : pos+int(vLen)])
		pos += int(vLen)

		ver := binary.LittleEndian.Uint64(data[pos : pos+8])
		pos += 8
		modRev := binary.LittleEndian.Uint64(data[pos : pos+8])
		pos += 8

		kvData[k] = Item{Value: v, Version: ver, ModRevision: modRev}
	}

	sessCount, n := binary.Uvarint(data[pos:])
	if n <= 0 {
		return nil, fmt.Errorf("invalid binary snapshot session count")
	}
	pos += n

	sessions := make(map[string]ClientResult, sessCount)
	for i := uint64(0); i < sessCount; i++ {
		cidLen, n := binary.Uvarint(data[pos:])
		if n <= 0 || pos+n+int(cidLen)+8 > len(data) {
			return nil, fmt.Errorf("truncated snapshot client id")
		}
		pos += n
		cid := string(data[pos : pos+int(cidLen)])
		pos += int(cidLen)

		seq := binary.LittleEndian.Uint64(data[pos : pos+8])
		pos += 8

		vLen, n := binary.Uvarint(data[pos:])
		if n <= 0 || pos+n+int(vLen)+16 > len(data) {
			return nil, fmt.Errorf("truncated snapshot session item")
		}
		pos += n
		v := string(data[pos : pos+int(vLen)])
		pos += int(vLen)

		ver := binary.LittleEndian.Uint64(data[pos : pos+8])
		pos += 8
		modRev := binary.LittleEndian.Uint64(data[pos : pos+8])
		pos += 8

		sessions[cid] = ClientResult{
			SequenceNum: seq,
			Item:        Item{Value: v, Version: ver, ModRevision: modRev},
		}
	}

	return &SnapshotState{
		Data:           kvData,
		Revision:       rev,
		ClientSessions: sessions,
	}, nil
}
