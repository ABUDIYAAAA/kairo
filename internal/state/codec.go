package state

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
)

const (
	binCmdMagic    byte = 0xCA
	binSnapMagicV2 byte = 0xCC

	cmdOpPut            byte = 1
	cmdOpGet            byte = 2
	cmdOpDelete         byte = 3
	cmdOpBatch          byte = 4
	cmdOpLeaseGrant     byte = 5
	cmdOpLeaseKeepAlive byte = 6
	cmdOpLeaseRevoke    byte = 7
	cmdOpTxn            byte = 8
	cmdOpExpireKeys         byte = 9
	cmdOpAuthSync           byte = 10
	cmdOpAuthUpsertUser     byte = 11
	cmdOpAuthDeleteUser     byte = 12
	cmdOpAuthRotatePassword byte = 13

	cmdFlagClientID        byte = 1 << 4
	cmdFlagExpectedVersion byte = 1 << 5
	cmdFlagSeqNum          byte = 1 << 6
	cmdFlagExpiryOrLease   byte = 1 << 7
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
	case OpBatch:
		opByte = cmdOpBatch
	case OpLeaseGrant:
		opByte = cmdOpLeaseGrant
	case OpLeaseKeepAlive:
		opByte = cmdOpLeaseKeepAlive
	case OpLeaseRevoke:
		opByte = cmdOpLeaseRevoke
	case OpTxn:
		opByte = cmdOpTxn
	case OpExpireKeys:
		opByte = cmdOpExpireKeys
	case OpAuthSync:
		opByte = cmdOpAuthSync
	case OpAuthUpsertUser:
		opByte = cmdOpAuthUpsertUser
	case OpAuthDeleteUser:
		opByte = cmdOpAuthDeleteUser
	case OpAuthRotatePassword:
		opByte = cmdOpAuthRotatePassword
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
	if cmd.ExpiresAt != 0 || cmd.LeaseID != 0 {
		opByte |= cmdFlagExpiryOrLease
	}

	buf = append(buf, binCmdMagic, opByte)

	if cmd.Op == OpLeaseGrant || cmd.Op == OpLeaseKeepAlive || cmd.Op == OpLeaseRevoke {
		if cmd.ClientID != "" {
			buf = binary.AppendUvarint(buf, uint64(len(cmd.ClientID)))
			buf = append(buf, cmd.ClientID...)
		}
		if cmd.SequenceNum != 0 {
			buf = binary.LittleEndian.AppendUint64(buf, cmd.SequenceNum)
		}
		buf = binary.LittleEndian.AppendUint64(buf, cmd.LeaseID)
		buf = binary.LittleEndian.AppendUint64(buf, uint64(cmd.TTLMs))
		buf = binary.LittleEndian.AppendUint64(buf, uint64(cmd.ExpiresAt))
		if cmd.Key != "" {
			buf = binary.AppendUvarint(buf, uint64(len(cmd.Key)))
			buf = append(buf, cmd.Key...)
		}
		return buf
	}

	if cmd.Op == OpAuthSync || cmd.Op == OpAuthUpsertUser || cmd.Op == OpAuthDeleteUser || cmd.Op == OpAuthRotatePassword {
		if cmd.ClientID != "" {
			buf = binary.AppendUvarint(buf, uint64(len(cmd.ClientID)))
			buf = append(buf, cmd.ClientID...)
		}
		if cmd.SequenceNum != 0 {
			buf = binary.LittleEndian.AppendUint64(buf, cmd.SequenceNum)
		}
		if cmd.Op == OpAuthDeleteUser || cmd.Op == OpAuthRotatePassword {
			buf = binary.AppendUvarint(buf, uint64(len(cmd.Key)))
			buf = append(buf, cmd.Key...)
		}
		if cmd.Op != OpAuthDeleteUser {
			buf = binary.AppendUvarint(buf, uint64(len(cmd.Value)))
			buf = append(buf, cmd.Value...)
		}
		return buf
	}

	if cmd.Op == OpExpireKeys {
		if cmd.ClientID != "" {
			buf = binary.AppendUvarint(buf, uint64(len(cmd.ClientID)))
			buf = append(buf, cmd.ClientID...)
		}
		if cmd.SequenceNum != 0 {
			buf = binary.LittleEndian.AppendUint64(buf, cmd.SequenceNum)
		}
		buf = binary.LittleEndian.AppendUint64(buf, uint64(cmd.ExpiresAt))
		buf = binary.AppendUvarint(buf, uint64(len(cmd.ExpireKeys)))
		for _, k := range cmd.ExpireKeys {
			buf = binary.AppendUvarint(buf, uint64(len(k)))
			buf = append(buf, k...)
		}
		return buf
	}

	if cmd.Op == OpTxn {
		if cmd.ClientID != "" {
			buf = binary.AppendUvarint(buf, uint64(len(cmd.ClientID)))
			buf = append(buf, cmd.ClientID...)
		}
		if cmd.SequenceNum != 0 {
			buf = binary.LittleEndian.AppendUint64(buf, cmd.SequenceNum)
		}
		buf = appendTxnCommand(buf, cmd.Txn)
		return buf
	}

	if cmd.Op == OpBatch {
		if cmd.ClientID != "" {
			buf = binary.AppendUvarint(buf, uint64(len(cmd.ClientID)))
			buf = append(buf, cmd.ClientID...)
		}
		if cmd.SequenceNum != 0 {
			buf = binary.LittleEndian.AppendUint64(buf, cmd.SequenceNum)
		}
		buf = binary.AppendUvarint(buf, uint64(len(cmd.BatchOps)))
		for i := range cmd.BatchOps {
			sub := EncodeCommand(&cmd.BatchOps[i])
			buf = binary.AppendUvarint(buf, uint64(len(sub)))
			buf = append(buf, sub...)
		}
		return buf
	}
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
	if cmd.ExpiresAt != 0 || cmd.LeaseID != 0 {
		buf = binary.LittleEndian.AppendUint64(buf, uint64(cmd.ExpiresAt))
		buf = binary.LittleEndian.AppendUint64(buf, cmd.LeaseID)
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
	case cmdOpBatch:
		out.Op = OpBatch
	case cmdOpLeaseGrant:
		out.Op = OpLeaseGrant
	case cmdOpLeaseKeepAlive:
		out.Op = OpLeaseKeepAlive
	case cmdOpLeaseRevoke:
		out.Op = OpLeaseRevoke
	case cmdOpTxn:
		out.Op = OpTxn
	case cmdOpExpireKeys:
		out.Op = OpExpireKeys
	case cmdOpAuthSync:
		out.Op = OpAuthSync
	case cmdOpAuthUpsertUser:
		out.Op = OpAuthUpsertUser
	case cmdOpAuthDeleteUser:
		out.Op = OpAuthDeleteUser
	case cmdOpAuthRotatePassword:
		out.Op = OpAuthRotatePassword
	default:
		return fmt.Errorf("%w: unknown op code %d", ErrInvalidCommand, opCode)
	}

	pos := 2

	if opCode == cmdOpLeaseGrant || opCode == cmdOpLeaseKeepAlive || opCode == cmdOpLeaseRevoke {
		if opAndFlags&cmdFlagClientID != 0 {
			cidLen, n := binary.Uvarint(data[pos:])
			if n <= 0 || pos+n+int(cidLen) > len(data) {
				return fmt.Errorf("%w: invalid lease client id", ErrInvalidCommand)
			}
			pos += n
			out.ClientID = string(data[pos : pos+int(cidLen)])
			pos += int(cidLen)
		} else {
			out.ClientID = ""
		}
		if opAndFlags&cmdFlagSeqNum != 0 {
			if pos+8 > len(data) {
				return fmt.Errorf("%w: truncated lease sequence num", ErrInvalidCommand)
			}
			out.SequenceNum = binary.LittleEndian.Uint64(data[pos : pos+8])
			pos += 8
		} else {
			out.SequenceNum = 0
		}
		if pos+24 > len(data) {
			return fmt.Errorf("%w: truncated lease command payload", ErrInvalidCommand)
		}
		out.LeaseID = binary.LittleEndian.Uint64(data[pos : pos+8])
		out.TTLMs = int64(binary.LittleEndian.Uint64(data[pos+8 : pos+16]))
		out.ExpiresAt = int64(binary.LittleEndian.Uint64(data[pos+16 : pos+24]))
		pos += 24
		if pos < len(data) {
			ownerLen, n := binary.Uvarint(data[pos:])
			if n <= 0 || pos+n+int(ownerLen) > len(data) {
				return fmt.Errorf("%w: invalid lease owner length", ErrInvalidCommand)
			}
			pos += n
			out.Key = string(data[pos : pos+int(ownerLen)])
		} else {
			out.Key = ""
		}
		return nil
	}

	if opCode == cmdOpAuthSync || opCode == cmdOpAuthUpsertUser || opCode == cmdOpAuthDeleteUser || opCode == cmdOpAuthRotatePassword {
		out.Key = ""
		out.Value = ""
		out.ExpectedVersion = nil
		if opAndFlags&cmdFlagClientID != 0 {
			cidLen, n := binary.Uvarint(data[pos:])
			if n <= 0 || pos+n+int(cidLen) > len(data) {
				return fmt.Errorf("%w: invalid auth delta client id", ErrInvalidCommand)
			}
			pos += n
			out.ClientID = string(data[pos : pos+int(cidLen)])
			pos += int(cidLen)
		} else {
			out.ClientID = ""
		}
		if opAndFlags&cmdFlagSeqNum != 0 {
			if pos+8 > len(data) {
				return fmt.Errorf("%w: truncated auth delta sequence num", ErrInvalidCommand)
			}
			out.SequenceNum = binary.LittleEndian.Uint64(data[pos : pos+8])
			pos += 8
		} else {
			out.SequenceNum = 0
		}
		if opCode == cmdOpAuthDeleteUser || opCode == cmdOpAuthRotatePassword {
			kLen, n := binary.Uvarint(data[pos:])
			if n <= 0 || pos+n+int(kLen) > len(data) {
				return fmt.Errorf("%w: invalid auth delta key length", ErrInvalidCommand)
			}
			pos += n
			out.Key = string(data[pos : pos+int(kLen)])
			pos += int(kLen)
		}
		if opCode != cmdOpAuthDeleteUser {
			vLen, n := binary.Uvarint(data[pos:])
			if n <= 0 || pos+n+int(vLen) > len(data) {
				return fmt.Errorf("%w: invalid auth delta payload length", ErrInvalidCommand)
			}
			pos += n
			out.Value = string(data[pos : pos+int(vLen)])
		}
		return nil
	}

	if opCode == cmdOpExpireKeys {
		out.Key = ""
		out.Value = ""
		out.ExpectedVersion = nil
		if opAndFlags&cmdFlagClientID != 0 {
			cidLen, n := binary.Uvarint(data[pos:])
			if n <= 0 || pos+n+int(cidLen) > len(data) {
				return fmt.Errorf("%w: invalid expire_keys client id", ErrInvalidCommand)
			}
			pos += n
			out.ClientID = string(data[pos : pos+int(cidLen)])
			pos += int(cidLen)
		} else {
			out.ClientID = ""
		}
		if opAndFlags&cmdFlagSeqNum != 0 {
			if pos+8 > len(data) {
				return fmt.Errorf("%w: truncated expire_keys sequence num", ErrInvalidCommand)
			}
			out.SequenceNum = binary.LittleEndian.Uint64(data[pos : pos+8])
			pos += 8
		} else {
			out.SequenceNum = 0
		}
		if pos+8 > len(data) {
			return fmt.Errorf("%w: truncated expire_keys cutoff", ErrInvalidCommand)
		}
		out.ExpiresAt = int64(binary.LittleEndian.Uint64(data[pos : pos+8]))
		pos += 8
		count, n := binary.Uvarint(data[pos:])
		if n <= 0 || count > 100000 {
			return fmt.Errorf("%w: invalid expire_keys count", ErrInvalidCommand)
		}
		pos += n
		keys := make([]string, count)
		for i := uint64(0); i < count; i++ {
			kLen, n := binary.Uvarint(data[pos:])
			if n <= 0 || pos+n+int(kLen) > len(data) {
				return fmt.Errorf("%w: truncated expire_keys entry", ErrInvalidCommand)
			}
			pos += n
			keys[i] = string(data[pos : pos+int(kLen)])
			pos += int(kLen)
		}
		out.ExpireKeys = keys
		return nil
	}

	if opCode == cmdOpTxn {
		out.Key = ""
		out.Value = ""
		out.ExpectedVersion = nil
		if opAndFlags&cmdFlagClientID != 0 {
			cidLen, n := binary.Uvarint(data[pos:])
			if n <= 0 || pos+n+int(cidLen) > len(data) {
				return fmt.Errorf("%w: invalid txn client id", ErrInvalidCommand)
			}
			pos += n
			out.ClientID = string(data[pos : pos+int(cidLen)])
			pos += int(cidLen)
		} else {
			out.ClientID = ""
		}
		if opAndFlags&cmdFlagSeqNum != 0 {
			if pos+8 > len(data) {
				return fmt.Errorf("%w: truncated txn sequence num", ErrInvalidCommand)
			}
			out.SequenceNum = binary.LittleEndian.Uint64(data[pos : pos+8])
			pos += 8
		} else {
			out.SequenceNum = 0
		}
		txn, err := decodeTxnCommand(data[pos:])
		if err != nil {
			return err
		}
		out.Txn = txn
		return nil
	}

	if opCode == cmdOpBatch {
		out.Key = ""
		out.Value = ""
		out.ExpectedVersion = nil
		if opAndFlags&cmdFlagClientID != 0 {
			cidLen, n := binary.Uvarint(data[pos:])
			if n <= 0 || pos+n+int(cidLen) > len(data) {
				return fmt.Errorf("%w: invalid batch client id", ErrInvalidCommand)
			}
			pos += n
			out.ClientID = string(data[pos : pos+int(cidLen)])
			pos += int(cidLen)
		} else {
			out.ClientID = ""
		}
		if opAndFlags&cmdFlagSeqNum != 0 {
			if pos+8 > len(data) {
				return fmt.Errorf("%w: truncated batch sequence num", ErrInvalidCommand)
			}
			out.SequenceNum = binary.LittleEndian.Uint64(data[pos : pos+8])
			pos += 8
		} else {
			out.SequenceNum = 0
		}
		count, n := binary.Uvarint(data[pos:])
		if n <= 0 || count > 10000 {
			return fmt.Errorf("%w: invalid batch op count", ErrInvalidCommand)
		}
		pos += n
		ops := make([]Command, count)
		for i := uint64(0); i < count; i++ {
			subLen, n := binary.Uvarint(data[pos:])
			if n <= 0 || pos+n+int(subLen) > len(data) {
				return fmt.Errorf("%w: truncated batch sub-command", ErrInvalidCommand)
			}
			pos += n
			if err := DecodeCommand(data[pos:pos+int(subLen)], &ops[i]); err != nil {
				return err
			}
			pos += int(subLen)
		}
		out.BatchOps = ops
		return nil
	}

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
		pos += 8
	} else {
		out.ExpectedVersion = nil
	}

	if opAndFlags&cmdFlagExpiryOrLease != 0 {
		if pos+16 > len(data) {
			return fmt.Errorf("%w: truncated expiry/lease metadata", ErrInvalidCommand)
		}
		out.ExpiresAt = int64(binary.LittleEndian.Uint64(data[pos : pos+8]))
		out.LeaseID = binary.LittleEndian.Uint64(data[pos+8 : pos+16])
	} else {
		out.ExpiresAt = 0
		out.LeaseID = 0
	}

	return nil
}

// EncodeSnapshot encodes SnapshotState in deterministic v2 binary format (0xCC),
// preserving LRU entry order and client session order.
func EncodeSnapshot(snap *SnapshotState) []byte {
	est := 32 + len(snap.Entries)*48 + len(snap.SessionOrder)*48
	buf := make([]byte, 0, est)
	buf = append(buf, binSnapMagicV2)
	buf = binary.LittleEndian.AppendUint64(buf, snap.Revision)

	buf = binary.AppendUvarint(buf, uint64(len(snap.Entries)))
	for _, entry := range snap.Entries {
		buf = binary.AppendUvarint(buf, uint64(len(entry.Key)))
		buf = append(buf, entry.Key...)
		buf = binary.AppendUvarint(buf, uint64(len(entry.Item.Value)))
		buf = append(buf, entry.Item.Value...)
		buf = binary.LittleEndian.AppendUint64(buf, entry.Item.Version)
		buf = binary.LittleEndian.AppendUint64(buf, entry.Item.ModRevision)
	}

	buf = binary.AppendUvarint(buf, uint64(len(snap.SessionOrder)))
	for _, sess := range snap.SessionOrder {
		buf = binary.AppendUvarint(buf, uint64(len(sess.ClientID)))
		buf = append(buf, sess.ClientID...)
		buf = binary.LittleEndian.AppendUint64(buf, sess.Result.SequenceNum)
		buf = binary.AppendUvarint(buf, uint64(len(sess.Result.Item.Value)))
		buf = append(buf, sess.Result.Item.Value...)
		buf = binary.LittleEndian.AppendUint64(buf, sess.Result.Item.Version)
		buf = binary.LittleEndian.AppendUint64(buf, sess.Result.Item.ModRevision)
	}

	// Optional trailing TTL/Lease section (omitted when zero leases & zero expiring keys for compactness)
	var expEntries []int
	for i, e := range snap.Entries {
		if e.Item.ExpiresAt != 0 || e.Item.LeaseID != 0 {
			expEntries = append(expEntries, i)
		}
	}
	if len(snap.Leases) > 0 || len(expEntries) > 0 || snap.NextLeaseID > 0 || len(snap.AuthData) > 0 {
		buf = binary.AppendUvarint(buf, uint64(len(snap.Leases)))
		for _, li := range snap.Leases {
			buf = binary.LittleEndian.AppendUint64(buf, li.ID)
			buf = binary.LittleEndian.AppendUint64(buf, uint64(li.TTLMs))
			buf = binary.LittleEndian.AppendUint64(buf, uint64(li.ExpiresAt))
			buf = binary.AppendUvarint(buf, uint64(len(li.Owner)))
			buf = append(buf, li.Owner...)
		}
		buf = binary.AppendUvarint(buf, uint64(len(expEntries)))
		for _, idx := range expEntries {
			buf = binary.AppendUvarint(buf, uint64(idx))
			buf = binary.LittleEndian.AppendUint64(buf, uint64(snap.Entries[idx].Item.ExpiresAt))
			buf = binary.LittleEndian.AppendUint64(buf, snap.Entries[idx].Item.LeaseID)
		}
		buf = binary.LittleEndian.AppendUint64(buf, snap.NextLeaseID)
		if len(snap.AuthData) > 0 {
			buf = binary.AppendUvarint(buf, uint64(len(snap.AuthData)))
			buf = append(buf, snap.AuthData...)
		}
	}
	return buf
}

// DecodeSnapshot decodes a v2 binary SnapshotState (0xCC).
// Legacy v1 (0xCB) and JSON snapshots are rejected explicitly.
func DecodeSnapshot(data []byte) (*SnapshotState, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("%w: empty snapshot data", ErrUnsupportedSnapshotFormat)
	}
	if data[0] != binSnapMagicV2 {
		return nil, fmt.Errorf("%w: expected v2 magic 0x%02x, got 0x%02x", ErrUnsupportedSnapshotFormat, binSnapMagicV2, data[0])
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

	entries := make([]SnapshotKVEntry, 0, count)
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

		entries = append(entries, SnapshotKVEntry{
			Key:  k,
			Item: Item{Value: v, Version: ver, ModRevision: modRev},
		})
	}

	sessCount, n := binary.Uvarint(data[pos:])
	if n <= 0 {
		return nil, fmt.Errorf("invalid binary snapshot session count")
	}
	pos += n

	sessions := make([]SnapshotSessionEntry, 0, sessCount)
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

		sessions = append(sessions, SnapshotSessionEntry{
			ClientID: cid,
			Result: ClientResult{
				SequenceNum: seq,
				Item:        Item{Value: v, Version: ver, ModRevision: modRev},
			},
		})
	}

	var leases []LeaseInfo
	var nextLeaseID uint64
	var authData []byte
	if pos < len(data) {
		leaseCount, n := binary.Uvarint(data[pos:])
		if n <= 0 {
			return nil, fmt.Errorf("invalid binary snapshot lease count")
		}
		pos += n
		leases = make([]LeaseInfo, 0, leaseCount)
		for i := uint64(0); i < leaseCount; i++ {
			if pos+24 > len(data) {
				return nil, fmt.Errorf("truncated binary snapshot lease entry")
			}
			id := binary.LittleEndian.Uint64(data[pos : pos+8])
			ttlMs := int64(binary.LittleEndian.Uint64(data[pos+8 : pos+16]))
			expAt := int64(binary.LittleEndian.Uint64(data[pos+16 : pos+24]))
			pos += 24
			ownerLen, n := binary.Uvarint(data[pos:])
			if n <= 0 || pos+n+int(ownerLen) > len(data) {
				return nil, fmt.Errorf("truncated binary snapshot lease owner")
			}
			pos += n
			owner := string(data[pos : pos+int(ownerLen)])
			pos += int(ownerLen)
			leases = append(leases, LeaseInfo{ID: id, TTLMs: ttlMs, ExpiresAt: expAt, Owner: owner})
		}

		expCount, n := binary.Uvarint(data[pos:])
		if n <= 0 {
			return nil, fmt.Errorf("invalid binary snapshot expiry metadata count")
		}
		pos += n
		for i := uint64(0); i < expCount; i++ {
			idx, n := binary.Uvarint(data[pos:])
			if n <= 0 || int(idx) >= len(entries) || pos+n+16 > len(data) {
				return nil, fmt.Errorf("truncated binary snapshot expiry entry")
			}
			pos += n
			entries[idx].Item.ExpiresAt = int64(binary.LittleEndian.Uint64(data[pos : pos+8]))
			entries[idx].Item.LeaseID = binary.LittleEndian.Uint64(data[pos+8 : pos+16])
			pos += 16
		}

		if pos+8 <= len(data) {
			nextLeaseID = binary.LittleEndian.Uint64(data[pos : pos+8])
			pos += 8
		}
		if pos < len(data) {
			authLen, n := binary.Uvarint(data[pos:])
			if n <= 0 || pos+n+int(authLen) > len(data) {
				return nil, fmt.Errorf("truncated binary snapshot auth payload")
			}
			pos += n
			authData = append([]byte(nil), data[pos:pos+int(authLen)]...)
			pos += int(authLen)
		}
	}

	if pos != len(data) {
		return nil, fmt.Errorf("trailing bytes in binary snapshot (%d remaining)", len(data)-pos)
	}

	return &SnapshotState{
		Entries:      entries,
		Revision:     rev,
		SessionOrder: sessions,
		Leases:       leases,
		NextLeaseID:  nextLeaseID,
		AuthData:     authData,
	}, nil
}
