package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Wire codes for OpTxn compare targets and operators.
const (
	TxnTargetVersion     byte = 1
	TxnTargetModRevision byte = 2
	TxnTargetValue       byte = 3
	TxnTargetExists      byte = 4
	TxnTargetLease       byte = 5

	TxnCmpEq byte = 1
	TxnCmpNe byte = 2
	TxnCmpLt byte = 3
	TxnCmpLe byte = 4
	TxnCmpGt byte = 5
	TxnCmpGe byte = 6

	TxnOpGet    byte = 1
	TxnOpPut    byte = 2
	TxnOpDelete byte = 3

	txnOpFlagExpectedVersion byte = 1 << 0
	txnOpFlagTTL             byte = 1 << 1
	txnOpFlagLease           byte = 1 << 2
)

// WireTxnCompare is a single If-predicate in a KRP1 OpTxn frame.
type WireTxnCompare struct {
	Key         string
	Target      byte // TxnTarget*
	Op          byte // TxnCmp*
	Version     uint64
	ModRevision uint64
	Value       string
	Exists      bool
	LeaseID     uint64
}

// WireTxnOp is a single GET, PUT, or DELETE operation in a KRP1 OpTxn Then/Else branch.
type WireTxnOp struct {
	Op              byte // TxnOpGet / TxnOpPut / TxnOpDelete
	Key             string
	Value           string
	ExpectedVersion *uint64
	TTLMs           int64
	LeaseID         uint64
}

// TxnReq is the decoded KRP1 OpTxn request.
type TxnReq struct {
	ClientID string
	SeqNum   uint64
	If       []WireTxnCompare
	Then     []WireTxnOp
	Else     []WireTxnOp
}

// WireTxnOpResp is a single operation outcome in a KRP1 OpTxn response.
type WireTxnOpResp struct {
	Op          byte
	Key         string
	Found       bool
	Value       string
	Version     uint64
	ModRevision uint64
}

// TxnResp is the decoded KRP1 OpTxn response.
type TxnResp struct {
	Succeeded bool
	Revision  uint64
	Results   []WireTxnOpResp
}

func appendU16Str(buf []byte, s string) []byte {
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(s)))
	return append(buf, s...)
}

func appendU32Str(buf []byte, s string) []byte {
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(s)))
	return append(buf, s...)
}

func readU16Str(p []byte, pos *int) (string, error) {
	if *pos+2 > len(p) {
		return "", errors.New("wire: truncated txn u16 string length")
	}
	n := int(binary.BigEndian.Uint16(p[*pos : *pos+2]))
	*pos += 2
	if *pos+n > len(p) {
		return "", errors.New("wire: truncated txn u16 string body")
	}
	s := string(p[*pos : *pos+n])
	*pos += n
	return s, nil
}

func readU32Str(p []byte, pos *int) (string, error) {
	if *pos+4 > len(p) {
		return "", errors.New("wire: truncated txn u32 string length")
	}
	n := int(binary.BigEndian.Uint32(p[*pos : *pos+4]))
	*pos += 4
	if *pos+n > len(p) {
		return "", errors.New("wire: truncated txn u32 string body")
	}
	s := string(p[*pos : *pos+n])
	*pos += n
	return s, nil
}

func appendWireTxnOps(buf []byte, ops []WireTxnOp) []byte {
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(ops)))
	for _, op := range ops {
		var flags byte
		if op.ExpectedVersion != nil {
			flags |= txnOpFlagExpectedVersion
		}
		if op.TTLMs > 0 {
			flags |= txnOpFlagTTL
		}
		if op.LeaseID != 0 {
			flags |= txnOpFlagLease
		}
		buf = append(buf, op.Op, flags)
		buf = appendU16Str(buf, op.Key)
		if op.Op == TxnOpPut {
			buf = appendU32Str(buf, op.Value)
		}
		if op.ExpectedVersion != nil {
			buf = binary.BigEndian.AppendUint64(buf, *op.ExpectedVersion)
		}
		if op.TTLMs > 0 {
			buf = binary.BigEndian.AppendUint64(buf, uint64(op.TTLMs))
		}
		if op.LeaseID != 0 {
			buf = binary.BigEndian.AppendUint64(buf, op.LeaseID)
		}
	}
	return buf
}

func readWireTxnOps(p []byte, pos *int) ([]WireTxnOp, error) {
	if *pos+2 > len(p) {
		return nil, errors.New("wire: truncated txn op count")
	}
	count := int(binary.BigEndian.Uint16(p[*pos : *pos+2]))
	*pos += 2
	if count > MaxBatchSize {
		return nil, ErrBatchTooLarge
	}
	ops := make([]WireTxnOp, count)
	for i := 0; i < count; i++ {
		if *pos+2 > len(p) {
			return nil, errors.New("wire: truncated txn op header")
		}
		opCode := p[*pos]
		flags := p[*pos+1]
		*pos += 2
		key, err := readU16Str(p, pos)
		if err != nil {
			return nil, err
		}
		ops[i] = WireTxnOp{Op: opCode, Key: key}
		if opCode == TxnOpPut {
			val, err := readU32Str(p, pos)
			if err != nil {
				return nil, err
			}
			ops[i].Value = val
		}
		if flags&txnOpFlagExpectedVersion != 0 {
			if *pos+8 > len(p) {
				return nil, errors.New("wire: truncated txn expected_version")
			}
			ev := binary.BigEndian.Uint64(p[*pos : *pos+8])
			*pos += 8
			ops[i].ExpectedVersion = &ev
		}
		if flags&txnOpFlagTTL != 0 {
			if *pos+8 > len(p) {
				return nil, errors.New("wire: truncated txn ttl_ms")
			}
			ops[i].TTLMs = int64(binary.BigEndian.Uint64(p[*pos : *pos+8]))
			*pos += 8
		}
		if flags&txnOpFlagLease != 0 {
			if *pos+8 > len(p) {
				return nil, errors.New("wire: truncated txn lease_id")
			}
			ops[i].LeaseID = binary.BigEndian.Uint64(p[*pos : *pos+8])
			*pos += 8
		}
	}
	return ops, nil
}

// EncodeTxnReq encodes a KRP1 OpTxn request frame payload.
func EncodeTxnReq(req TxnReq) []byte {
	var flags byte
	if req.ClientID != "" && req.SeqNum > 0 {
		flags |= TxnFlagClientID
	}
	buf := make([]byte, 0, 128)
	buf = append(buf, flags)
	if flags&TxnFlagClientID != 0 {
		buf = appendU16Str(buf, req.ClientID)
		buf = binary.BigEndian.AppendUint64(buf, req.SeqNum)
	}
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(req.If)))
	for _, c := range req.If {
		buf = append(buf, c.Target, c.Op)
		buf = appendU16Str(buf, c.Key)
		switch c.Target {
		case TxnTargetVersion:
			buf = binary.BigEndian.AppendUint64(buf, c.Version)
		case TxnTargetModRevision:
			buf = binary.BigEndian.AppendUint64(buf, c.ModRevision)
		case TxnTargetLease:
			buf = binary.BigEndian.AppendUint64(buf, c.LeaseID)
		case TxnTargetExists:
			if c.Exists {
				buf = append(buf, 1)
			} else {
				buf = append(buf, 0)
			}
		case TxnTargetValue:
			buf = appendU32Str(buf, c.Value)
		}
	}
	buf = appendWireTxnOps(buf, req.Then)
	buf = appendWireTxnOps(buf, req.Else)
	return buf
}

// DecodeTxnReq decodes a KRP1 OpTxn request frame payload.
func DecodeTxnReq(p []byte) (TxnReq, error) {
	if len(p) < 1 {
		return TxnReq{}, errors.New("wire: truncated txn req")
	}
	var req TxnReq
	flags := p[0]
	pos := 1
	if flags&TxnFlagClientID != 0 {
		cid, err := readU16Str(p, &pos)
		if err != nil {
			return TxnReq{}, err
		}
		if pos+8 > len(p) {
			return TxnReq{}, errors.New("wire: truncated txn seqNum")
		}
		req.ClientID = cid
		req.SeqNum = binary.BigEndian.Uint64(p[pos : pos+8])
		pos += 8
	}
	if pos+2 > len(p) {
		return TxnReq{}, errors.New("wire: truncated txn if count")
	}
	ifCount := int(binary.BigEndian.Uint16(p[pos : pos+2]))
	pos += 2
	if ifCount > MaxBatchSize {
		return TxnReq{}, ErrBatchTooLarge
	}
	req.If = make([]WireTxnCompare, ifCount)
	for i := 0; i < ifCount; i++ {
		if pos+2 > len(p) {
			return TxnReq{}, errors.New("wire: truncated txn compare header")
		}
		target := p[pos]
		op := p[pos+1]
		pos += 2
		key, err := readU16Str(p, &pos)
		if err != nil {
			return TxnReq{}, err
		}
		c := WireTxnCompare{Key: key, Target: target, Op: op}
		switch target {
		case TxnTargetVersion:
			if pos+8 > len(p) {
				return TxnReq{}, errors.New("wire: truncated txn compare version")
			}
			c.Version = binary.BigEndian.Uint64(p[pos : pos+8])
			pos += 8
		case TxnTargetModRevision:
			if pos+8 > len(p) {
				return TxnReq{}, errors.New("wire: truncated txn compare mod_revision")
			}
			c.ModRevision = binary.BigEndian.Uint64(p[pos : pos+8])
			pos += 8
		case TxnTargetLease:
			if pos+8 > len(p) {
				return TxnReq{}, errors.New("wire: truncated txn compare lease")
			}
			c.LeaseID = binary.BigEndian.Uint64(p[pos : pos+8])
			pos += 8
		case TxnTargetExists:
			if pos+1 > len(p) {
				return TxnReq{}, errors.New("wire: truncated txn compare exists")
			}
			c.Exists = p[pos] != 0
			pos++
		case TxnTargetValue:
			v, err := readU32Str(p, &pos)
			if err != nil {
				return TxnReq{}, err
			}
			c.Value = v
		default:
			return TxnReq{}, fmt.Errorf("wire: unknown txn compare target %d", target)
		}
		req.If[i] = c
	}
	thenOps, err := readWireTxnOps(p, &pos)
	if err != nil {
		return TxnReq{}, err
	}
	elseOps, err := readWireTxnOps(p, &pos)
	if err != nil {
		return TxnReq{}, err
	}
	req.Then = thenOps
	req.Else = elseOps
	return req, nil
}

// EncodeTxnResp encodes a KRP1 OpTxn response frame payload.
func EncodeTxnResp(resp TxnResp) []byte {
	buf := make([]byte, 0, 64+len(resp.Results)*32)
	if resp.Succeeded {
		buf = append(buf, 1)
	} else {
		buf = append(buf, 0)
	}
	buf = binary.BigEndian.AppendUint64(buf, resp.Revision)
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(resp.Results)))
	for _, r := range resp.Results {
		var found byte
		if r.Found {
			found = 1
		}
		buf = append(buf, r.Op, found)
		buf = appendU16Str(buf, r.Key)
		buf = appendU32Str(buf, r.Value)
		buf = binary.BigEndian.AppendUint64(buf, r.Version)
		buf = binary.BigEndian.AppendUint64(buf, r.ModRevision)
	}
	return buf
}

// DecodeTxnResp decodes a KRP1 OpTxn response frame payload.
func DecodeTxnResp(p []byte) (TxnResp, error) {
	if len(p) < 11 {
		return TxnResp{}, errors.New("wire: truncated txn resp")
	}
	resp := TxnResp{
		Succeeded: p[0] != 0,
		Revision:  binary.BigEndian.Uint64(p[1:9]),
	}
	count := int(binary.BigEndian.Uint16(p[9:11]))
	pos := 11
	resp.Results = make([]WireTxnOpResp, count)
	for i := 0; i < count; i++ {
		if pos+2 > len(p) {
			return TxnResp{}, errors.New("wire: truncated txn op resp header")
		}
		op := p[pos]
		found := p[pos+1] != 0
		pos += 2
		key, err := readU16Str(p, &pos)
		if err != nil {
			return TxnResp{}, err
		}
		val, err := readU32Str(p, &pos)
		if err != nil {
			return TxnResp{}, err
		}
		if pos+16 > len(p) {
			return TxnResp{}, errors.New("wire: truncated txn op resp metadata")
		}
		ver := binary.BigEndian.Uint64(p[pos : pos+8])
		rev := binary.BigEndian.Uint64(p[pos+8 : pos+16])
		pos += 16
		resp.Results[i] = WireTxnOpResp{
			Op:          op,
			Key:         key,
			Found:       found,
			Value:       val,
			Version:     ver,
			ModRevision: rev,
		}
	}
	return resp, nil
}
