package state

import (
	"encoding/binary"
	"fmt"
)

// TxnCompareTarget identifies which field of a key's metadata/value a TxnCompare inspects.
type TxnCompareTarget string

const (
	CompareVersion     TxnCompareTarget = "version"
	CompareModRevision TxnCompareTarget = "mod_revision"
	CompareValue       TxnCompareTarget = "value"
	CompareExists      TxnCompareTarget = "exists"
	CompareLease       TxnCompareTarget = "lease"
)

// TxnCompareOp defines the comparison operator for a TxnCompare predicate.
type TxnCompareOp string

const (
	CompareEq TxnCompareOp = "=="
	CompareNe TxnCompareOp = "!="
	CompareLt TxnCompareOp = "<"
	CompareLe TxnCompareOp = "<="
	CompareGt TxnCompareOp = ">"
	CompareGe TxnCompareOp = ">="
)

// TxnCompare represents a single predicate in a multi-key Transaction's If clause.
type TxnCompare struct {
	Key         string           `json:"key"`
	Target      TxnCompareTarget `json:"target"`
	Op          TxnCompareOp     `json:"op"`
	Version     uint64           `json:"version,omitempty"`
	ModRevision uint64           `json:"mod_revision,omitempty"`
	Value       string           `json:"value,omitempty"`
	Exists      bool             `json:"exists,omitempty"`
	LeaseID     uint64           `json:"lease_id,omitempty"`
}

// TxnOp represents a single GET, PUT, or DELETE operation inside a Transaction's Then or Else branch.
type TxnOp struct {
	Op              OpType  `json:"op"`
	Key             string  `json:"key"`
	Value           string  `json:"value,omitempty"`
	ExpectedVersion *uint64 `json:"expected_version,omitempty"`
	TTLMs           int64   `json:"ttl_ms,omitempty"`
	ExpiresAt       int64   `json:"expires_at,omitempty"`
	LeaseID         uint64  `json:"lease_id,omitempty"`
}

// TxnCommand encapsulates an atomic multi-key If / Then / Else transaction.
type TxnCommand struct {
	If    []TxnCompare `json:"if,omitempty"`
	Then  []TxnOp      `json:"then,omitempty"`
	Else  []TxnOp      `json:"else,omitempty"`
	NowMs int64        `json:"now_ms,omitempty"` // Leader-stamped monotonic cutoff for deterministic TTL filtering
}

// TxnOpResult holds the outcome of a single operation executed within a Transaction branch.
type TxnOpResult struct {
	Op    OpType `json:"op"`
	Key   string `json:"key"`
	Found bool   `json:"found"`
	Item  Item   `json:"item,omitempty"`
}

// TxnResult holds the outcome of an atomic multi-key Transaction.
type TxnResult struct {
	Succeeded bool          `json:"succeeded"`
	Revision  uint64        `json:"revision"`
	Results   []TxnOpResult `json:"results"`
}

// ValidateTxn checks structural validity of a TxnCommand before Raft proposal.
func ValidateTxn(txn *TxnCommand) error {
	if txn == nil {
		return fmt.Errorf("%w: nil txn command", ErrInvalidCommand)
	}
	for i, c := range txn.If {
		if c.Key == "" {
			return fmt.Errorf("%w: txn.if[%d] missing key", ErrInvalidCommand, i)
		}
		switch c.Target {
		case CompareVersion, CompareModRevision, CompareValue, CompareExists, CompareLease:
		default:
			return fmt.Errorf("%w: txn.if[%d] invalid target %q", ErrInvalidCommand, i, c.Target)
		}
		switch c.Op {
		case CompareEq, CompareNe, CompareLt, CompareLe, CompareGt, CompareGe:
		default:
			return fmt.Errorf("%w: txn.if[%d] invalid op %q", ErrInvalidCommand, i, c.Op)
		}
		if c.Target == CompareExists && c.Op != CompareEq && c.Op != CompareNe {
			return fmt.Errorf("%w: txn.if[%d] exists target only supports == and !=", ErrInvalidCommand, i)
		}
	}
	validateBranch := func(name string, ops []TxnOp) error {
		for i, op := range ops {
			if op.Key == "" {
				return fmt.Errorf("%w: txn.%s[%d] missing key", ErrInvalidCommand, name, i)
			}
			switch op.Op {
			case OpGet, OpPut, OpDelete:
			default:
				return fmt.Errorf("%w: txn.%s[%d] unsupported op %q", ErrInvalidCommand, name, i, op.Op)
			}
		}
		return nil
	}
	if err := validateBranch("then", txn.Then); err != nil {
		return err
	}
	if err := validateBranch("else", txn.Else); err != nil {
		return err
	}
	return nil
}

func evalUint64(actual uint64, op TxnCompareOp, want uint64) bool {
	switch op {
	case CompareEq:
		return actual == want
	case CompareNe:
		return actual != want
	case CompareLt:
		return actual < want
	case CompareLe:
		return actual <= want
	case CompareGt:
		return actual > want
	case CompareGe:
		return actual >= want
	default:
		return false
	}
}

func evalString(actual string, op TxnCompareOp, want string) bool {
	switch op {
	case CompareEq:
		return actual == want
	case CompareNe:
		return actual != want
	case CompareLt:
		return actual < want
	case CompareLe:
		return actual <= want
	case CompareGt:
		return actual > want
	case CompareGe:
		return actual >= want
	default:
		return false
	}
}

func (s *KVStore) evalCompareLocked(c TxnCompare, nowMs int64) bool {
	sh := &s.shards[shardIndex(c.Key)]
	sh.mu.RLock()
	item, exists := sh.data[c.Key]
	sh.mu.RUnlock()
	if exists && item.ExpiresAt > 0 && item.ExpiresAt <= nowMs {
		exists = false
		item = Item{}
	}

	switch c.Target {
	case CompareExists:
		if c.Op == CompareEq {
			return exists == c.Exists
		}
		return exists != c.Exists
	case CompareVersion:
		var ver uint64
		if exists {
			ver = item.Version
		}
		return evalUint64(ver, c.Op, c.Version)
	case CompareModRevision:
		var rev uint64
		if exists {
			rev = item.ModRevision
		}
		return evalUint64(rev, c.Op, c.ModRevision)
	case CompareLease:
		var lid uint64
		if exists {
			lid = item.LeaseID
		}
		return evalUint64(lid, c.Op, c.LeaseID)
	case CompareValue:
		if !exists {
			// A missing key never matches a Value predicate unless checking inequality.
			return c.Op == CompareNe
		}
		return evalString(item.Value, c.Op, c.Value)
	default:
		return false
	}
}

// ApplyTxn executes an atomic multi-key If / Then / Else transaction under a single writeMu.Lock().
// All predicates evaluate against the exact same committed state machine revision, and the chosen
// branch is dry-run validated (CAS ExpectedVersion, LeaseID existence, EvictionPolicyReject memory
// bounds) before any key is mutated.
func (s *KVStore) ApplyTxn(clientID string, seqNum uint64, txn *TxnCommand) (TxnResult, error) {
	if err := ValidateTxn(txn); err != nil {
		return TxnResult{}, err
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if clientID != "" && seqNum > 0 {
		if session, ok := s.clientSessions[clientID]; ok && session.result.SequenceNum >= seqNum {
			if session.result.TxnResult != nil {
				return *session.result.TxnResult, nil
			}
			// A newer request from this client has already been applied; never re-execute a stale Txn retry.
			return TxnResult{Revision: s.revision.Load()}, nil
		}
	}

	nowMs := txn.NowMs
	if nowMs == 0 {
		nowMs = MonotonicNowMs()
	}

	succeeded := true
	for _, cmp := range txn.If {
		if !s.evalCompareLocked(cmp, nowMs) {
			succeeded = false
			break
		}
	}

	branch := txn.Then
	if !succeeded {
		branch = txn.Else
	}

	// Phase 1: Dry-run validation pass over the chosen branch (mutates zero state).
	type simKeyState struct {
		exists  bool
		version uint64
		size    int64
	}
	sim := make(map[string]simKeyState, len(branch))
	getSim := func(k string) simKeyState {
		if st, ok := sim[k]; ok {
			return st
		}
		sh := &s.shards[shardIndex(k)]
		sh.mu.RLock()
		it, exists := sh.data[k]
		sh.mu.RUnlock()
		if exists && it.ExpiresAt > 0 && it.ExpiresAt <= nowMs {
			exists = false
			it = Item{}
		}
		var sz int64
		if exists {
			sz = itemSize(k, it.Value)
		}
		st := simKeyState{exists: exists, version: it.Version, size: sz}
		sim[k] = st
		return st
	}

	var netDelta int64
	maxMem := s.maxMemoryBytes.Load()
	rejectOnMem := maxMem > 0 && s.getEvictionPolicy() == EvictionPolicyReject

	for _, op := range branch {
		switch op.Op {
		case OpGet:
			// Read-only, always valid.
		case OpPut:
			st := getSim(op.Key)
			if op.ExpectedVersion != nil {
				if *op.ExpectedVersion == 0 {
					if st.exists {
						return TxnResult{}, ErrVersionMismatch
					}
				} else {
					if !st.exists || st.version != *op.ExpectedVersion {
						return TxnResult{}, ErrVersionMismatch
					}
				}
			}
			if op.LeaseID != 0 {
				if _, ok := s.leases[op.LeaseID]; !ok {
					return TxnResult{}, ErrLeaseNotFound
				}
			}
			newSz := itemSize(op.Key, op.Value)
			if maxMem > 0 && newSz > maxMem {
				return TxnResult{}, ErrMemoryLimitExceeded
			}
			netDelta += newSz - st.size
			nextVer := uint64(1)
			if st.exists {
				nextVer = st.version + 1
			}
			sim[op.Key] = simKeyState{exists: true, version: nextVer, size: newSz}
		case OpDelete:
			st := getSim(op.Key)
			if st.exists {
				netDelta -= st.size
				sim[op.Key] = simKeyState{exists: false, version: st.version + 1, size: 0}
			}
		}
	}

	if rejectOnMem && s.usedMemoryBytes.Load()+netDelta > maxMem {
		return TxnResult{}, ErrMemoryLimitExceeded
	}

	// Phase 2: Execute every op in the chosen branch atomically under writeMu.
	results := make([]TxnOpResult, len(branch))
	for i, op := range branch {
		switch op.Op {
		case OpGet:
			sh := &s.shards[shardIndex(op.Key)]
			sh.mu.RLock()
			it, exists := sh.data[op.Key]
			sh.mu.RUnlock()
			if exists && it.ExpiresAt > 0 && it.ExpiresAt <= nowMs {
				exists = false
				it = Item{}
			}
			results[i] = TxnOpResult{
				Op:    OpGet,
				Key:   op.Key,
				Found: exists,
				Item:  it,
			}
		case OpPut:
			it, err := s.putWithExpiryLocked(op.Key, op.Value, op.ExpiresAt, op.LeaseID)
			if err != nil {
				return TxnResult{}, err
			}
			results[i] = TxnOpResult{
				Op:    OpPut,
				Key:   op.Key,
				Found: true,
				Item:  it,
			}
		case OpDelete:
			it, err := s.deleteLocked(op.Key)
			if err != nil {
				if err == ErrKeyNotFound {
					results[i] = TxnOpResult{
						Op:    OpDelete,
						Key:   op.Key,
						Found: false,
					}
					continue
				}
				return TxnResult{}, err
			}
			results[i] = TxnOpResult{
				Op:    OpDelete,
				Key:   op.Key,
				Found: true,
				Item:  it,
			}
		}
	}

	res := TxnResult{
		Succeeded: succeeded,
		Revision:  s.revision.Load(),
		Results:   results,
	}

	if clientID != "" && seqNum > 0 {
		resCopy := res
		s.recordSessionLocked(clientID, ClientResult{
			SequenceNum: seqNum,
			TxnResult:   &resCopy,
		})
	}

	return res, nil
}

// Binary encoding helpers for Raft log entries (lossless for arbitrary binary values).

func appendTxnString(buf []byte, s string) []byte {
	buf = binary.AppendUvarint(buf, uint64(len(s)))
	return append(buf, s...)
}

func readTxnString(data []byte, pos *int) (string, error) {
	nLen, n := binary.Uvarint(data[*pos:])
	if n <= 0 || *pos+n+int(nLen) > len(data) {
		return "", fmt.Errorf("%w: truncated txn string", ErrInvalidCommand)
	}
	*pos += n
	s := string(data[*pos : *pos+int(nLen)])
	*pos += int(nLen)
	return s, nil
}

func appendTxnOps(buf []byte, ops []TxnOp) []byte {
	buf = binary.AppendUvarint(buf, uint64(len(ops)))
	for _, op := range ops {
		var code byte
		switch op.Op {
		case OpGet:
			code = 1
		case OpPut:
			code = 2
		case OpDelete:
			code = 3
		}
		var flags byte
		if op.ExpectedVersion != nil {
			flags |= 1 << 0
		}
		if op.ExpiresAt != 0 || op.LeaseID != 0 {
			flags |= 1 << 1
		}
		buf = append(buf, code, flags)
		buf = appendTxnString(buf, op.Key)
		if op.Op == OpPut {
			buf = appendTxnString(buf, op.Value)
		}
		if op.ExpectedVersion != nil {
			buf = binary.LittleEndian.AppendUint64(buf, *op.ExpectedVersion)
		}
		if op.ExpiresAt != 0 || op.LeaseID != 0 {
			buf = binary.LittleEndian.AppendUint64(buf, uint64(op.ExpiresAt))
			buf = binary.LittleEndian.AppendUint64(buf, op.LeaseID)
		}
	}
	return buf
}

func readTxnOps(data []byte, pos *int) ([]TxnOp, error) {
	count, n := binary.Uvarint(data[*pos:])
	if n <= 0 || count > 10000 {
		return nil, fmt.Errorf("%w: invalid txn op count", ErrInvalidCommand)
	}
	*pos += n
	ops := make([]TxnOp, count)
	for i := uint64(0); i < count; i++ {
		if *pos+2 > len(data) {
			return nil, fmt.Errorf("%w: truncated txn op header", ErrInvalidCommand)
		}
		code := data[*pos]
		flags := data[*pos+1]
		*pos += 2
		switch code {
		case 1:
			ops[i].Op = OpGet
		case 2:
			ops[i].Op = OpPut
		case 3:
			ops[i].Op = OpDelete
		default:
			return nil, fmt.Errorf("%w: unknown txn op code %d", ErrInvalidCommand, code)
		}
		k, err := readTxnString(data, pos)
		if err != nil {
			return nil, err
		}
		ops[i].Key = k
		if ops[i].Op == OpPut {
			v, err := readTxnString(data, pos)
			if err != nil {
				return nil, err
			}
			ops[i].Value = v
		}
		if flags&(1<<0) != 0 {
			if *pos+8 > len(data) {
				return nil, fmt.Errorf("%w: truncated txn expected_version", ErrInvalidCommand)
			}
			ev := binary.LittleEndian.Uint64(data[*pos : *pos+8])
			*pos += 8
			ops[i].ExpectedVersion = &ev
		}
		if flags&(1<<1) != 0 {
			if *pos+16 > len(data) {
				return nil, fmt.Errorf("%w: truncated txn expiry/lease", ErrInvalidCommand)
			}
			ops[i].ExpiresAt = int64(binary.LittleEndian.Uint64(data[*pos : *pos+8]))
			ops[i].LeaseID = binary.LittleEndian.Uint64(data[*pos+8 : *pos+16])
			*pos += 16
		}
	}
	return ops, nil
}

func encodeCompareTarget(t TxnCompareTarget) byte {
	switch t {
	case CompareVersion:
		return 1
	case CompareModRevision:
		return 2
	case CompareValue:
		return 3
	case CompareExists:
		return 4
	case CompareLease:
		return 5
	default:
		return 0
	}
}

func decodeCompareTarget(b byte) (TxnCompareTarget, error) {
	switch b {
	case 1:
		return CompareVersion, nil
	case 2:
		return CompareModRevision, nil
	case 3:
		return CompareValue, nil
	case 4:
		return CompareExists, nil
	case 5:
		return CompareLease, nil
	default:
		return "", fmt.Errorf("%w: unknown txn compare target %d", ErrInvalidCommand, b)
	}
}

func encodeCompareOp(op TxnCompareOp) byte {
	switch op {
	case CompareEq:
		return 1
	case CompareNe:
		return 2
	case CompareLt:
		return 3
	case CompareLe:
		return 4
	case CompareGt:
		return 5
	case CompareGe:
		return 6
	default:
		return 0
	}
}

func decodeCompareOp(b byte) (TxnCompareOp, error) {
	switch b {
	case 1:
		return CompareEq, nil
	case 2:
		return CompareNe, nil
	case 3:
		return CompareLt, nil
	case 4:
		return CompareLe, nil
	case 5:
		return CompareGt, nil
	case 6:
		return CompareGe, nil
	default:
		return "", fmt.Errorf("%w: unknown txn compare op %d", ErrInvalidCommand, b)
	}
}

func appendTxnCommand(buf []byte, txn *TxnCommand) []byte {
	if txn == nil {
		return append(buf, 0, 0, 0)
	}
	buf = binary.AppendUvarint(buf, uint64(len(txn.If)))
	for _, c := range txn.If {
		buf = append(buf, encodeCompareTarget(c.Target), encodeCompareOp(c.Op))
		buf = appendTxnString(buf, c.Key)
		switch c.Target {
		case CompareVersion:
			buf = binary.LittleEndian.AppendUint64(buf, c.Version)
		case CompareModRevision:
			buf = binary.LittleEndian.AppendUint64(buf, c.ModRevision)
		case CompareLease:
			buf = binary.LittleEndian.AppendUint64(buf, c.LeaseID)
		case CompareExists:
			if c.Exists {
				buf = append(buf, 1)
			} else {
				buf = append(buf, 0)
			}
		case CompareValue:
			buf = appendTxnString(buf, c.Value)
		}
	}
	buf = appendTxnOps(buf, txn.Then)
	buf = appendTxnOps(buf, txn.Else)
	if txn.NowMs != 0 {
		buf = binary.LittleEndian.AppendUint64(buf, uint64(txn.NowMs))
	}
	return buf
}

func decodeTxnCommand(data []byte) (*TxnCommand, error) {
	pos := 0
	ifCount, n := binary.Uvarint(data[pos:])
	if n <= 0 || ifCount > 10000 {
		return nil, fmt.Errorf("%w: invalid txn compare count", ErrInvalidCommand)
	}
	pos += n
	cmps := make([]TxnCompare, ifCount)
	for i := uint64(0); i < ifCount; i++ {
		if pos+2 > len(data) {
			return nil, fmt.Errorf("%w: truncated txn compare header", ErrInvalidCommand)
		}
		target, err := decodeCompareTarget(data[pos])
		if err != nil {
			return nil, err
		}
		op, err := decodeCompareOp(data[pos+1])
		if err != nil {
			return nil, err
		}
		pos += 2
		k, err := readTxnString(data, &pos)
		if err != nil {
			return nil, err
		}
		cmps[i] = TxnCompare{Key: k, Target: target, Op: op}
		switch target {
		case CompareVersion:
			if pos+8 > len(data) {
				return nil, fmt.Errorf("%w: truncated txn compare version", ErrInvalidCommand)
			}
			cmps[i].Version = binary.LittleEndian.Uint64(data[pos : pos+8])
			pos += 8
		case CompareModRevision:
			if pos+8 > len(data) {
				return nil, fmt.Errorf("%w: truncated txn compare mod_revision", ErrInvalidCommand)
			}
			cmps[i].ModRevision = binary.LittleEndian.Uint64(data[pos : pos+8])
			pos += 8
		case CompareLease:
			if pos+8 > len(data) {
				return nil, fmt.Errorf("%w: truncated txn compare lease", ErrInvalidCommand)
			}
			cmps[i].LeaseID = binary.LittleEndian.Uint64(data[pos : pos+8])
			pos += 8
		case CompareExists:
			if pos+1 > len(data) {
				return nil, fmt.Errorf("%w: truncated txn compare exists", ErrInvalidCommand)
			}
			cmps[i].Exists = data[pos] != 0
			pos++
		case CompareValue:
			v, err := readTxnString(data, &pos)
			if err != nil {
				return nil, err
			}
			cmps[i].Value = v
		}
	}
	thenOps, err := readTxnOps(data, &pos)
	if err != nil {
		return nil, err
	}
	elseOps, err := readTxnOps(data, &pos)
	if err != nil {
		return nil, err
	}
	var nowMs int64
	if pos+8 <= len(data) {
		nowMs = int64(binary.LittleEndian.Uint64(data[pos : pos+8]))
	}
	return &TxnCommand{If: cmps, Then: thenOps, Else: elseOps, NowMs: nowMs}, nil
}
