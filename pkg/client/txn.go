package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/wire"
)

// TxnCompareTarget identifies which field a transaction predicate evaluates.
type TxnCompareTarget string

const (
	TxnCompareVersion     TxnCompareTarget = "version"
	TxnCompareModRevision TxnCompareTarget = "mod_revision"
	TxnCompareValue       TxnCompareTarget = "value"
	TxnCompareExists      TxnCompareTarget = "exists"
	TxnCompareLease       TxnCompareTarget = "lease"
)

// TxnCompareOp defines the comparison operator for a transaction predicate.
type TxnCompareOp string

const (
	TxnOpEq TxnCompareOp = "=="
	TxnOpNe TxnCompareOp = "!="
	TxnOpLt TxnCompareOp = "<"
	TxnOpLe TxnCompareOp = "<="
	TxnOpGt TxnCompareOp = ">"
	TxnOpGe TxnCompareOp = ">="
)

// TxnCompare is a single predicate in an atomic transaction's If clause.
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

// CompareVersion builds a predicate comparing key's version against version using op ("==", "!=", "<", "<=", ">", ">=").
func CompareVersion(key string, op TxnCompareOp, version uint64) TxnCompare {
	return TxnCompare{Key: key, Target: TxnCompareVersion, Op: op, Version: version}
}

// CompareModRevision builds a predicate comparing key's mod_revision against rev.
func CompareModRevision(key string, op TxnCompareOp, rev uint64) TxnCompare {
	return TxnCompare{Key: key, Target: TxnCompareModRevision, Op: op, ModRevision: rev}
}

// CompareValue builds a predicate comparing key's value against val.
func CompareValue(key string, op TxnCompareOp, val string) TxnCompare {
	return TxnCompare{Key: key, Target: TxnCompareValue, Op: op, Value: val}
}

// CompareExists builds a predicate checking whether key exists (true) or does not exist (false).
func CompareExists(key string, exists bool) TxnCompare {
	return TxnCompare{Key: key, Target: TxnCompareExists, Op: TxnOpEq, Exists: exists}
}

// CompareLease builds a predicate comparing key's attached lease ID against leaseID.
func CompareLease(key string, op TxnCompareOp, leaseID uint64) TxnCompare {
	return TxnCompare{Key: key, Target: TxnCompareLease, Op: op, LeaseID: leaseID}
}

// TxnOp represents a single GET, PUT, or DELETE operation inside a transaction's Then or Else branch.
type TxnOp struct {
	Op              string  `json:"op"`
	Key             string  `json:"key"`
	Value           string  `json:"value,omitempty"`
	ExpectedVersion *uint64 `json:"expected_version,omitempty"`
	TTLMs           int64   `json:"ttl_ms,omitempty"`
	LeaseID         uint64  `json:"lease_id,omitempty"`
}

// OpGet builds a GET operation for a transaction branch.
func OpGet(key string) TxnOp {
	return TxnOp{Op: "GET", Key: key}
}

// OpPut builds a PUT operation for a transaction branch (supports WithTTL, WithLease).
func OpPut(key, value string, opts ...PutOption) TxnOp {
	var o PutOptions
	for _, opt := range opts {
		opt(&o)
	}
	return TxnOp{
		Op:      "PUT",
		Key:     key,
		Value:   value,
		TTLMs:   o.TTL.Milliseconds(),
		LeaseID: o.LeaseID,
	}
}

// OpPutWithExpectedVersion builds a conditional PUT operation for a transaction branch.
func OpPutWithExpectedVersion(key, value string, expectedVersion uint64, opts ...PutOption) TxnOp {
	op := OpPut(key, value, opts...)
	ev := expectedVersion
	op.ExpectedVersion = &ev
	return op
}

// OpDelete builds a DELETE operation for a transaction branch.
func OpDelete(key string) TxnOp {
	return TxnOp{Op: "DELETE", Key: key}
}

// TxnOpResult holds the outcome of a single operation executed inside the chosen transaction branch.
type TxnOpResult struct {
	Op          string `json:"op"`
	Key         string `json:"key"`
	Found       bool   `json:"found"`
	Value       string `json:"value,omitempty"`
	Version     uint64 `json:"version,omitempty"`
	ModRevision uint64 `json:"mod_revision,omitempty"`
}

// TxnResult holds the outcome of an atomic multi-key If / Then / Else transaction.
type TxnResult struct {
	Succeeded bool          `json:"succeeded"`
	Revision  uint64        `json:"revision"`
	Results   []TxnOpResult `json:"results"`
}

// TxnBuilder builds and commits an atomic multi-key If / Then / Else transaction.
type TxnBuilder struct {
	client *Client
	ctx    context.Context
	cmps   []TxnCompare
	thenOp []TxnOp
	elseOp []TxnOp
}

// Txn creates a new atomic multi-key transaction builder.
func (c *Client) Txn(ctx context.Context) *TxnBuilder {
	return &TxnBuilder{client: c, ctx: ctx}
}

// If appends predicates that must all evaluate to true for the Then branch to run.
func (tb *TxnBuilder) If(cmps ...TxnCompare) *TxnBuilder {
	tb.cmps = append(tb.cmps, cmps...)
	return tb
}

// Then appends operations to execute atomically when all If predicates succeed.
func (tb *TxnBuilder) Then(ops ...TxnOp) *TxnBuilder {
	tb.thenOp = append(tb.thenOp, ops...)
	return tb
}

// Else appends operations to execute atomically when any If predicate evaluates to false.
func (tb *TxnBuilder) Else(ops ...TxnOp) *TxnBuilder {
	tb.elseOp = append(tb.elseOp, ops...)
	return tb
}

func wireCompareTarget(t TxnCompareTarget) (byte, error) {
	switch t {
	case TxnCompareVersion:
		return wire.TxnTargetVersion, nil
	case TxnCompareModRevision:
		return wire.TxnTargetModRevision, nil
	case TxnCompareValue:
		return wire.TxnTargetValue, nil
	case TxnCompareExists:
		return wire.TxnTargetExists, nil
	case TxnCompareLease:
		return wire.TxnTargetLease, nil
	default:
		return 0, fmt.Errorf("kairo: invalid txn compare target %q", t)
	}
}

func wireCompareOp(op TxnCompareOp) (byte, error) {
	switch op {
	case TxnOpEq:
		return wire.TxnCmpEq, nil
	case TxnOpNe:
		return wire.TxnCmpNe, nil
	case TxnOpLt:
		return wire.TxnCmpLt, nil
	case TxnOpLe:
		return wire.TxnCmpLe, nil
	case TxnOpGt:
		return wire.TxnCmpGt, nil
	case TxnOpGe:
		return wire.TxnCmpGe, nil
	default:
		return 0, fmt.Errorf("kairo: invalid txn compare op %q", op)
	}
}

func wireTxnOpCode(op string) (byte, error) {
	switch op {
	case "GET":
		return wire.TxnOpGet, nil
	case "PUT":
		return wire.TxnOpPut, nil
	case "DELETE":
		return wire.TxnOpDelete, nil
	default:
		return 0, fmt.Errorf("kairo: invalid txn op %q", op)
	}
}

func wireTxnOpString(b byte) string {
	switch b {
	case wire.TxnOpGet:
		return "GET"
	case wire.TxnOpPut:
		return "PUT"
	case wire.TxnOpDelete:
		return "DELETE"
	default:
		return ""
	}
}

// Commit executes the atomic multi-key transaction via Raft consensus.
func (tb *TxnBuilder) Commit() (*TxnResult, error) {
	c := tb.client
	ctx := tb.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	if c.closed.Load() {
		return nil, ErrClientClosed
	}

	seqNum := c.writeSeq.Add(1)

	if c.useBinary() {
		wIf := make([]wire.WireTxnCompare, len(tb.cmps))
		for i, cmp := range tb.cmps {
			if len(cmp.Key) > wire.MaxKeyBytes {
				return nil, ErrKeyTooLarge
			}
			tgt, err := wireCompareTarget(cmp.Target)
			if err != nil {
				return nil, err
			}
			op, err := wireCompareOp(cmp.Op)
			if err != nil {
				return nil, err
			}
			wIf[i] = wire.WireTxnCompare{
				Key:         cmp.Key,
				Target:      tgt,
				Op:          op,
				Version:     cmp.Version,
				ModRevision: cmp.ModRevision,
				Value:       cmp.Value,
				Exists:      cmp.Exists,
				LeaseID:     cmp.LeaseID,
			}
		}
		toWireOps := func(in []TxnOp) ([]wire.WireTxnOp, error) {
			out := make([]wire.WireTxnOp, len(in))
			for i, o := range in {
				if len(o.Key) > wire.MaxKeyBytes {
					return nil, ErrKeyTooLarge
				}
				code, err := wireTxnOpCode(o.Op)
				if err != nil {
					return nil, err
				}
				out[i] = wire.WireTxnOp{
					Op:              code,
					Key:             o.Key,
					Value:           o.Value,
					ExpectedVersion: o.ExpectedVersion,
					TTLMs:           o.TTLMs,
					LeaseID:         o.LeaseID,
				}
			}
			return out, nil
		}
		wThen, err := toWireOps(tb.thenOp)
		if err != nil {
			return nil, err
		}
		wElse, err := toWireOps(tb.elseOp)
		if err != nil {
			return nil, err
		}

		payload := wire.EncodeTxnReq(wire.TxnReq{
			ClientID: c.clientID,
			SeqNum:   seqNum,
			If:       wIf,
			Then:     wThen,
			Else:     wElse,
		})
		st, resp, err := c.binPool.do(ctx, wire.OpTxn, payload)
		if err == nil {
			switch st {
			case wire.StatusOK:
				decoded, decErr := wire.DecodeTxnResp(resp)
				if decErr != nil {
					return nil, fmt.Errorf("kairo: failed to decode Txn response: %w", decErr)
				}
				out := &TxnResult{
					Succeeded: decoded.Succeeded,
					Revision:  decoded.Revision,
					Results:   make([]TxnOpResult, len(decoded.Results)),
				}
				for i, r := range decoded.Results {
					out.Results[i] = TxnOpResult{
						Op:          wireTxnOpString(r.Op),
						Key:         r.Key,
						Found:       r.Found,
						Value:       r.Value,
						Version:     r.Version,
						ModRevision: r.ModRevision,
					}
				}
				return out, nil
			case wire.StatusVersionMismatch:
				return nil, ErrVersionMismatch
			case wire.StatusMemoryLimit:
				return nil, ErrMemoryLimitExceeded
			case wire.StatusNotLeader:
				return nil, ErrNoLeader
			default:
				return nil, fmt.Errorf("kairo: Txn failed (status=%d): %s", st, string(resp))
			}
		}
		if !errors.Is(err, errNotBinaryServer) {
			return nil, err
		}
	}

	bodyBytes, err := json.Marshal(struct {
		If   []TxnCompare `json:"if,omitempty"`
		Then []TxnOp      `json:"then,omitempty"`
		Else []TxnOp      `json:"else,omitempty"`
	}{
		If:   tb.cmps,
		Then: tb.thenOp,
		Else: tb.elseOp,
	})
	if err != nil {
		return nil, fmt.Errorf("kairo: failed to marshal txn request: %w", err)
	}

	headers := map[string]string{
		"X-Kairo-Client-Id": c.clientID,
		"X-Kairo-Seq-Num":   fmt.Sprintf("%d", seqNum),
	}

	body, status, err := c.doRequestWithHeaders(ctx, http.MethodPost, "/txn", bodyBytes, headers)
	if err != nil {
		return nil, err
	}
	switch status {
	case http.StatusOK:
		var out TxnResult
		if err := json.Unmarshal(body, &out); err != nil {
			return nil, fmt.Errorf("kairo: failed to parse txn response: %w", err)
		}
		return &out, nil
	case http.StatusConflict:
		return nil, ErrVersionMismatch
	case http.StatusInsufficientStorage:
		return nil, ErrMemoryLimitExceeded
	case http.StatusServiceUnavailable:
		return nil, ErrNoLeader
	default:
		return nil, fmt.Errorf("kairo: Txn failed with status %d: %s", status, extractErrorMessage(body))
	}
}

// Ensure time import is used if needed for future helpers.
var _ = time.Second
