package client

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"

	"github.com/ABUDIYAAAA/kairo/internal/wire"
)

// BinaryKeyValue represents a key-value record with raw lossless []byte value payload.
type BinaryKeyValue struct {
	Key         string
	Value       []byte
	Version     uint64
	ModRevision uint64
}

// RangeOptions configures a sorted half-open [startKey, endKey) Range query.
type RangeOptions struct {
	Limit    int
	Cursor   string
	KeysOnly bool
	Stale    bool
}

// RangeOption configures a Range query.
type RangeOption func(*RangeOptions)

// WithLimit caps the maximum number of keys returned per Range page.
func WithLimit(limit int) RangeOption {
	return func(o *RangeOptions) { o.Limit = limit }
}

// WithCursor resumes a Range query strictly after cursor.
func WithCursor(cursor string) RangeOption {
	return func(o *RangeOptions) { o.Cursor = cursor }
}

// WithKeysOnly omits values from Range entries (returning only Key, Version, ModRevision).
func WithKeysOnly(keysOnly bool) RangeOption {
	return func(o *RangeOptions) { o.KeysOnly = keysOnly }
}

// WithRangeStale allows serving the Range query from local node memory without ReadIndex.
func WithRangeStale(stale bool) RangeOption {
	return func(o *RangeOptions) { o.Stale = stale }
}

// RangeResult holds lexicographically sorted entries and pagination metadata for Range.
type RangeResult struct {
	KVs         []KeyValue `json:"kvs"`
	ModRevision uint64     `json:"mod_revision"`
	More        bool       `json:"more"`
	NextCursor  string     `json:"next_cursor,omitempty"`
}

// Range executes a sorted, point-in-time atomic half-open [startKey, endKey) range query.
// Empty endKey means unbounded upper range. Linearizable by default; pass WithRangeStale(true) for stale reads.
func (c *Client) Range(ctx context.Context, startKey, endKey string, opts ...RangeOption) (*RangeResult, error) {
	if len(startKey) > wire.MaxKeyBytes || len(endKey) > wire.MaxKeyBytes {
		return nil, ErrKeyTooLarge
	}

	var options RangeOptions
	for _, opt := range opts {
		opt(&options)
	}
	if len(options.Cursor) > wire.MaxKeyBytes {
		return nil, ErrKeyTooLarge
	}

	if c.useBinary() {
		payload := wire.EncodeRangeReq(wire.RangeReq{
			StartKey: startKey,
			EndKey:   endKey,
			Cursor:   options.Cursor,
			Limit:    uint32(max(options.Limit, 0)),
			Stale:    options.Stale,
			KeysOnly: options.KeysOnly,
		})
		st, resp, err := c.binPool.do(ctx, wire.OpRange, payload)
		if err == nil {
			if st != wire.StatusOK {
				return nil, fmt.Errorf("kairo: Range failed (status=%d): %s", st, string(resp))
			}
			decoded, decErr := wire.DecodeRangeResp(resp)
			if decErr != nil {
				return nil, fmt.Errorf("kairo: failed to decode Range response: %w", decErr)
			}
			kvs := make([]KeyValue, len(decoded.Entries))
			for i, e := range decoded.Entries {
				kvs[i] = KeyValue{
					Key:         e.Key,
					Value:       e.Value,
					Version:     e.Version,
					ModRevision: e.ModRevision,
				}
			}
			return &RangeResult{
				KVs:         kvs,
				ModRevision: decoded.ModRevision,
				More:        decoded.More,
				NextCursor:  decoded.NextCursor,
			}, nil
		}
		if !errors.Is(err, errNotBinaryServer) {
			return nil, err
		}
	}

	params := url.Values{}
	if startKey != "" {
		params.Set("start", startKey)
	}
	if endKey != "" {
		params.Set("end", endKey)
	}
	if options.Cursor != "" {
		params.Set("cursor", options.Cursor)
	}
	if options.Limit > 0 {
		params.Set("limit", strconv.Itoa(options.Limit))
	}
	if options.KeysOnly {
		params.Set("keys_only", "true")
	}
	if options.Stale {
		params.Set("stale", "true")
	}

	body, code, err := c.doRequest(ctx, http.MethodGet, "/range?"+params.Encode(), nil)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kairo: Range failed with status %d: %s", code, extractErrorMessage(body))
	}
	var res RangeResult
	if err := json.Unmarshal(body, &res); err != nil {
		return nil, fmt.Errorf("kairo: failed to decode Range response: %w", err)
	}
	return &res, nil
}

// GetBytes retrieves arbitrary raw binary bytes for key without UTF-8 encoding loss.
// Over KRP1 binary TCP it transfers raw bytes directly; over HTTP it uses ?encoding=base64.
func (c *Client) GetBytes(ctx context.Context, key string, opts ...GetOption) (*BinaryKeyValue, error) {
	if err := validateKey(key); err != nil {
		return nil, err
	}
	var options GetOptions
	for _, opt := range opts {
		opt(&options)
	}

	if c.useBinary() {
		st, resp, err := c.binPool.do(ctx, wire.OpGet, wire.EncodeGetReq(key, options.Stale))
		if err == nil {
			kv, decErr := decodeBinaryKV(key, st, resp)
			if decErr != nil {
				return nil, decErr
			}
			return &BinaryKeyValue{
				Key:         kv.Key,
				Value:       []byte(kv.Value),
				Version:     kv.Version,
				ModRevision: kv.ModRevision,
			}, nil
		}
		if !errors.Is(err, errNotBinaryServer) {
			return nil, err
		}
	}

	params := url.Values{}
	params.Set("key", key)
	params.Set("encoding", "base64")
	if options.Stale {
		params.Set("stale", "true")
	}
	body, code, err := c.doRequest(ctx, http.MethodGet, "/get?"+params.Encode(), nil)
	if err != nil {
		return nil, err
	}
	if code == http.StatusNotFound {
		return nil, ErrKeyNotFound
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kairo: GetBytes failed with status %d: %s", code, extractErrorMessage(body))
	}
	var resp struct {
		Key         string `json:"key"`
		ValueBase64 string `json:"value_base64"`
		Version     uint64 `json:"version"`
		ModRevision uint64 `json:"mod_revision"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("kairo: failed to decode GetBytes response: %w", err)
	}
	raw, err := base64.StdEncoding.DecodeString(resp.ValueBase64)
	if err != nil {
		return nil, fmt.Errorf("kairo: failed to decode value_base64: %w", err)
	}
	return &BinaryKeyValue{
		Key:         resp.Key,
		Value:       raw,
		Version:     resp.Version,
		ModRevision: resp.ModRevision,
	}, nil
}

// PutBytes stores arbitrary raw binary bytes for key without UTF-8 encoding loss.
// Over KRP1 binary TCP it transfers raw bytes directly; over HTTP it uses value_base64.
func (c *Client) PutBytes(ctx context.Context, key string, value []byte, opts ...PutOption) (*BinaryKeyValue, error) {
	if err := validateKey(key); err != nil {
		return nil, err
	}
	var options PutOptions
	for _, opt := range opts {
		opt(&options)
	}
	ttlMs := options.TTL.Milliseconds()
	seqNum := c.writeSeq.Add(1)

	if c.useBinary() && ttlMs == 0 && options.LeaseID == 0 {
		st, resp, err := c.binPool.do(ctx, wire.OpPut, wire.EncodePutReqWithClient(key, string(value), nil, c.clientID, seqNum))
		if err == nil {
			kv, decErr := decodeBinaryKV(key, st, resp)
			if decErr != nil {
				return nil, decErr
			}
			return &BinaryKeyValue{
				Key:         kv.Key,
				Value:       []byte(kv.Value),
				Version:     kv.Version,
				ModRevision: kv.ModRevision,
			}, nil
		}
		if !errors.Is(err, errNotBinaryServer) {
			return nil, err
		}
	}

	reqBytes, err := json.Marshal(struct {
		Key         string `json:"key"`
		ValueBase64 string `json:"value_base64"`
		TTLMs       int64  `json:"ttl_ms,omitempty"`
		LeaseID     uint64 `json:"lease_id,omitempty"`
	}{
		Key:         key,
		ValueBase64: base64.StdEncoding.EncodeToString(value),
		TTLMs:       ttlMs,
		LeaseID:     options.LeaseID,
	})
	if err != nil {
		return nil, err
	}
	headers := map[string]string{
		"X-Kairo-Client-Id": c.clientID,
		"X-Kairo-Seq-Num":   strconv.FormatUint(seqNum, 10),
	}
	body, code, err := c.doRequestWithHeaders(ctx, http.MethodPost, "/put", reqBytes, headers)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kairo: PutBytes failed with status %d: %s", code, extractErrorMessage(body))
	}
	var resp struct {
		Key         string `json:"key"`
		Version     uint64 `json:"version"`
		ModRevision uint64 `json:"mod_revision"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, err
	}
	return &BinaryKeyValue{
		Key:         key,
		Value:       append([]byte(nil), value...),
		Version:     resp.Version,
		ModRevision: resp.ModRevision,
	}, nil
}
