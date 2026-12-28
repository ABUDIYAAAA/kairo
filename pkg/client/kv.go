package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/wire"
)

type putRequestPayload struct {
	Key             string  `json:"key"`
	Value           string  `json:"value"`
	ExpectedVersion *uint64 `json:"expected_version,omitempty"`
	TTLMs           int64   `json:"ttl_ms,omitempty"`
	LeaseID         uint64  `json:"lease_id,omitempty"`
}

type deleteRequestPayload struct {
	Key string `json:"key"`
}

func decodeBinaryKV(key string, status byte, payload []byte) (*KeyValue, error) {
	switch status {
	case wire.StatusOK:
		val, ver, modRev, err := wire.DecodeItemResp(payload)
		if err != nil {
			return nil, err
		}
		return &KeyValue{Key: key, Value: val, Version: ver, ModRevision: modRev}, nil
	case wire.StatusNotFound:
		return nil, ErrKeyNotFound
	case wire.StatusNotLeader:
		return nil, ErrNoLeader
	case wire.StatusVersionMismatch:
		return nil, ErrVersionMismatch
	case wire.StatusMemoryLimit:
		return nil, ErrMemoryLimitExceeded
	default:
		return nil, errors.New(string(payload))
	}
}

func validateKey(key string) error {
	if key == "" {
		return errors.New("kairo: key cannot be empty")
	}
	if len(key) > wire.MaxKeyBytes {
		return ErrKeyTooLarge
	}
	return nil
}

// Get retrieves the current value and metadata for the specified key.
// By default, Get performs a strictly linearizable read confirmed by a quorum of nodes
// via Raft §8 ReadIndex. Use WithStale(true) to read directly from local node memory.
func (c *Client) Get(ctx context.Context, key string, opts ...GetOption) (*KeyValue, error) {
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
			return decodeBinaryKV(key, st, resp)
		}
		if !errors.Is(err, errNotBinaryServer) {
			return nil, err
		}
	}

	params := url.Values{}
	params.Set("key", key)
	if options.Stale {
		params.Set("stale", "true")
	}

	path := "/get?" + params.Encode()
	body, code, err := c.doRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}

	switch code {
	case http.StatusOK:
		var kv KeyValue
		if err := json.Unmarshal(body, &kv); err != nil {
			return nil, fmt.Errorf("kairo: failed to decode Get response: %w", err)
		}
		return &kv, nil

	case http.StatusNotFound:
		return nil, ErrKeyNotFound

	case http.StatusServiceUnavailable:
		if isNoLeaderError(body) {
			return nil, ErrNoLeader
		}
		return nil, errors.New(extractErrorMessage(body))

	default:
		return nil, fmt.Errorf("kairo: Get failed with status %d: %s", code, extractErrorMessage(body))
	}
}

// PrefixScan retrieves all keys starting with prefix from the cluster.
// By default, PrefixScan is strictly linearizable and point-in-time atomic.
// Pass WithStale(true) to read from local node memory without ReadIndex.
func (c *Client) PrefixScan(ctx context.Context, prefix string, opts ...GetOption) ([]KeyValue, error) {
	if prefix == "" {
		return nil, errors.New("kairo: prefix cannot be empty")
	}
	if len(prefix) > wire.MaxKeyBytes {
		return nil, ErrKeyTooLarge
	}

	var options GetOptions
	for _, opt := range opts {
		opt(&options)
	}

	if c.useBinary() {
		st, resp, err := c.binPool.do(ctx, wire.OpScanPrefix, wire.EncodeScanReqWithStale(prefix, options.Stale))
		if err == nil {
			if st != wire.StatusOK {
				return nil, fmt.Errorf("kairo: PrefixScan failed: %s", string(resp))
			}
			entries, decErr := wire.DecodeScanResp(resp)
			if decErr != nil {
				return nil, fmt.Errorf("kairo: failed to decode PrefixScan response: %w", decErr)
			}
			kvs := make([]KeyValue, len(entries))
			for i, e := range entries {
				kvs[i] = KeyValue{
					Key:         e.Key,
					Value:       e.Value,
					Version:     e.Version,
					ModRevision: e.ModRevision,
				}
			}
			return kvs, nil
		}
		if !errors.Is(err, errNotBinaryServer) {
			return nil, err
		}
	}

	params := url.Values{}
	params.Set("key", prefix)
	params.Set("prefix", "true")
	if options.Stale {
		params.Set("stale", "true")
	}

	path := "/get?" + params.Encode()
	body, code, err := c.doRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}

	if code != http.StatusOK {
		return nil, fmt.Errorf("kairo: PrefixScan failed with status %d: %s", code, extractErrorMessage(body))
	}

	var resp struct {
		KVs []KeyValue `json:"kvs"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("kairo: failed to decode PrefixScan response: %w", err)
	}
	return resp.KVs, nil
}

// Put updates or creates a key-value record unconditionally, returning the resulting KeyValue.
// Optional WithTTL / WithLease options can be passed for expiring keys or distributed locks.
func (c *Client) Put(ctx context.Context, key, value string, opts ...PutOption) (*KeyValue, error) {
	var options PutOptions
	for _, opt := range opts {
		opt(&options)
	}
	return c.putWithOptions(ctx, key, value, nil, options.TTL.Milliseconds(), options.LeaseID)
}

// CompareAndSwap conditionally sets a key's value only if its current version matches expectedVersion.
//
// Special semantics:
//   - If expectedVersion == 0: Creates the key only if it does not already exist.
//   - If expectedVersion > 0: Mutates the key only if its current Version == expectedVersion.
//
// If the current version differs from expectedVersion, ErrVersionMismatch is returned.
func (c *Client) CompareAndSwap(ctx context.Context, key string, expectedVersion uint64, newValue string) (*KeyValue, error) {
	return c.putInternal(ctx, key, newValue, &expectedVersion)
}

func (c *Client) putInternal(ctx context.Context, key, value string, expectedVersion *uint64) (*KeyValue, error) {
	return c.putWithOptions(ctx, key, value, expectedVersion, 0, 0)
}

func (c *Client) putWithOptions(ctx context.Context, key, value string, expectedVersion *uint64, ttlMs int64, leaseID uint64) (*KeyValue, error) {
	if err := validateKey(key); err != nil {
		return nil, err
	}

	seqNum := c.writeSeq.Add(1)

	if c.useBinary() && ttlMs == 0 && leaseID == 0 {
		st, resp, err := c.binPool.do(ctx, wire.OpPut, wire.EncodePutReqWithClient(key, value, expectedVersion, c.clientID, seqNum))
		if err == nil {
			return decodeBinaryKV(key, st, resp)
		}
		if !errors.Is(err, errNotBinaryServer) {
			return nil, err
		}
	}

	reqBytes, err := json.Marshal(putRequestPayload{
		Key:             key,
		Value:           value,
		ExpectedVersion: expectedVersion,
		TTLMs:           ttlMs,
		LeaseID:         leaseID,
	})
	if err != nil {
		return nil, fmt.Errorf("kairo: failed to encode Put request: %w", err)
	}

	headers := map[string]string{
		"X-Kairo-Client-Id": c.clientID,
		"X-Kairo-Seq-Num":   strconv.FormatUint(seqNum, 10),
	}
	body, code, err := c.doRequestWithHeaders(ctx, http.MethodPost, "/put", reqBytes, headers)
	if err != nil {
		return nil, err
	}

	switch code {
	case http.StatusOK:
		var kv KeyValue
		if err := json.Unmarshal(body, &kv); err != nil {
			return nil, fmt.Errorf("kairo: failed to decode Put response: %w", err)
		}
		return &kv, nil

	case http.StatusConflict:
		return nil, ErrVersionMismatch

	case http.StatusInsufficientStorage:
		return nil, ErrMemoryLimitExceeded

	case http.StatusServiceUnavailable:
		if isNoLeaderError(body) {
			return nil, ErrNoLeader
		}
		return nil, errors.New(extractErrorMessage(body))

	default:
		return nil, fmt.Errorf("kairo: Put failed with status %d: %s", code, extractErrorMessage(body))
	}
}

// Delete removes the specified key from Kairo and returns its last known KeyValue metadata.
func (c *Client) Delete(ctx context.Context, key string) (*KeyValue, error) {
	if err := validateKey(key); err != nil {
		return nil, err
	}

	seqNum := c.writeSeq.Add(1)

	if c.useBinary() {
		st, resp, err := c.binPool.do(ctx, wire.OpDelete, wire.EncodeDeleteReqWithClient(key, c.clientID, seqNum))
		if err == nil {
			return decodeBinaryKV(key, st, resp)
		}
		if !errors.Is(err, errNotBinaryServer) {
			return nil, err
		}
	}

	reqBytes, err := json.Marshal(deleteRequestPayload{Key: key})
	if err != nil {
		return nil, fmt.Errorf("kairo: failed to encode Delete request: %w", err)
	}

	headers := map[string]string{
		"X-Kairo-Client-Id": c.clientID,
		"X-Kairo-Seq-Num":   strconv.FormatUint(seqNum, 10),
	}
	body, code, err := c.doRequestWithHeaders(ctx, http.MethodPost, "/delete", reqBytes, headers)
	if err != nil {
		return nil, err
	}

	switch code {
	case http.StatusOK:
		var kv KeyValue
		if err := json.Unmarshal(body, &kv); err != nil {
			return nil, fmt.Errorf("kairo: failed to decode Delete response: %w", err)
		}
		return &kv, nil

	case http.StatusNotFound:
		return nil, ErrKeyNotFound

	case http.StatusServiceUnavailable:
		if isNoLeaderError(body) {
			return nil, ErrNoLeader
		}
		return nil, errors.New(extractErrorMessage(body))

	default:
		return nil, fmt.Errorf("kairo: Delete failed with status %d: %s", code, extractErrorMessage(body))
	}
}

// Update executes an Optimistic Concurrency Control (OCC) read-modify-write transformation on a key.
//
// How it works:
//  1. Reads the latest KeyValue via linearizable Get. (If the key does not exist, current is nil).
//  2. Calls updateFn(current). If updateFn returns an error, the operation aborts immediately.
//  3. Proposes an atomic CompareAndSwap with expectedVersion matching current.Version (or 0 if creating).
//  4. If a concurrent writer modified the key in the interim, Update automatically detects ErrVersionMismatch,
//     backs off with jitter, re-reads the fresh version, and retries up to MaxRetries times.
func (c *Client) Update(
	ctx context.Context,
	key string,
	updateFn func(current *KeyValue) (string, error),
	opts ...UpdateOption,
) (*KeyValue, error) {
	if key == "" {
		return nil, errors.New("kairo: key cannot be empty")
	}

	options := UpdateOptions{
		MaxRetries: defaultMaxOCCRetries,
		Backoff:    defaultOCCBackoff,
	}
	for _, opt := range opts {
		opt(&options)
	}

	for attempt := 0; attempt <= options.MaxRetries; attempt++ {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.closeCh:
			return nil, ErrClientClosed
		default:
		}

		current, err := c.Get(ctx, key)
		if err != nil && !errors.Is(err, ErrKeyNotFound) {
			return nil, err
		}

		newVal, err := updateFn(current)
		if err != nil {
			// User transformation function rejected update
			return nil, err
		}

		var expectedVer uint64
		if current != nil {
			expectedVer = current.Version
		}

		res, err := c.CompareAndSwap(ctx, key, expectedVer, newVal)
		if err == nil {
			return res, nil
		}

		if errors.Is(err, ErrVersionMismatch) {
			c.stats.occRetries.Add(1)
			// Version conflict: jittered backoff before retrying
			jitter := time.Duration(rand.Int63n(int64(options.Backoff)))
			select {
			case <-time.After(options.Backoff + jitter):
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-c.closeCh:
				return nil, ErrClientClosed
			}
			continue
		}

		// Non-conflict error (e.g., network failure, unrecoverable error)
		return nil, err
	}

	return nil, ErrMaxRetriesExceeded
}

// BatchPutItem describes one key-value write inside a BatchPut request.
type BatchPutItem struct {
	Key             string
	Value           string
	ExpectedVersion *uint64
}

// BatchGet retrieves multiple keys in a single multiplexed KRP1 OpBatch frame (falling back to HTTP if needed).
// Missing keys are returned as nil entries at their corresponding index.
func (c *Client) BatchGet(ctx context.Context, keys []string, opts ...GetOption) ([]*KeyValue, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	var options GetOptions
	for _, opt := range opts {
		opt(&options)
	}

	if c.useBinary() {
		reqs := make([]wire.BatchSubReq, len(keys))
		for i, k := range keys {
			if err := validateKey(k); err != nil {
				return nil, err
			}
			reqs[i] = wire.BatchSubReq{
				OpCode:  wire.OpGet,
				Payload: wire.EncodeGetReq(k, options.Stale),
			}
		}
		st, resp, err := c.binPool.do(ctx, wire.OpBatch, wire.EncodeBatchReq(reqs))
		if err == nil {
			if st != wire.StatusOK {
				return nil, fmt.Errorf("kairo: BatchGet failed (status=%d): %s", st, string(resp))
			}
			subResps, decErr := wire.DecodeBatchResp(resp)
			if decErr != nil {
				return nil, decErr
			}
			out := make([]*KeyValue, len(subResps))
			for i, sr := range subResps {
				if sr.Status == wire.StatusNotFound {
					out[i] = nil
					continue
				}
				kv, kvErr := decodeBinaryKV(keys[i], sr.Status, sr.Payload)
				if kvErr != nil {
					return nil, kvErr
				}
				out[i] = kv
			}
			return out, nil
		}
		if !errors.Is(err, errNotBinaryServer) {
			return nil, err
		}
	}

	out := make([]*KeyValue, len(keys))
	for i, k := range keys {
		kv, err := c.Get(ctx, k, opts...)
		if err != nil {
			if errors.Is(err, ErrKeyNotFound) {
				out[i] = nil
				continue
			}
			return nil, err
		}
		out[i] = kv
	}
	return out, nil
}

// BatchPut writes multiple key-value pairs in a single multiplexed KRP1 OpBatch frame (falling back to HTTP if needed).
func (c *Client) BatchPut(ctx context.Context, items []BatchPutItem) ([]*KeyValue, error) {
	if len(items) == 0 {
		return nil, nil
	}

	if c.useBinary() {
		reqs := make([]wire.BatchSubReq, len(items))
		for i, it := range items {
			if err := validateKey(it.Key); err != nil {
				return nil, err
			}
			reqs[i] = wire.BatchSubReq{
				OpCode:  wire.OpPut,
				Payload: wire.EncodePutReqWithClient(it.Key, it.Value, it.ExpectedVersion, c.clientID, c.writeSeq.Add(1)),
			}
		}
		st, resp, err := c.binPool.do(ctx, wire.OpBatch, wire.EncodeBatchReq(reqs))
		if err == nil {
			if st != wire.StatusOK {
				return nil, fmt.Errorf("kairo: BatchPut failed (status=%d): %s", st, string(resp))
			}
			subResps, decErr := wire.DecodeBatchResp(resp)
			if decErr != nil {
				return nil, decErr
			}
			out := make([]*KeyValue, len(subResps))
			for i, sr := range subResps {
				kv, kvErr := decodeBinaryKV(items[i].Key, sr.Status, sr.Payload)
				if kvErr != nil {
					return nil, kvErr
				}
				out[i] = kv
			}
			return out, nil
		}
		if !errors.Is(err, errNotBinaryServer) {
			return nil, err
		}
	}

	out := make([]*KeyValue, len(items))
	for i, it := range items {
		kv, err := c.putInternal(ctx, it.Key, it.Value, it.ExpectedVersion)
		if err != nil {
			return nil, err
		}
		out[i] = kv
	}
	return out, nil
}

func extractError(body []byte) (code, msg string) {
	var errResp struct {
		Code  string `json:"code"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &errResp); err == nil && (errResp.Error != "" || errResp.Code != "") {
		return errResp.Code, errResp.Error
	}
	return "", strings.TrimSpace(string(body))
}

func extractErrorMessage(body []byte) string {
	_, msg := extractError(body)
	return msg
}

func isNoLeaderError(body []byte) bool {
	code, msg := extractError(body)
	if code != "" {
		return code == "NOT_LEADER" || code == "NO_LEADER"
	}
	return strings.Contains(msg, "no elected leader")
}
