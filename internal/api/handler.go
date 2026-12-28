package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	apispec "github.com/ABUDIYAAAA/kairo/api"
	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
)

const maxHTTPBodyBytes = 16 << 20 // 16 MB upper bound on HTTP JSON request bodies

func decodeBoundedJSON(w http.ResponseWriter, r *http.Request, dst any) (tooLarge bool, err error) {
	r.Body = http.MaxBytesReader(w, r.Body, maxHTTPBodyBytes)
	err = json.NewDecoder(r.Body).Decode(dst)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return true, err
		}
	}
	return false, err
}

func writeForbidden(w http.ResponseWriter, r *http.Request, action, target string) {
	u := auth.UserFromContext(r.Context())
	uname := ""
	if u != nil {
		uname = u.Username
	}
	slog.Warn("audit: authorization denied",
		slog.String("username", uname),
		slog.String("action", action),
		slog.String("target", target),
		slog.String("path", r.URL.Path),
	)
	writeCodedError(w, http.StatusForbidden, "FORBIDDEN", fmt.Sprintf("forbidden: %s not permitted", action))
}

type clientDedupKVService interface {
	ExecuteOrForwardPutWithClient(clientID string, seqNum uint64, key, value string, expectedVersion *uint64) (state.Item, error)
	ExecuteOrForwardDeleteWithClient(clientID string, seqNum uint64, key string) (state.Item, error)
}

type linearizableScanKVService interface {
	ExecuteOrForwardLinearizableScanPrefix(prefix string) (map[string]state.Item, uint64, error)
}

type leaseAndOpsService interface {
	ExecuteOrForwardPutWithOptions(clientID string, seqNum uint64, key, value string, expectedVersion *uint64, ttlMs int64, leaseID uint64) (state.Item, error)
	ExecuteOrForwardLeaseGrant(ttlMs int64) (state.LeaseInfo, error)
	ExecuteOrForwardLeaseKeepAlive(leaseID uint64) (state.LeaseInfo, error)
	ExecuteOrForwardLeaseRevoke(leaseID uint64) error
	ExecuteOrForwardTransferLeader(targetID int) error
	HotBackup() ([]byte, error)
}

type leaseOwnerService interface {
	LeaseTTL(leaseID uint64) (state.LeaseInfo, bool)
	ExecuteOrForwardLeaseGrantWithOwner(ttlMs int64, owner string) (state.LeaseInfo, error)
	ExecuteOrForwardLeaseKeepAliveWithOwner(leaseID uint64, callerOwner string) (state.LeaseInfo, error)
	ExecuteOrForwardLeaseRevokeWithOwner(leaseID uint64, callerOwner string) error
}

type rangeKVService interface {
	Range(opts state.RangeOptions) state.RangeResult
	ExecuteOrForwardLinearizableRange(opts state.RangeOptions) (state.RangeResult, error)
}

type mvccKVService interface {
	GetAtRevision(key string, rev uint64) (state.Item, error)
	RangeAtRevision(opts state.RangeOptions) (state.RangeResult, error)
	CompactMVCC(beforeRev uint64) (int, error)
}

type txnKVService interface {
	ExecuteOrForwardTxn(clientID string, seqNum uint64, txn *state.TxnCommand) (state.TxnResult, error)
}

type authSyncKVService interface {
	ExecuteOrForwardAuthUpsertUser(rec state.AuthUserRecord) error
	ExecuteOrForwardAuthDeleteUser(username string) error
	ExecuteOrForwardAuthRotatePassword(username, newHash string) error
}

// KVService defines the narrow KV and watch surface required by HTTP endpoints.
type KVService interface {
	Get(key string) (state.Item, error)
	ScanPrefix(prefix string) map[string]state.Item
	ExecuteOrForwardLinearizableGet(key string) (state.Item, error)
	ExecuteOrForwardPut(key, value string, expectedVersion *uint64) (state.Item, error)
	ExecuteOrForwardDelete(key string) (state.Item, error)
	Snapshot() error
	Watch(ctx context.Context, key string, prefix bool, sinceRev uint64) (<-chan state.WatchEvent, []state.WatchEvent, func(), error)
	Revision() uint64
	MemoryStats() (int64, int64, state.EvictionPolicy)
}

// ClusterService defines the narrow cluster status, membership, and event surface required by HTTP endpoints.
type ClusterService interface {
	ID() int
	Role() state.Role
	Term() uint64
	Leader() int
	ConfRev() uint64
	PeerHealth() map[int]bool
	Members() (int, uint64, storage.ConfState, map[int]string)
	ClientPeers() map[int]string
	SubscribeClusterEvents() (<-chan raft.ClusterEvent, func())
	ExecuteOrForwardConfChange(ctx context.Context, cc storage.ConfChange) (storage.ConfState, error)
	Meta() *raft.ServerMeta
}

// NodeBackend composes the narrow KV and Cluster seams served by the HTTP API.
type NodeBackend interface {
	KVService
	ClusterService
}

type errorResponse struct {
	Code  string `json:"code,omitempty"`
	Error string `json:"error"`
}

type getResponse struct {
	Key         string `json:"key"`
	Value       string `json:"value"`
	Version     uint64 `json:"version"`
	ModRevision uint64 `json:"mod_revision"`
}

type mutResponse struct {
	Status      string `json:"status"`
	Key         string `json:"key"`
	Value       string `json:"value"`
	Version     uint64 `json:"version"`
	ModRevision uint64 `json:"mod_revision"`
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	b, _ := json.Marshal(payload)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorResponse{Error: msg})
}

func writeCodedError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, errorResponse{Code: code, Error: msg})
}

// writeDomainError maps canonical state and raft domain errors to HTTP status + structured code.
func writeDomainError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, state.ErrKeyNotFound):
		writeCodedError(w, http.StatusNotFound, "KEY_NOT_FOUND", "key not found")
	case errors.Is(err, state.ErrAuthUserNotFound):
		writeCodedError(w, http.StatusNotFound, "USER_NOT_FOUND", err.Error())
	case errors.Is(err, state.ErrCannotDeletePrimaryUser):
		writeCodedError(w, http.StatusBadRequest, "CANNOT_DELETE_ROOT", err.Error())
	case errors.Is(err, state.ErrLeaseNotFound):
		writeCodedError(w, http.StatusNotFound, "LEASE_NOT_FOUND", "lease not found")
	case errors.Is(err, state.ErrLeaseForbidden):
		writeCodedError(w, http.StatusForbidden, "LEASE_FORBIDDEN", "forbidden: lease owned by another user")
	case errors.Is(err, state.ErrInvalidCommand):
		writeCodedError(w, http.StatusBadRequest, "INVALID_COMMAND", err.Error())
	case errors.Is(err, state.ErrVersionMismatch):
		writeCodedError(w, http.StatusConflict, "VERSION_MISMATCH", "version mismatch")
	case errors.Is(err, state.ErrMemoryLimitExceeded):
		writeCodedError(w, http.StatusInsufficientStorage, "MEMORY_LIMIT", "memory limit exceeded: quota exhausted")
	case errors.Is(err, state.ErrCompacted):
		writeCodedError(w, http.StatusGone, "COMPACTED", "requested revision has been compacted")
	case errors.Is(err, state.ErrMaxWatchersLimit):
		writeCodedError(w, http.StatusTooManyRequests, "MAX_WATCHERS", "maximum active watchers limit reached")
	case errors.Is(err, raft.ErrNotLeader):
		writeCodedError(w, http.StatusServiceUnavailable, "NOT_LEADER", "cluster has no elected leader")
	case errors.Is(err, raft.ErrPendingConfChange):
		writeCodedError(w, http.StatusConflict, "PENDING_CONF_CHANGE", "another configuration change is already pending commit")
	case errors.Is(err, raft.ErrNodeExists):
		writeCodedError(w, http.StatusConflict, "NODE_EXISTS", "node already exists in cluster")
	case errors.Is(err, raft.ErrNodeNotFound):
		writeCodedError(w, http.StatusNotFound, "NODE_NOT_FOUND", "node not found in cluster")
	case errors.Is(err, raft.ErrLearnerNotCaughtUp):
		writeCodedError(w, http.StatusBadRequest, "LEARNER_NOT_CAUGHT_UP", "learner is not caught up with leader log yet")
	case errors.Is(err, raft.ErrNoCurrentTermEntry):
		writeCodedError(w, http.StatusServiceUnavailable, "NO_CURRENT_TERM_ENTRY", "leader must commit a current-term entry before membership change")
	default:
		writeCodedError(w, http.StatusInternalServerError, "INTERNAL", err.Error())
	}
}

// NewHandler creates an http.Handler that routes client requests to a NodeBackend.
// Authentication is always enabled and mandatory for all operational endpoints.
func NewHandler(rs NodeBackend, authMgr ...*auth.Manager) http.Handler {
	var mgr *auth.Manager
	if len(authMgr) > 0 && authMgr[0] != nil {
		mgr = authMgr[0]
	} else {
		mgr = auth.NewStaticManager(auth.DefaultUsername, auth.DefaultPassword)
	}

	mux := http.NewServeMux()

	healthHandler := func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	}
	mux.HandleFunc("/healthz", healthHandler)
	mux.HandleFunc("/livez", healthHandler)

	mux.HandleFunc("/openapi.yaml", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/yaml; charset=utf-8")
		_, _ = w.Write(apispec.OpenAPISpec)
	})

	mux.HandleFunc("/docs", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		const scalarHTML = `<!doctype html>
<html>
  <head>
    <title>Kairo Cluster API Documentation</title>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1" />
    <link rel="icon" type="image/svg+xml" href="data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'><text y='.9em' font-size='90'>⚡</text></svg>">
    <style>
      body { margin: 0; padding: 0; }
    </style>
  </head>
  <body>
    <script id="api-reference" data-url="/openapi.yaml"></script>
    <script src="https://cdn.jsdelivr.net/npm/@scalar/api-reference@1.25.66" integrity="sha384-EqAIu1RpTJhOBHT0SCUmFWFzUH83zoitbAVL+5L+6LXHK3nKMIKxzAbQ30sYGNfs" crossorigin="anonymous" referrerpolicy="no-referrer"></script>
  </body>
</html>`
		_, _ = w.Write([]byte(scalarHTML))
	})

	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		var nodeID int
		var role string
		var term, confRev uint64
		var leaderID int
		var peerHealth map[int]bool
		var usedMem, maxMem int64
		var evictionPolicy state.EvictionPolicy

		if rs != nil {
			nodeID = rs.ID()
			role = string(rs.Role())
			term = rs.Term()
			leaderID = rs.Leader()
			confRev = rs.ConfRev()
			peerHealth = rs.PeerHealth()
			usedMem, maxMem, evictionPolicy = rs.MemoryStats()
		}

		writeJSON(w, http.StatusOK, map[string]any{
			"node_id":           nodeID,
			"role":              role,
			"term":              term,
			"leader_id":         leaderID,
			"conf_rev":          confRev,
			"peer_health":       peerHealth,
			"memory_used_bytes": usedMem,
			"memory_max_bytes":  maxMem,
			"eviction_policy":   string(evictionPolicy),
		})
	})

	mux.HandleFunc("/cluster/events", func(w http.ResponseWriter, r *http.Request) {
		if u := auth.UserFromContext(r.Context()); u != nil && !u.CanAdmin() {
			writeForbidden(w, r, "cluster_events", r.URL.Path)
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			writeError(w, http.StatusInternalServerError, "streaming unsupported")
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		flusher.Flush()

		ch, unsub := rs.SubscribeClusterEvents()
		defer unsub()

		// Initial cluster snapshot event (strictly advertised HTTP client addresses)
		leaderID, term, _, _ := rs.Members()
		clientPeers := rs.ClientPeers()
		peersMap := make(map[string]string, len(clientPeers))
		for id, addr := range clientPeers {
			peersMap[strconv.Itoa(id)] = addr
		}
		initEv := raft.ClusterEvent{
			Type:     "init",
			LeaderID: leaderID,
			Term:     term,
			ConfRev:  rs.ConfRev(),
			Peers:    peersMap,
		}
		initData, _ := json.Marshal(initEv)
		_, _ = fmt.Fprintf(w, "event: init\ndata: %s\n\n", initData)
		flusher.Flush()

		for {
			select {
			case <-r.Context().Done():
				return
			case ev, ok := <-ch:
				if !ok {
					return
				}
				data, _ := json.Marshal(ev)
				_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, data)
				flusher.Flush()
			}
		}
	})

	mux.HandleFunc("/range", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		startKey := q.Get("start")
		endKey := q.Get("end")
		cursor := q.Get("cursor")
		keysOnly := q.Get("keys_only") == "true"
		stale := q.Get("stale") == "true" || q.Get("consistent") == "false"
		asBase64 := q.Get("encoding") == "base64"
		var rev uint64
		if rStr := q.Get("rev"); rStr != "" {
			v, err := strconv.ParseUint(rStr, 10, 64)
			if err != nil {
				writeError(w, http.StatusBadRequest, "invalid rev parameter")
				return
			}
			rev = v
		}
		var limit int
		if lStr := q.Get("limit"); lStr != "" {
			v, err := strconv.Atoi(lStr)
			if err != nil || v < 0 {
				writeError(w, http.StatusBadRequest, "invalid limit parameter")
				return
			}
			limit = v
		}

		u := auth.UserFromContext(r.Context())
		if u != nil && startKey != "" && !u.CanRead(startKey) {
			writeForbidden(w, r, "range", startKey)
			return
		}

		rb, ok := rs.(rangeKVService)
		if !ok {
			writeError(w, http.StatusNotImplemented, "range queries unsupported")
			return
		}
		ropts := state.RangeOptions{
			StartKey: startKey,
			EndKey:   endKey,
			Cursor:   cursor,
			Limit:    limit,
			KeysOnly: keysOnly,
			Rev:      rev,
		}
		if u != nil {
			ropts.Filter = u.CanRead
		}
		var (
			res state.RangeResult
			err error
		)
		if rev > 0 {
			if ms, ok := rs.(mvccKVService); ok {
				res, err = ms.RangeAtRevision(ropts)
				if err != nil {
					writeDomainError(w, err)
					return
				}
			} else {
				writeError(w, http.StatusNotImplemented, "MVCC revision queries unsupported")
				return
			}
		} else if stale {
			res = rb.Range(ropts)
		} else {
			res, err = rb.ExecuteOrForwardLinearizableRange(ropts)
			if err != nil {
				writeDomainError(w, err)
				return
			}
		}

		kvs := make([]map[string]any, 0, len(res.Entries))
		for _, e := range res.Entries {
			if u != nil && !u.CanRead(e.Key) {
				continue
			}
			row := map[string]any{
				"key":          e.Key,
				"version":      e.Item.Version,
				"mod_revision": e.Item.ModRevision,
			}
			if !keysOnly {
				if asBase64 {
					row["value_base64"] = base64.StdEncoding.EncodeToString([]byte(e.Item.Value))
				} else {
					row["value"] = e.Item.Value
				}
			}
			kvs = append(kvs, row)
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"kvs":          kvs,
			"mod_revision": res.Revision,
			"more":         res.More,
			"next_cursor":  res.NextCursor,
		})
	})

	mux.HandleFunc("/get", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		if key == "" {
			writeError(w, http.StatusBadRequest, "key required")
			return
		}
		u := auth.UserFromContext(r.Context())
		if u != nil && !u.CanRead(key) {
			writeForbidden(w, r, "read", key)
			return
		}

		stale := r.URL.Query().Get("stale") == "true" || r.URL.Query().Get("consistent") == "false"
		asBase64 := r.URL.Query().Get("encoding") == "base64"

		if r.URL.Query().Get("prefix") == "true" {
			if rb, ok := rs.(rangeKVService); ok {
				keysOnly := r.URL.Query().Get("keys_only") == "true"
				cursor := r.URL.Query().Get("cursor")
				var limit int
				if lStr := r.URL.Query().Get("limit"); lStr != "" {
					if v, err := strconv.Atoi(lStr); err == nil && v >= 0 {
						limit = v
					}
				}
				ropts := state.RangeOptions{
					StartKey: key,
					EndKey:   state.PrefixEnd(key),
					Cursor:   cursor,
					Limit:    limit,
					KeysOnly: keysOnly,
				}
				if u != nil {
					ropts.Filter = u.CanRead
				}
				var (
					res state.RangeResult
					err error
				)
				if stale {
					res = rb.Range(ropts)
				} else {
					res, err = rb.ExecuteOrForwardLinearizableRange(ropts)
					if err != nil {
						writeDomainError(w, err)
						return
					}
				}
				kvs := make([]map[string]any, 0, len(res.Entries))
				for _, e := range res.Entries {
					if u != nil && !u.CanRead(e.Key) {
						continue
					}
					row := map[string]any{
						"key":          e.Key,
						"version":      e.Item.Version,
						"mod_revision": e.Item.ModRevision,
					}
					if !keysOnly {
						if asBase64 {
							row["value_base64"] = base64.StdEncoding.EncodeToString([]byte(e.Item.Value))
						} else {
							row["value"] = e.Item.Value
						}
					}
					kvs = append(kvs, row)
				}
				writeJSON(w, http.StatusOK, map[string]any{
					"kvs":          kvs,
					"mod_revision": res.Revision,
					"more":         res.More,
					"next_cursor":  res.NextCursor,
				})
				return
			}

			var (
				items map[string]state.Item
				rev   uint64
				err   error
			)
			if !stale {
				if ls, ok := rs.(linearizableScanKVService); ok {
					items, rev, err = ls.ExecuteOrForwardLinearizableScanPrefix(key)
				} else {
					items = rs.ScanPrefix(key)
					rev = rs.Revision()
				}
			} else {
				items = rs.ScanPrefix(key)
				rev = rs.Revision()
			}
			if err != nil {
				writeDomainError(w, err)
				return
			}
			var kvs []map[string]any
			for k, item := range items {
				if u != nil && !u.CanRead(k) {
					continue
				}
				kvs = append(kvs, map[string]any{
					"key":          k,
					"value":        item.Value,
					"version":      item.Version,
					"mod_revision": item.ModRevision,
				})
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"kvs":          kvs,
				"mod_revision": rev,
			})
			return
		}

		var rev uint64
		if rStr := r.URL.Query().Get("rev"); rStr != "" {
			v, parseErr := strconv.ParseUint(rStr, 10, 64)
			if parseErr != nil {
				writeError(w, http.StatusBadRequest, "invalid rev parameter")
				return
			}
			rev = v
		}
		var item state.Item
		var err error

		if rev > 0 {
			if ms, ok := rs.(mvccKVService); ok {
				item, err = ms.GetAtRevision(key, rev)
			} else {
				writeError(w, http.StatusNotImplemented, "MVCC revision queries unsupported")
				return
			}
		} else if stale {
			item, err = rs.Get(key)
		} else {
			item, err = rs.ExecuteOrForwardLinearizableGet(key)
		}

		if err != nil {
			writeDomainError(w, err)
			return
		}
		if asBase64 {
			writeJSON(w, http.StatusOK, map[string]any{
				"key":          key,
				"value_base64": base64.StdEncoding.EncodeToString([]byte(item.Value)),
				"version":      item.Version,
				"mod_revision": item.ModRevision,
			})
			return
		}
		writeJSON(w, http.StatusOK, getResponse{
			Key:         key,
			Value:       item.Value,
			Version:     item.Version,
			ModRevision: item.ModRevision,
		})
	})

	mux.HandleFunc("/put", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		var req struct {
			Key             string  `json:"key"`
			Value           string  `json:"value"`
			ValueBase64     string  `json:"value_base64,omitempty"`
			ExpectedVersion *uint64 `json:"expected_version,omitempty"`
			TTLMs           int64   `json:"ttl_ms,omitempty"`
			LeaseID         uint64  `json:"lease_id,omitempty"`
		}
		if tooLarge, err := decodeBoundedJSON(w, r, &req); tooLarge {
			writeCodedError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
			return
		} else if err != nil || req.Key == "" {
			writeError(w, http.StatusBadRequest, "invalid JSON, key required")
			return
		}
		if req.ValueBase64 != "" {
			rawBytes, decErr := base64.StdEncoding.DecodeString(req.ValueBase64)
			if decErr != nil {
				writeError(w, http.StatusBadRequest, "invalid value_base64 encoding")
				return
			}
			req.Value = string(rawBytes)
		}
		if u := auth.UserFromContext(r.Context()); u != nil && !u.CanWrite(req.Key) {
			writeForbidden(w, r, "write", req.Key)
			return
		}
		clientID, seqNum, hdrErr := parseClientDedupHeaders(r)
		if hdrErr != nil {
			writeError(w, http.StatusBadRequest, hdrErr.Error())
			return
		}
		var (
			item state.Item
			err  error
		)
		if req.LeaseID != 0 {
			if u := auth.UserFromContext(r.Context()); u != nil && !u.CanAdmin() {
				if lo, ok := rs.(leaseOwnerService); ok {
					info, found := lo.LeaseTTL(req.LeaseID)
					if !found {
						writeCodedError(w, http.StatusNotFound, "LEASE_NOT_FOUND", "lease not found")
						return
					}
					if info.Owner != u.Username {
						writeForbidden(w, r, "put_attach_lease", req.Key)
						return
					}
				}
			}
		}
		if (req.TTLMs > 0 || req.LeaseID > 0) {
			if ls, ok := rs.(leaseAndOpsService); ok {
				item, err = ls.ExecuteOrForwardPutWithOptions(clientID, seqNum, req.Key, req.Value, req.ExpectedVersion, req.TTLMs, req.LeaseID)
			} else {
				writeError(w, http.StatusNotImplemented, "TTL/lease unsupported")
				return
			}
		} else if clientID != "" && seqNum > 0 {
			if db, ok := rs.(clientDedupKVService); ok {
				item, err = db.ExecuteOrForwardPutWithClient(clientID, seqNum, req.Key, req.Value, req.ExpectedVersion)
			} else {
				item, err = rs.ExecuteOrForwardPut(req.Key, req.Value, req.ExpectedVersion)
			}
		} else {
			item, err = rs.ExecuteOrForwardPut(req.Key, req.Value, req.ExpectedVersion)
		}
		if err != nil {
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, mutResponse{
			Status:      "ok",
			Key:         req.Key,
			Value:       item.Value,
			Version:     item.Version,
			ModRevision: item.ModRevision,
		})
	})

	mux.HandleFunc("/delete", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		var req struct {
			Key string `json:"key"`
		}
		if tooLarge, err := decodeBoundedJSON(w, r, &req); tooLarge {
			writeCodedError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
			return
		} else if err != nil || req.Key == "" {
			writeError(w, http.StatusBadRequest, "invalid JSON, key required")
			return
		}
		if u := auth.UserFromContext(r.Context()); u != nil && !u.CanWrite(req.Key) {
			writeForbidden(w, r, "delete", req.Key)
			return
		}
		clientID, seqNum, hdrErr := parseClientDedupHeaders(r)
		if hdrErr != nil {
			writeError(w, http.StatusBadRequest, hdrErr.Error())
			return
		}
		var (
			item state.Item
			err  error
		)
		if clientID != "" && seqNum > 0 {
			if db, ok := rs.(clientDedupKVService); ok {
				item, err = db.ExecuteOrForwardDeleteWithClient(clientID, seqNum, req.Key)
			} else {
				item, err = rs.ExecuteOrForwardDelete(req.Key)
			}
		} else {
			item, err = rs.ExecuteOrForwardDelete(req.Key)
		}
		if err != nil {
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, mutResponse{
			Status:      "deleted",
			Key:         req.Key,
			Value:       item.Value,
			Version:     item.Version,
			ModRevision: item.ModRevision,
		})
	})

	mux.HandleFunc("/txn", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		tb, ok := rs.(txnKVService)
		if !ok {
			writeError(w, http.StatusNotImplemented, "transactions not supported by backend")
			return
		}
		type httpTxnCompare struct {
			Key         string                 `json:"key"`
			Target      state.TxnCompareTarget `json:"target"`
			Op          state.TxnCompareOp     `json:"op"`
			Version     uint64                 `json:"version,omitempty"`
			ModRevision uint64                 `json:"mod_revision,omitempty"`
			Value       string                 `json:"value,omitempty"`
			ValueBase64 string                 `json:"value_base64,omitempty"`
			Exists      bool                   `json:"exists,omitempty"`
			LeaseID     uint64                 `json:"lease_id,omitempty"`
		}
		type httpTxnOp struct {
			Op              state.OpType `json:"op"`
			Key             string       `json:"key"`
			Value           string       `json:"value,omitempty"`
			ValueBase64     string       `json:"value_base64,omitempty"`
			ExpectedVersion *uint64      `json:"expected_version,omitempty"`
			TTLMs           int64        `json:"ttl_ms,omitempty"`
			LeaseID         uint64       `json:"lease_id,omitempty"`
		}
		var req struct {
			If   []httpTxnCompare `json:"if"`
			Then []httpTxnOp      `json:"then"`
			Else []httpTxnOp      `json:"else"`
		}
		if tooLarge, err := decodeBoundedJSON(w, r, &req); tooLarge {
			writeCodedError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
			return
		} else if err != nil {
			writeError(w, http.StatusBadRequest, "invalid JSON")
			return
		}

		u := auth.UserFromContext(r.Context())
		cmps := make([]state.TxnCompare, len(req.If))
		for i, c := range req.If {
			if u != nil && !u.CanRead(c.Key) {
				writeForbidden(w, r, "txn_if", c.Key)
				return
			}
			val := c.Value
			if c.ValueBase64 != "" {
				raw, decErr := base64.StdEncoding.DecodeString(c.ValueBase64)
				if decErr != nil {
					writeError(w, http.StatusBadRequest, "invalid value_base64 in txn.if")
					return
				}
				val = string(raw)
			}
			cmps[i] = state.TxnCompare{
				Key:         c.Key,
				Target:      c.Target,
				Op:          c.Op,
				Version:     c.Version,
				ModRevision: c.ModRevision,
				Value:       val,
				Exists:      c.Exists,
				LeaseID:     c.LeaseID,
			}
		}

		convertOps := func(in []httpTxnOp) ([]state.TxnOp, bool) {
			out := make([]state.TxnOp, len(in))
			for i, o := range in {
				if u != nil {
					if o.Op == state.OpGet {
						if !u.CanRead(o.Key) {
							writeForbidden(w, r, "txn_get", o.Key)
							return nil, false
						}
					} else if !u.CanWrite(o.Key) {
						writeForbidden(w, r, "txn_write", o.Key)
						return nil, false
					}
					if o.Op == state.OpPut && o.LeaseID != 0 && !u.CanAdmin() {
						if lo, ok := rs.(leaseOwnerService); ok {
							info, found := lo.LeaseTTL(o.LeaseID)
							if !found {
								writeCodedError(w, http.StatusNotFound, "LEASE_NOT_FOUND", "lease not found")
								return nil, false
							}
							if info.Owner != u.Username {
								writeForbidden(w, r, "txn_attach_lease", o.Key)
								return nil, false
							}
						}
					}
				}
				val := o.Value
				if o.ValueBase64 != "" {
					raw, decErr := base64.StdEncoding.DecodeString(o.ValueBase64)
					if decErr != nil {
						writeError(w, http.StatusBadRequest, "invalid value_base64 in txn op")
						return nil, false
					}
					val = string(raw)
				}
				out[i] = state.TxnOp{
					Op:              o.Op,
					Key:             o.Key,
					Value:           val,
					ExpectedVersion: o.ExpectedVersion,
					TTLMs:           o.TTLMs,
					LeaseID:         o.LeaseID,
				}
			}
			return out, true
		}

		thenOps, ok := convertOps(req.Then)
		if !ok {
			return
		}
		elseOps, ok := convertOps(req.Else)
		if !ok {
			return
		}

		clientID, seqNum, hdrErr := parseClientDedupHeaders(r)
		if hdrErr != nil {
			writeError(w, http.StatusBadRequest, hdrErr.Error())
			return
		}

		res, err := tb.ExecuteOrForwardTxn(clientID, seqNum, &state.TxnCommand{
			If:   cmps,
			Then: thenOps,
			Else: elseOps,
		})
		if err != nil {
			writeDomainError(w, err)
			return
		}

		useBase64 := r.URL.Query().Get("encoding") == "base64"
		type httpTxnOpResult struct {
			Op          state.OpType `json:"op"`
			Key         string       `json:"key"`
			Found       bool         `json:"found"`
			Value       string       `json:"value,omitempty"`
			ValueBase64 string       `json:"value_base64,omitempty"`
			Version     uint64       `json:"version,omitempty"`
			ModRevision uint64       `json:"mod_revision,omitempty"`
		}
		outResults := make([]httpTxnOpResult, len(res.Results))
		for i, rr := range res.Results {
			itemResp := httpTxnOpResult{
				Op:          rr.Op,
				Key:         rr.Key,
				Found:       rr.Found,
				Version:     rr.Item.Version,
				ModRevision: rr.Item.ModRevision,
			}
			if rr.Found {
				if useBase64 {
					itemResp.ValueBase64 = base64.StdEncoding.EncodeToString([]byte(rr.Item.Value))
				} else {
					itemResp.Value = rr.Item.Value
				}
			}
			outResults[i] = itemResp
		}

		writeJSON(w, http.StatusOK, map[string]any{
			"succeeded": res.Succeeded,
			"revision":  res.Revision,
			"results":   outResults,
		})
	})

	mux.HandleFunc("/compact", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		if u := auth.UserFromContext(r.Context()); u != nil && !u.CanAdmin() {
			writeForbidden(w, r, "compact", r.URL.Path)
			return
		}
		ms, ok := rs.(mvccKVService)
		if !ok {
			writeError(w, http.StatusNotImplemented, "MVCC compaction unsupported")
			return
		}
		var req struct {
			Revision uint64 `json:"revision"`
		}
		if tooLarge, err := decodeBoundedJSON(w, r, &req); tooLarge {
			writeCodedError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
			return
		} else if err != nil || req.Revision == 0 {
			writeError(w, http.StatusBadRequest, "invalid JSON, revision > 0 required")
			return
		}
		dropped, err := ms.CompactMVCC(req.Revision)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":             "compacted",
			"compacted_revision": req.Revision,
			"dropped_versions":   dropped,
		})
	})

	mux.HandleFunc("/snapshot", func(w http.ResponseWriter, r *http.Request) {
		if u := auth.UserFromContext(r.Context()); u != nil && !u.CanAdmin() {
			writeForbidden(w, r, "snapshot", r.URL.Path)
			return
		}
		if err := rs.Snapshot(); err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	})

	mux.HandleFunc("/backup", func(w http.ResponseWriter, r *http.Request) {
		if u := auth.UserFromContext(r.Context()); u != nil && !u.CanAdmin() {
			writeForbidden(w, r, "backup", r.URL.Path)
			return
		}
		type streamingBackupService interface {
			WriteHotBackup(w io.Writer) error
		}
		if sb, ok := rs.(streamingBackupService); ok {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
			_ = sb.WriteHotBackup(w)
			return
		}
		ls, ok := rs.(leaseAndOpsService)
		if !ok {
			writeError(w, http.StatusNotImplemented, "hot backup unsupported")
			return
		}
		raw, err := ls.HotBackup()
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(raw)
	})

	mux.HandleFunc("/lease/grant", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		if u := auth.UserFromContext(r.Context()); u != nil && !u.CanWriteAny() {
			writeForbidden(w, r, "lease_grant", r.URL.Path)
			return
		}
		var req struct {
			TTLMs int64 `json:"ttl_ms"`
		}
		if tooLarge, err := decodeBoundedJSON(w, r, &req); tooLarge {
			writeCodedError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
			return
		} else if err != nil || req.TTLMs <= 0 {
			writeError(w, http.StatusBadRequest, "invalid JSON, ttl_ms > 0 required")
			return
		}
		ls, ok := rs.(leaseAndOpsService)
		if !ok {
			writeError(w, http.StatusNotImplemented, "leases unsupported")
			return
		}
		u := auth.UserFromContext(r.Context())
		owner := ""
		if u != nil {
			owner = u.Username
		}
		var (
			info state.LeaseInfo
			err  error
		)
		if lo, ok := rs.(leaseOwnerService); ok {
			info, err = lo.ExecuteOrForwardLeaseGrantWithOwner(req.TTLMs, owner)
		} else {
			info, err = ls.ExecuteOrForwardLeaseGrant(req.TTLMs)
		}
		if err != nil {
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, info)
	})

	mux.HandleFunc("/lease/keepalive", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		u := auth.UserFromContext(r.Context())
		if u != nil && !u.CanWriteAny() {
			writeForbidden(w, r, "lease_keepalive", r.URL.Path)
			return
		}
		var req struct {
			LeaseID uint64 `json:"lease_id"`
		}
		if tooLarge, err := decodeBoundedJSON(w, r, &req); tooLarge {
			writeCodedError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
			return
		} else if err != nil || req.LeaseID == 0 {
			writeError(w, http.StatusBadRequest, "invalid JSON, lease_id required")
			return
		}
		ls, ok := rs.(leaseAndOpsService)
		if !ok {
			writeError(w, http.StatusNotImplemented, "leases unsupported")
			return
		}
		caller := ""
		if u != nil && !u.CanAdmin() {
			caller = u.Username
		}
		var (
			info state.LeaseInfo
			err  error
		)
		if lo, ok := rs.(leaseOwnerService); ok {
			info, err = lo.ExecuteOrForwardLeaseKeepAliveWithOwner(req.LeaseID, caller)
		} else {
			info, err = ls.ExecuteOrForwardLeaseKeepAlive(req.LeaseID)
		}
		if err != nil {
			if errors.Is(err, state.ErrLeaseNotFound) {
				writeCodedError(w, http.StatusNotFound, "LEASE_NOT_FOUND", err.Error())
				return
			}
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, info)
	})

	mux.HandleFunc("/lease/revoke", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		u := auth.UserFromContext(r.Context())
		if u != nil && !u.CanWriteAny() {
			writeForbidden(w, r, "lease_revoke", r.URL.Path)
			return
		}
		var req struct {
			LeaseID uint64 `json:"lease_id"`
		}
		if tooLarge, err := decodeBoundedJSON(w, r, &req); tooLarge {
			writeCodedError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
			return
		} else if err != nil || req.LeaseID == 0 {
			writeError(w, http.StatusBadRequest, "invalid JSON, lease_id required")
			return
		}
		ls, ok := rs.(leaseAndOpsService)
		if !ok {
			writeError(w, http.StatusNotImplemented, "leases unsupported")
			return
		}
		caller := ""
		if u != nil && !u.CanAdmin() {
			caller = u.Username
		}
		var err error
		if lo, ok := rs.(leaseOwnerService); ok {
			err = lo.ExecuteOrForwardLeaseRevokeWithOwner(req.LeaseID, caller)
		} else {
			err = ls.ExecuteOrForwardLeaseRevoke(req.LeaseID)
		}
		if err != nil {
			if errors.Is(err, state.ErrLeaseNotFound) {
				writeCodedError(w, http.StatusNotFound, "LEASE_NOT_FOUND", err.Error())
				return
			}
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "revoked", "lease_id": req.LeaseID})
	})

	mux.HandleFunc("/cluster/transfer-leader", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		if u := auth.UserFromContext(r.Context()); u != nil && !u.CanAdmin() {
			writeForbidden(w, r, "transfer_leader", r.URL.Path)
			return
		}
		var req struct {
			TargetID int `json:"target_id"`
		}
		if r.ContentLength > 0 {
			if tooLarge, err := decodeBoundedJSON(w, r, &req); tooLarge {
				writeCodedError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
				return
			} else if err != nil {
				writeError(w, http.StatusBadRequest, "invalid JSON")
				return
			}
		}
		ls, ok := rs.(leaseAndOpsService)
		if !ok {
			writeError(w, http.StatusNotImplemented, "leadership transfer unsupported")
			return
		}
		if err := ls.ExecuteOrForwardTransferLeader(req.TargetID); err != nil {
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "transferring", "target_id": req.TargetID})
	})

	mux.HandleFunc("/watch", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		if key == "" {
			writeError(w, http.StatusBadRequest, "missing key query param")
			return
		}
		if u := auth.UserFromContext(r.Context()); u != nil && !u.CanRead(key) {
			writeForbidden(w, r, "watch", key)
			return
		}

		prefix := r.URL.Query().Get("prefix") == "true"
		stream := r.URL.Query().Get("stream") != "false"
		progress := r.URL.Query().Get("progress") == "true"

		var sinceRev uint64
		if sRevStr := r.URL.Query().Get("since_rev"); sRevStr != "" {
			if parsed, err := strconv.ParseUint(sRevStr, 10, 64); err == nil {
				sinceRev = parsed
			}
		}

		eventsCh, replayed, cancel, err := rs.Watch(r.Context(), key, prefix, sinceRev)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		defer cancel()

		if !stream {
			var ev state.WatchEvent
			if len(replayed) > 0 {
				ev = replayed[0]
			} else {
				select {
				case ev = <-eventsCh:
				case <-r.Context().Done():
					return
				}
			}
			writeJSON(w, http.StatusOK, ev)
			return
		}

		flusher, ok := w.(http.Flusher)
		if !ok {
			writeError(w, http.StatusInternalServerError, "streaming unsupported")
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		flusher.Flush()

		for _, ev := range replayed {
			data, _ := json.Marshal(ev)
			_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, data)
			flusher.Flush()
		}

		keepAliveTicker := time.NewTicker(15 * time.Second)
		defer keepAliveTicker.Stop()

		for {
			select {
			case <-r.Context().Done():
				return
			case <-keepAliveTicker.C:
				if progress {
					progEv := state.WatchEvent{
						Type:        state.EventProgress,
						ModRevision: rs.Revision(),
					}
					data, _ := json.Marshal(progEv)
					if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", progEv.Type, data); err != nil {
						return
					}
				} else {
					if _, err := fmt.Fprintf(w, ": keepalive\n\n"); err != nil {
						return
					}
				}
				flusher.Flush()
			case ev, ok := <-eventsCh:
				if !ok {
					return
				}
				data, _ := json.Marshal(ev)
				if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, data); err != nil {
					return
				}
				flusher.Flush()
				if ev.Type == state.EventError {
					return
				}
			}
		}
	})

	mux.HandleFunc("/members", func(w http.ResponseWriter, r *http.Request) {
		leaderID, term, confState, peers := rs.Members()
		writeJSON(w, http.StatusOK, map[string]any{
			"leader_id":    leaderID,
			"term":         term,
			"conf_rev":     rs.ConfRev(),
			"voters":       confState.Voters,
			"learners":     confState.Learners,
			"peers":        peers,
			"client_peers": rs.ClientPeers(),
			"peer_health":  rs.PeerHealth(),
		})
	})

	mux.HandleFunc("/member/add", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		if u := auth.UserFromContext(r.Context()); u != nil && !u.CanAdmin() {
			writeForbidden(w, r, "member_add", r.URL.Path)
			return
		}
		var req struct {
			ID         int    `json:"id"`
			Addr       string `json:"addr"`
			ClientAddr string `json:"client_addr,omitempty"`
		}
		if tooLarge, err := decodeBoundedJSON(w, r, &req); tooLarge {
			writeCodedError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
			return
		} else if err != nil || req.ID <= 0 || req.Addr == "" {
			writeError(w, http.StatusBadRequest, "valid positive id and addr required")
			return
		}

		cc := storage.ConfChange{
			Type:       storage.ConfAddLearner,
			NodeID:     req.ID,
			Addr:       req.Addr,
			ClientAddr: req.ClientAddr,
		}
		confState, err := rs.ExecuteOrForwardConfChange(r.Context(), cc)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":     "learner_added",
			"node_id":    req.ID,
			"conf_state": confState,
		})
	})

	mux.HandleFunc("/member/promote", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		if u := auth.UserFromContext(r.Context()); u != nil && !u.CanAdmin() {
			writeForbidden(w, r, "member_promote", r.URL.Path)
			return
		}
		var req struct {
			ID int `json:"id"`
		}
		if tooLarge, err := decodeBoundedJSON(w, r, &req); tooLarge {
			writeCodedError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
			return
		} else if err != nil || req.ID <= 0 {
			writeError(w, http.StatusBadRequest, "valid positive id required")
			return
		}

		cc := storage.ConfChange{
			Type:   storage.ConfPromoteVoter,
			NodeID: req.ID,
		}
		confState, err := rs.ExecuteOrForwardConfChange(r.Context(), cc)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":     "promoted",
			"node_id":    req.ID,
			"conf_state": confState,
		})
	})

	mux.HandleFunc("/member/remove", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		if u := auth.UserFromContext(r.Context()); u != nil && !u.CanAdmin() {
			writeForbidden(w, r, "member_remove", r.URL.Path)
			return
		}
		var req struct {
			ID int `json:"id"`
		}
		if tooLarge, err := decodeBoundedJSON(w, r, &req); tooLarge {
			writeCodedError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
			return
		} else if err != nil || req.ID <= 0 {
			writeError(w, http.StatusBadRequest, "valid positive id required")
			return
		}

		cc := storage.ConfChange{
			Type:   storage.ConfRemoveNode,
			NodeID: req.ID,
		}
		confState, err := rs.ExecuteOrForwardConfChange(r.Context(), cc)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":     "removed",
			"node_id":    req.ID,
			"conf_state": confState,
		})
	})

	mux.HandleFunc("/auth/users", func(w http.ResponseWriter, r *http.Request) {
		if u := auth.UserFromContext(r.Context()); u != nil && !u.CanAdmin() {
			writeForbidden(w, r, "auth_users", r.URL.Path)
			return
		}
		switch r.Method {
		case http.MethodGet:
			writeJSON(w, http.StatusOK, map[string]any{"users": mgr.ListUsers()})
		case http.MethodPost:
			var req struct {
				Username string    `json:"username"`
				Password string    `json:"password"`
				Role     auth.Role `json:"role"`
				Prefixes []string  `json:"prefixes,omitempty"`
			}
			if tooLarge, err := decodeBoundedJSON(w, r, &req); tooLarge {
				writeCodedError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
				return
			} else if err != nil {
				writeError(w, http.StatusBadRequest, "invalid JSON")
				return
			}
			if as, ok := rs.(authSyncKVService); ok {
				username := strings.TrimSpace(req.Username)
				if username == "" {
					writeError(w, http.StatusBadRequest, "auth: username cannot be empty")
					return
				}
				if strings.TrimSpace(req.Password) == "" {
					writeError(w, http.StatusBadRequest, "auth: password cannot be empty")
					return
				}
				if !auth.ValidRole(req.Role) {
					writeError(w, http.StatusBadRequest, auth.ErrInvalidRole.Error())
					return
				}
				hash, hashErr := auth.HashPassword(req.Password)
				if hashErr != nil {
					if errors.Is(hashErr, auth.ErrAuthSaturated) {
						w.Header().Set("Retry-After", "1")
						writeCodedError(w, http.StatusTooManyRequests, "AUTH_SATURATED", hashErr.Error())
						return
					}
					writeError(w, http.StatusInternalServerError, hashErr.Error())
					return
				}
				rec := state.AuthUserRecord{
					Username:     username,
					PasswordHash: hash,
					Role:         string(req.Role),
					Prefixes:     append([]string(nil), req.Prefixes...),
					CreatedAt:    time.Now().UTC(),
				}
				if err := as.ExecuteOrForwardAuthUpsertUser(rec); err != nil {
					writeDomainError(w, err)
					return
				}
			} else if err := mgr.UpsertUser(req.Username, req.Password, req.Role, req.Prefixes); err != nil {
				if errors.Is(err, auth.ErrAuthSaturated) {
					w.Header().Set("Retry-After", "1")
					writeCodedError(w, http.StatusTooManyRequests, "AUTH_SATURATED", err.Error())
					return
				}
				writeError(w, http.StatusBadRequest, err.Error())
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "username": req.Username, "role": req.Role})
		case http.MethodDelete:
			var req struct {
				Username string `json:"username"`
			}
			if tooLarge, err := decodeBoundedJSON(w, r, &req); tooLarge {
				writeCodedError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
				return
			} else if err != nil || req.Username == "" {
				writeError(w, http.StatusBadRequest, "username required")
				return
			}
			if as, ok := rs.(authSyncKVService); ok {
				if err := as.ExecuteOrForwardAuthDeleteUser(req.Username); err != nil {
					writeDomainError(w, err)
					return
				}
			} else if err := mgr.DeleteUser(req.Username); err != nil {
				if errors.Is(err, auth.ErrUserNotFound) {
					writeError(w, http.StatusNotFound, err.Error())
					return
				}
				writeError(w, http.StatusBadRequest, err.Error())
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"status": "deleted", "username": req.Username})
		default:
			writeError(w, http.StatusMethodNotAllowed, "GET, POST, or DELETE required")
		}
	})

	mux.HandleFunc("/auth/rotate", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		if u := auth.UserFromContext(r.Context()); u != nil && !u.CanAdmin() {
			writeForbidden(w, r, "auth_rotate", r.URL.Path)
			return
		}
		var req struct {
			Username    string `json:"username"`
			NewPassword string `json:"new_password"`
		}
		if tooLarge, err := decodeBoundedJSON(w, r, &req); tooLarge {
			writeCodedError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
			return
		} else if err != nil || req.NewPassword == "" {
			writeError(w, http.StatusBadRequest, "new_password required")
			return
		}
		if req.Username == "" {
			req.Username = mgr.Username()
		}
		if as, ok := rs.(authSyncKVService); ok {
			hash, hashErr := auth.HashPassword(req.NewPassword)
			if hashErr != nil {
				if errors.Is(hashErr, auth.ErrAuthSaturated) {
					w.Header().Set("Retry-After", "1")
					writeCodedError(w, http.StatusTooManyRequests, "AUTH_SATURATED", hashErr.Error())
					return
				}
				writeError(w, http.StatusInternalServerError, hashErr.Error())
				return
			}
			if err := as.ExecuteOrForwardAuthRotatePassword(req.Username, hash); err != nil {
				writeDomainError(w, err)
				return
			}
		} else if err := mgr.RotatePassword(req.Username, req.NewPassword); err != nil {
			if errors.Is(err, auth.ErrAuthSaturated) {
				w.Header().Set("Retry-After", "1")
				writeCodedError(w, http.StatusTooManyRequests, "AUTH_SATURATED", err.Error())
				return
			}
			if errors.Is(err, auth.ErrUserNotFound) {
				writeError(w, http.StatusNotFound, err.Error())
				return
			}
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "rotated", "username": req.Username})
	})

	registerObservabilityRoutes(mux, rs)

	metadataMiddleware := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rs != nil {
			meta := rs.Meta()
			hdr := w.Header()
			hdr.Set("X-Kairo-Leader-Id", strconv.Itoa(meta.LeaderID))
			hdr.Set("X-Kairo-Term", strconv.FormatUint(meta.Term, 10))
			hdr.Set("X-Kairo-Conf-Rev", strconv.FormatUint(meta.ConfRev, 10))
			if meta.Role == state.Leader && meta.ActivePeersHeader != "" {
				hdr.Set("X-Kairo-Active-Peers", meta.ActivePeersHeader)
			}
		}
		mux.ServeHTTP(w, r)
	})

	return tracingAndMetricsMiddleware(mgr.Middleware(metadataMiddleware))
}

func parseClientDedupHeaders(r *http.Request) (string, uint64, error) {
	clientID := strings.TrimSpace(r.Header.Get("X-Kairo-Client-Id"))
	seqStr := strings.TrimSpace(r.Header.Get("X-Kairo-Seq-Num"))
	if seqStr == "" {
		return "", 0, nil
	}
	seqNum, err := strconv.ParseUint(seqStr, 10, 64)
	if err != nil {
		return "", 0, fmt.Errorf("invalid X-Kairo-Seq-Num header")
	}
	if clientID == "" {
		return "", 0, nil
	}
	return clientID, seqNum, nil
}
