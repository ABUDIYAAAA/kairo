package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	apispec "github.com/ABUDIYAAAA/kairo/api"
	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
)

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

// NewHandler creates an http.Handler that routes client requests to a NodeBackend.
// Authentication is always enabled and mandatory for all operational endpoints.
func NewHandler(rs NodeBackend, authMgr ...*auth.Manager) http.Handler {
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
    <script src="https://cdn.jsdelivr.net/npm/@scalar/api-reference"></script>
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

	mux.HandleFunc("/get", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		if key == "" {
			writeError(w, http.StatusBadRequest, "key required")
			return
		}

		if r.URL.Query().Get("prefix") == "true" {
			items := rs.ScanPrefix(key)
			var kvs []map[string]any
			for k, item := range items {
				kvs = append(kvs, map[string]any{
					"key":          k,
					"value":        item.Value,
					"version":      item.Version,
					"mod_revision": item.ModRevision,
				})
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"kvs":          kvs,
				"mod_revision": rs.Revision(),
			})
			return
		}

		stale := r.URL.Query().Get("stale") == "true" || r.URL.Query().Get("consistent") == "false"
		var item state.Item
		var err error

		if stale {
			item, err = rs.Get(key)
		} else {
			item, err = rs.ExecuteOrForwardLinearizableGet(key)
		}

		if err != nil {
			switch {
			case errors.Is(err, state.ErrKeyNotFound):
				writeError(w, http.StatusNotFound, "key not found")
			case errors.Is(err, raft.ErrNotLeader):
				writeError(w, http.StatusServiceUnavailable, "cluster has no elected leader")
			default:
				writeError(w, http.StatusInternalServerError, err.Error())
			}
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
			ExpectedVersion *uint64 `json:"expected_version,omitempty"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Key == "" {
			writeError(w, http.StatusBadRequest, "invalid JSON, key required")
			return
		}
		item, err := rs.ExecuteOrForwardPut(req.Key, req.Value, req.ExpectedVersion)
		if err != nil {
			switch {
			case errors.Is(err, state.ErrVersionMismatch):
				writeError(w, http.StatusConflict, "version mismatch")
			case errors.Is(err, state.ErrMemoryLimitExceeded):
				writeError(w, http.StatusInsufficientStorage, "memory limit exceeded: quota exhausted")
			case errors.Is(err, raft.ErrNotLeader):
				writeError(w, http.StatusServiceUnavailable, "cluster has no elected leader")
			default:
				writeError(w, http.StatusInternalServerError, err.Error())
			}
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
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Key == "" {
			writeError(w, http.StatusBadRequest, "invalid JSON, key required")
			return
		}
		item, err := rs.ExecuteOrForwardDelete(req.Key)
		if err != nil {
			switch {
			case errors.Is(err, state.ErrKeyNotFound):
				writeError(w, http.StatusNotFound, "key not found")
			case errors.Is(err, raft.ErrNotLeader):
				writeError(w, http.StatusServiceUnavailable, "cluster has no elected leader")
			default:
				writeError(w, http.StatusInternalServerError, err.Error())
			}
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

	mux.HandleFunc("/snapshot", func(w http.ResponseWriter, r *http.Request) {
		if err := rs.Snapshot(); err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	})

	mux.HandleFunc("/watch", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		if key == "" {
			writeError(w, http.StatusBadRequest, "missing key query param")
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
			switch {
			case errors.Is(err, state.ErrCompacted):
				writeError(w, http.StatusGone, "requested revision has been compacted")
			case errors.Is(err, state.ErrMaxWatchersLimit):
				writeError(w, http.StatusTooManyRequests, "maximum active watchers limit reached")
			default:
				writeError(w, http.StatusInternalServerError, err.Error())
			}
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
		var req struct {
			ID         int    `json:"id"`
			Addr       string `json:"addr"`
			ClientAddr string `json:"client_addr,omitempty"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ID <= 0 || req.Addr == "" {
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
			switch {
			case errors.Is(err, raft.ErrPendingConfChange):
				writeError(w, http.StatusConflict, "another configuration change is already pending commit")
			case errors.Is(err, raft.ErrNodeExists):
				writeError(w, http.StatusConflict, "node already exists in cluster")
			case errors.Is(err, raft.ErrNoCurrentTermEntry):
				writeError(w, http.StatusServiceUnavailable, "leader must commit a current-term entry before membership change")
			default:
				writeError(w, http.StatusInternalServerError, err.Error())
			}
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
		var req struct {
			ID int `json:"id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ID <= 0 {
			writeError(w, http.StatusBadRequest, "valid positive id required")
			return
		}

		cc := storage.ConfChange{
			Type:   storage.ConfPromoteVoter,
			NodeID: req.ID,
		}
		confState, err := rs.ExecuteOrForwardConfChange(r.Context(), cc)
		if err != nil {
			switch {
			case errors.Is(err, raft.ErrLearnerNotCaughtUp):
				writeError(w, http.StatusBadRequest, "learner is not caught up with leader log yet")
			case errors.Is(err, raft.ErrNodeNotFound):
				writeError(w, http.StatusNotFound, "learner node not found")
			case errors.Is(err, raft.ErrPendingConfChange):
				writeError(w, http.StatusConflict, "another configuration change is already pending commit")
			default:
				writeError(w, http.StatusInternalServerError, err.Error())
			}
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
		var req struct {
			ID int `json:"id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ID <= 0 {
			writeError(w, http.StatusBadRequest, "valid positive id required")
			return
		}

		cc := storage.ConfChange{
			Type:   storage.ConfRemoveNode,
			NodeID: req.ID,
		}
		confState, err := rs.ExecuteOrForwardConfChange(r.Context(), cc)
		if err != nil {
			switch {
			case errors.Is(err, raft.ErrNodeNotFound):
				writeError(w, http.StatusNotFound, "node not found in cluster")
			case errors.Is(err, raft.ErrPendingConfChange):
				writeError(w, http.StatusConflict, "another configuration change is already pending commit")
			default:
				writeError(w, http.StatusInternalServerError, err.Error())
			}
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":     "removed",
			"node_id":    req.ID,
			"conf_state": confState,
		})
	})

	var mgr *auth.Manager
	if len(authMgr) > 0 && authMgr[0] != nil {
		mgr = authMgr[0]
	} else {
		mgr = auth.NewStaticManager(auth.DefaultUsername, auth.DefaultPassword)
	}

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

	return mgr.Middleware(metadataMiddleware)
}
