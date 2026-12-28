package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/metrics"
)

var copyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 32*1024)
		return &b
	},
}

// Router handles path-based L7 routing across the Kairo cluster.
type Router struct {
	tracker *ClusterTracker
	authMgr *auth.Manager
}

// NewRouter creates a new L7 reverse proxy router with auth credentials (defaults to kairo / kairo-secret).
func NewRouter(tracker *ClusterTracker, creds ...string) *Router {
	user := auth.DefaultUsername
	pass := auth.DefaultPassword
	if len(creds) > 0 && creds[0] != "" {
		user = creds[0]
	}
	if len(creds) > 1 && creds[1] != "" {
		pass = creds[1]
	}
	return &Router{
		tracker: tracker,
		authMgr: auth.NewStaticManager(user, pass),
	}
}

func (rt *Router) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Kairo-Protocol", "kairo/1.0")

	path := r.URL.Path

	// Local proxy health probes respond directly without hitting backend nodes
	if path == "/healthz" || path == "/livez" || path == "/proxy/healthz" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
		return
	}

	// Proxy-local inspection & Prometheus metrics endpoints validate against the proxy's own auth manager.
	if path == "/proxy/status" || path == "/proxy/nodes" {
		rt.authMgr.Middleware(http.HandlerFunc(rt.handleProxyStatus)).ServeHTTP(w, r)
		return
	}
	if path == "/proxy/metrics" || path == "/metrics" {
		rt.authMgr.Middleware(http.HandlerFunc(rt.handleProxyMetrics)).ServeHTTP(w, r)
		return
	}

	// Enforce per-client-IP rate limiting at the proxy edge before touching backend nodes.
	if rt.authMgr.IsRateLimited(r.RemoteAddr) {
		writeProxyError(w, http.StatusTooManyRequests, "RATE_LIMITED", "too many failed authentication attempts")
		return
	}

	// Reject requests with no Authorization header upfront (except public docs/health endpoints)
	// before forwarding valid/per-user credentials to upstream Raft-replicated auth nodes.
	if path != "/docs" && path != "/openapi.yaml" && r.Header.Get("Authorization") == "" {
		rt.authMgr.RecordAuthFailure(r.RemoteAddr, "proxy-http", "")
		w.Header().Set("WWW-Authenticate", `Basic realm="kairo"`)
		writeProxyError(w, http.StatusUnauthorized, "UNAUTHORIZED", "unauthorized: missing credentials")
		return
	}

	// All cluster routes forward the client's Authorization header directly to upstream nodes
	// so per-user Raft-replicated credentials and RBAC prefix ACLs are enforced end-to-end.
	rt.routeAuthenticated(w, r)
}

func (rt *Router) routeAuthenticated(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path

	switch {
	case path == "/watch":
		rt.routeWatch(w, r)
	case path == "/get" || path == "/range":
		rt.routeGet(w, r)
	case path == "/put" || path == "/delete" || path == "/txn" || path == "/snapshot" ||
		strings.HasPrefix(path, "/member/") || strings.HasPrefix(path, "/auth/") ||
		strings.HasPrefix(path, "/lease/") || path == "/cluster/transfer-leader":
		rt.routeMutation(w, r)
	default:
		// Forward other queries (like /status, /members, /docs, /openapi.yaml) to leader or any healthy node
		rt.routeDefault(w, r)
	}
}

func writeProxyError(w http.ResponseWriter, status int, code, msg string) {
	b, _ := json.Marshal(struct {
		Code  string `json:"code"`
		Error string `json:"error"`
	}{Code: code, Error: msg})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

// routeWatch aggressively isolates long-lived SSE connections to non-leaders (followers/learners).
func (rt *Router) routeWatch(w http.ResponseWriter, r *http.Request) {
	node := rt.tracker.PickForWatch()
	if node == nil {
		writeProxyError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "no healthy nodes available for watch")
		return
	}

	node.ActiveWatches.Add(1)
	node.TotalRequests.Add(1)
	defer node.ActiveWatches.Add(-1)

	rt.proxyToNode(w, r, node)
}

// isStaleQuery checks for stale=true or consistent=false in RawQuery without allocating a url.Values map.
func isStaleQuery(rawQuery string) bool {
	for rawQuery != "" {
		var part string
		if idx := strings.IndexByte(rawQuery, '&'); idx >= 0 {
			part = rawQuery[:idx]
			rawQuery = rawQuery[idx+1:]
		} else {
			part = rawQuery
			rawQuery = ""
		}
		if part == "stale=true" || part == "consistent=false" {
			return true
		}
	}
	return false
}

// routeGet routes stale reads to followers and linearizable reads directly to the Leader (0-RTT Leader Leases).
func (rt *Router) routeGet(w http.ResponseWriter, r *http.Request) {
	var node *Node
	if isStaleQuery(r.URL.RawQuery) {
		node = rt.tracker.PickForStaleRead()
	} else {
		node = rt.tracker.PickForLinearRead()
	}
	if node == nil {
		writeProxyError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "no healthy nodes available for read")
		return
	}

	node.ActiveReads.Add(1)
	node.TotalRequests.Add(1)
	defer node.ActiveReads.Add(-1)

	rt.directProxy(w, r, node, nil)
}

// routeMutation routes all mutating operations (PUT, DELETE, SNAPSHOT, MEMBERSHIP) to the elected Leader.
func (rt *Router) routeMutation(w http.ResponseWriter, r *http.Request) {
	node := rt.tracker.Leader()
	if node == nil {
		// Trigger an immediate discovery refresh in case leader changed recently
		rt.tracker.Refresh(r.Context())
		node = rt.tracker.Leader()
	}

	if node == nil {
		writeProxyError(w, http.StatusServiceUnavailable, "NO_LEADER", "no elected cluster leader available")
		return
	}

	node.TotalRequests.Add(1)

	// Buffer request body (capped at 16MB) to allow leader failover retry without unbounded memory use
	const maxMutationBodyBytes = 16 << 20
	var bodyBytes []byte
	if r.Body != nil {
		limited := io.LimitReader(r.Body, maxMutationBodyBytes+1)
		var err error
		bodyBytes, err = io.ReadAll(limited)
		if err != nil {
			writeProxyError(w, http.StatusBadRequest, "INVALID_REQUEST", "failed to read request body")
			return
		}
		if len(bodyBytes) > maxMutationBodyBytes {
			writeProxyError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
	}

	// We use a custom retry wrapper for leader failover
	rt.executeWithLeaderFailover(w, r, node, bodyBytes)
}

func (rt *Router) executeWithLeaderFailover(w http.ResponseWriter, r *http.Request, leader *Node, body []byte) {
	resp, err := rt.roundTripToNode(r, leader, body)
	if err == nil && resp.StatusCode != http.StatusServiceUnavailable {
		if resp.StatusCode == http.StatusUnauthorized {
			user, _, _ := r.BasicAuth()
			rt.authMgr.RecordAuthFailure(r.RemoteAddr, "proxy-http", user)
		}
		rt.tracker.IngestMetadataFromHeaders(resp.Header)
		w.Header().Set("X-Kairo-Target-Node", leader.GetIDString())
		w.Header().Set("X-Kairo-Target-Role", leader.GetRole())
		copyResponse(w, resp)
		return
	}
	if resp != nil {
		// Drain body if we're going to retry, otherwise keep for fallback
		if newLeader := rt.refreshNewLeader(r, leader.GetID()); newLeader != nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			newLeader.TotalRequests.Add(1)
			rt.directProxy(w, r, newLeader, body)
			return
		}
		w.Header().Set("X-Kairo-Target-Node", leader.GetIDString())
		w.Header().Set("X-Kairo-Target-Role", leader.GetRole())
		copyResponse(w, resp)
		return
	}

	// Transport error: refresh topology and retry once on new leader
	if newLeader := rt.refreshNewLeader(r, leader.GetID()); newLeader != nil {
		newLeader.TotalRequests.Add(1)
		rt.directProxy(w, r, newLeader, body)
		return
	}
	writeProxyError(w, http.StatusBadGateway, "LEADER_UNAVAILABLE", "leader unavailable")
}

func (rt *Router) refreshNewLeader(r *http.Request, oldLeaderID int) *Node {
	rt.tracker.Refresh(r.Context())
	newLeader := rt.tracker.Leader()
	if newLeader != nil && newLeader.GetID() != oldLeaderID {
		return newLeader
	}
	return nil
}

func (rt *Router) directProxy(w http.ResponseWriter, r *http.Request, node *Node, body []byte) {
	resp, err := rt.roundTripToNode(r, node, body)
	if err != nil {
		writeProxyError(w, http.StatusBadGateway, "UPSTREAM_ERROR", "upstream node unavailable")
		return
	}
	if resp.StatusCode == http.StatusUnauthorized {
		user, _, _ := r.BasicAuth()
		rt.authMgr.RecordAuthFailure(r.RemoteAddr, "proxy-http", user)
	}
	rt.tracker.IngestMetadataFromHeaders(resp.Header)
	w.Header().Set("X-Kairo-Target-Node", node.GetIDString())
	w.Header().Set("X-Kairo-Target-Role", node.GetRole())
	copyResponse(w, resp)
}

func (rt *Router) roundTripToNode(r *http.Request, node *Node, body []byte) (*http.Response, error) {
	outURL := &url.URL{
		Scheme:   node.URL.Scheme,
		Host:     node.URL.Host,
		Path:     r.URL.Path,
		RawQuery: r.URL.RawQuery,
	}

	hdr := make(http.Header, len(r.Header)+2)
	for k, vals := range r.Header {
		if isHopByHopHeader(k) {
			continue
		}
		hdr[k] = vals
	}
	hdr.Set("X-Forwarded-Host", r.Host)
	hdr.Set("X-Kairo-Proxied-By", "kairo-proxy")
	if clientIP, _, splitErr := net.SplitHostPort(r.RemoteAddr); splitErr == nil && clientIP != "" {
		if prior := hdr.Get("X-Forwarded-For"); prior != "" {
			hdr.Set("X-Forwarded-For", prior+", "+clientIP)
		} else {
			hdr.Set("X-Forwarded-For", clientIP)
		}
	} else if r.RemoteAddr != "" {
		if prior := hdr.Get("X-Forwarded-For"); prior != "" {
			hdr.Set("X-Forwarded-For", prior+", "+r.RemoteAddr)
		} else {
			hdr.Set("X-Forwarded-For", r.RemoteAddr)
		}
	}

	outReq := (&http.Request{
		Method:     r.Method,
		URL:        outURL,
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header:     hdr,
		Host:       node.URL.Host,
	}).WithContext(r.Context())

	if len(body) > 0 {
		outReq.Body = io.NopCloser(bytes.NewReader(body))
		outReq.ContentLength = int64(len(body))
		outReq.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(body)), nil
		}
	}

	return upstreamTransport.RoundTrip(outReq)
}

func isHopByHopHeader(k string) bool {
	switch http.CanonicalHeaderKey(k) {
	case "Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade":
		return true
	default:
		return false
	}
}

func copyResponse(w http.ResponseWriter, resp *http.Response) {
	defer resp.Body.Close()
	dst := w.Header()
	for k, vals := range resp.Header {
		if isHopByHopHeader(k) {
			continue
		}
		dst[k] = vals
	}
	w.WriteHeader(resp.StatusCode)
	bufPtr := copyBufPool.Get().(*[]byte)
	_, _ = io.CopyBuffer(w, resp.Body, *bufPtr)
	copyBufPool.Put(bufPtr)
}

func (rt *Router) routeDefault(w http.ResponseWriter, r *http.Request) {
	node := rt.tracker.Leader()
	if node == nil {
		node = rt.tracker.PickForLinearRead()
	}
	if node == nil {
		writeProxyError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "no healthy cluster nodes available")
		return
	}

	node.TotalRequests.Add(1)
	rt.proxyToNode(w, r, node)
}

func (rt *Router) proxyToNode(w http.ResponseWriter, r *http.Request, node *Node) {
	w.Header().Set("X-Kairo-Target-Node", node.GetIDString())
	w.Header().Set("X-Kairo-Target-Role", node.GetRole())

	node.ReverseProxy.ServeHTTP(w, r)
}

func (rt *Router) handleProxyMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeProxyError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "GET required")
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	metrics.WritePrometheus(w, nil)
	nodes := rt.tracker.Nodes()
	if len(nodes) > 0 {
		fmt.Fprintf(w, "# HELP kairo_proxy_backend_healthy Backend node health observed by kairo-proxy (1 = healthy).\n# TYPE kairo_proxy_backend_healthy gauge\n")
		fmt.Fprintf(w, "# HELP kairo_proxy_backend_requests_total Total requests routed to each backend node.\n# TYPE kairo_proxy_backend_requests_total counter\n")
		fmt.Fprintf(w, "# HELP kairo_proxy_backend_active_watches Active watch streams routed to each backend node.\n# TYPE kairo_proxy_backend_active_watches gauge\n")
		for _, n := range nodes {
			h := 0
			if n.IsHealthy() {
				h = 1
			}
			fmt.Fprintf(w, "kairo_proxy_backend_healthy{node_id=\"%d\",role=\"%s\"} %d\n", n.GetID(), n.GetRole(), h)
			fmt.Fprintf(w, "kairo_proxy_backend_requests_total{node_id=\"%d\"} %d\n", n.GetID(), n.TotalRequests.Load())
			fmt.Fprintf(w, "kairo_proxy_backend_active_watches{node_id=\"%d\"} %d\n", n.GetID(), n.ActiveWatches.Load())
		}
	}
}

func (rt *Router) handleProxyStatus(w http.ResponseWriter, _ *http.Request) {
	nodes := rt.tracker.Nodes()
	type nodeInfo struct {
		ID            int       `json:"id"`
		URL           string    `json:"url"`
		Role          string    `json:"role"`
		Healthy       bool      `json:"healthy"`
		Term          uint64    `json:"term"`
		LeaderID      int       `json:"leader_id"`
		ActiveWatches int64     `json:"active_watches"`
		ActiveReads   int64     `json:"active_reads"`
		TotalRequests uint64    `json:"total_requests"`
		LastSeen      time.Time `json:"last_seen"`
	}

	list := make([]nodeInfo, 0, len(nodes))
	for _, n := range nodes {
		list = append(list, nodeInfo{
			ID:            n.GetID(),
			URL:           n.RawAddr,
			Role:          n.GetRole(),
			Healthy:       n.IsHealthy(),
			Term:          n.GetTerm(),
			LeaderID:      n.GetLeaderID(),
			ActiveWatches: n.ActiveWatches.Load(),
			ActiveReads:   n.ActiveReads.Load(),
			TotalRequests: n.TotalRequests.Load(),
			LastSeen:      n.GetLastSeen(),
		})
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"nodes": list,
	})
}
