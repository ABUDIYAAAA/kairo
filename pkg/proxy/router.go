package proxy

import (
	"bytes"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Router handles path-based L7 routing across the Kairo cluster.
type Router struct {
	tracker        *ClusterTracker
	authUser       string
	authPassword   string
	expectedHeader []byte
}

// NewRouter creates a new L7 reverse proxy router with auth credentials (defaults to kairo / kairo-secret).
func NewRouter(tracker *ClusterTracker, auth ...string) *Router {
	user := "kairo"
	pass := "kairo-secret"
	if len(auth) > 0 && auth[0] != "" {
		user = auth[0]
	}
	if len(auth) > 1 && auth[1] != "" {
		pass = auth[1]
	}
	return &Router{
		tracker:        tracker,
		authUser:       user,
		authPassword:   pass,
		expectedHeader: []byte("Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))),
	}
}

func (rt *Router) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Kairo-Protocol", "kairo/1.0")

	path := r.URL.Path

	// Health and proxy internal inspection endpoints bypass auth
	if path == "/healthz" || path == "/livez" || path == "/proxy/healthz" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
		return
	}

	// Zero-alloc constant-time Auth verification (Always enabled)
	authHdr := r.Header.Get("Authorization")
	if len(authHdr) != len(rt.expectedHeader) || subtle.ConstantTimeCompare([]byte(authHdr), rt.expectedHeader) != 1 {
		w.Header().Set("WWW-Authenticate", `Basic realm="kairo"`)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"unauthorized: invalid kairo credentials"}`))
		return
	}
	if path == "/proxy/status" || path == "/proxy/nodes" {
		rt.handleProxyStatus(w, r)
		return
	}

	switch {
	case path == "/watch":
		rt.routeWatch(w, r)
	case path == "/get":
		rt.routeGet(w, r)
	case path == "/put" || path == "/delete" || path == "/snapshot" || strings.HasPrefix(path, "/member"):
		rt.routeMutation(w, r)
	default:
		// Forward other queries (like /status or /members) to leader or any healthy node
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

// routeGet routes stale reads to followers and linearizable reads directly to the Leader (0-RTT Leader Leases).
func (rt *Router) routeGet(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var node *Node
	if q.Get("stale") == "true" || q.Get("consistent") == "false" {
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

	rt.proxyToNode(w, r, node)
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

	// Buffer request body to allow retry if the leader returns 503 or fails
	var bodyBytes []byte
	if r.Body != nil {
		var err error
		bodyBytes, err = io.ReadAll(r.Body)
		if err != nil {
			writeProxyError(w, http.StatusBadRequest, "INVALID_REQUEST", "failed to read request body")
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
		if leaderID, term, confRev, activePeers, ok := parseMetadataHeaders(resp.Header); ok {
			rt.tracker.IngestMetadata(leaderID, term, confRev, activePeers)
		}
		copyResponse(w, resp)
		return
	}
	if resp != nil {
		// Drain body if we're going to retry, otherwise keep for fallback
		if newLeader := rt.refreshNewLeader(r, leader.GetID()); newLeader != nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			newLeader.TotalRequests.Add(1)
			r.Body = io.NopCloser(bytes.NewReader(body))
			rt.proxyToNode(w, r, newLeader)
			return
		}
		copyResponse(w, resp)
		return
	}

	// Transport error: refresh topology and retry once on new leader
	if newLeader := rt.refreshNewLeader(r, leader.GetID()); newLeader != nil {
		newLeader.TotalRequests.Add(1)
		r.Body = io.NopCloser(bytes.NewReader(body))
		rt.proxyToNode(w, r, newLeader)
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

func (rt *Router) roundTripToNode(r *http.Request, node *Node, body []byte) (*http.Response, error) {
	outURL := *node.URL
	outURL.Path = r.URL.Path
	outURL.RawQuery = r.URL.RawQuery

	outReq, err := http.NewRequestWithContext(r.Context(), r.Method, outURL.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	outReq.Header = r.Header.Clone()
	outReq.Header.Set("X-Forwarded-Host", r.Host)
	outReq.Header.Set("X-Kairo-Proxied-By", "kairo-proxy")
	outReq.ContentLength = int64(len(body))
	return upstreamTransport.RoundTrip(outReq)
}

func copyResponse(w http.ResponseWriter, resp *http.Response) {
	defer resp.Body.Close()
	dst := w.Header()
	for k, vals := range resp.Header {
		dst[k] = vals
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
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
	w.Header().Set("X-Kairo-Target-Node", strconv.Itoa(node.GetID()))
	w.Header().Set("X-Kairo-Target-Role", node.GetRole())

	node.ReverseProxy.ServeHTTP(w, r)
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

// responseRecorder captures an HTTP response for potential failover retry.
type responseRecorder struct {
	headers    http.Header
	body       bytes.Buffer
	statusCode int
	headerErr  error
}

func newResponseRecorder() *responseRecorder {
	return &responseRecorder{
		headers:    make(http.Header),
		statusCode: http.StatusOK,
	}
}

func (r *responseRecorder) Header() http.Header {
	return r.headers
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	return r.body.Write(b)
}

func (r *responseRecorder) WriteHeader(statusCode int) {
	r.statusCode = statusCode
}

func (r *responseRecorder) copyTo(w http.ResponseWriter) {
	for k, vv := range r.headers {
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	if r.headerErr != nil && r.statusCode == http.StatusOK {
		r.statusCode = http.StatusBadGateway
	}
	w.WriteHeader(r.statusCode)
	if r.body.Len() > 0 {
		_, _ = w.Write(r.body.Bytes())
	}
}
