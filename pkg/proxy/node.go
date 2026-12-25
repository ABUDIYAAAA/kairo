package proxy

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Shared upstream transport for proxying to backend cluster nodes.
var upstreamTransport = &http.Transport{
	Proxy: http.ProxyFromEnvironment,
	DialContext: (&net.Dialer{
		Timeout:   1 * time.Second,
		KeepAlive: 60 * time.Second,
	}).DialContext,
	MaxIdleConns:        10000,
	MaxIdleConnsPerHost: 2000,
	IdleConnTimeout:     90 * time.Second,
	DisableCompression: true,
	ForceAttemptHTTP2:   false,
}

type nodeState struct {
	id       int
	idStr    string
	role     string
	term     uint64
	leaderID int
	healthy  bool
	lastSeen time.Time
}

// Node represents a backend Kairo cluster member known to the proxy.
type Node struct {
	URL     *url.URL
	RawAddr string

	mu        sync.RWMutex
	ID        int
	Role      string // "Leader", "Follower", "Learner", or "Unknown"
	Term      uint64
	LeaderID  int
	Healthy   bool
	LastSeen  time.Time
	state     atomic.Pointer[nodeState]

	// Real-time load metrics
	ActiveWatches atomic.Int64
	ActiveReads   atomic.Int64
	TotalRequests atomic.Uint64

	// Callback invoked when cluster metadata is piggybacked in responses
	onMetadata func(leaderID int, term uint64, confRev uint64, activePeers string)

	// Reverse proxy instance directed to this specific node
	ReverseProxy *httputil.ReverseProxy
}

func (n *Node) publishStateLocked() {
	n.state.Store(&nodeState{
		id:       n.ID,
		idStr:    strconv.Itoa(n.ID),
		role:     n.Role,
		term:     n.Term,
		leaderID: n.LeaderID,
		healthy:  n.Healthy,
		lastSeen: n.LastSeen,
	})
}

func parseMetadataHeaders(h http.Header) (leaderID int, term, confRev uint64, activePeers string, ok bool) {
	leaderIDStr := h.Get("X-Kairo-Leader-Id")
	activePeers = h.Get("X-Kairo-Active-Peers")
	if leaderIDStr == "" && activePeers == "" {
		return 0, 0, 0, "", false
	}
	leaderID, _ = strconv.Atoi(leaderIDStr)
	term, _ = strconv.ParseUint(h.Get("X-Kairo-Term"), 10, 64)
	confRev, _ = strconv.ParseUint(h.Get("X-Kairo-Conf-Rev"), 10, 64)
	return leaderID, term, confRev, activePeers, true
}

func newReverseProxy(
	target *url.URL,
	onMeta func(leaderID int, term, confRev uint64, activePeers string),
	errHandler func(http.ResponseWriter, *http.Request, error),
) *httputil.ReverseProxy {
	rp := httputil.NewSingleHostReverseProxy(target)
	rp.Transport = upstreamTransport
	// FlushInterval = -1 ensures that SSE /watch events are immediately flushed to the client without buffering.
	rp.FlushInterval = -1
	if errHandler != nil {
		rp.ErrorHandler = errHandler
	}

	origDirector := rp.Director
	rp.Director = func(req *http.Request) {
		origDirector(req)
		req.Header.Set("X-Forwarded-Host", req.Host)
		req.Header.Set("X-Kairo-Proxied-By", "kairo-proxy")
	}

	rp.ModifyResponse = func(resp *http.Response) error {
		if leaderID, term, confRev, activePeers, ok := parseMetadataHeaders(resp.Header); ok && onMeta != nil {
			onMeta(leaderID, term, confRev, activePeers)
		}
		return nil
	}
	return rp
}

// NewNode initializes a Node representation for a given backend URL.
func NewNode(rawURL string) (*Node, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid node URL %q: %w", rawURL, err)
	}
	if parsed.Scheme == "" {
		parsed.Scheme = "http"
	}

	n := &Node{
		URL:     parsed,
		RawAddr: parsed.String(),
		Role:    "Unknown",
	}
	n.publishStateLocked()

	n.ReverseProxy = newReverseProxy(parsed, func(leaderID int, term, confRev uint64, activePeers string) {
		n.mu.RLock()
		cb := n.onMetadata
		n.mu.RUnlock()
		if cb != nil {
			cb(leaderID, term, confRev, activePeers)
		}
	}, nil)

	return n, nil
}

// SetMetadataCallback assigns a listener invoked whenever metadata is piggybacked in responses.
func (n *Node) SetMetadataCallback(cb func(leaderID int, term uint64, confRev uint64, activePeers string)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.onMetadata = cb
}

// SetID sets the node's cluster ID.
func (n *Node) SetID(id int) {
	n.mu.Lock()
	n.ID = id
	n.publishStateLocked()
	n.mu.Unlock()
}

// SetRole sets the node's cluster role.
func (n *Node) SetRole(role string) {
	n.mu.Lock()
	n.Role = role
	n.publishStateLocked()
	n.mu.Unlock()
}

// UpdateStatus atomically updates the node's discovered cluster role and state.
func (n *Node) UpdateStatus(id int, role string, term uint64, leaderID int) {
	n.mu.Lock()
	n.ID = id
	n.Role = role
	n.Term = term
	n.LeaderID = leaderID
	n.Healthy = true
	n.LastSeen = time.Now()
	n.publishStateLocked()
	n.mu.Unlock()
}

// SetHealthy atomically sets the node's health status.
func (n *Node) SetHealthy(healthy bool) {
	n.mu.Lock()
	n.Healthy = healthy
	n.publishStateLocked()
	n.mu.Unlock()
}

// GetID returns the node's cluster ID.
func (n *Node) GetID() int {
	return n.state.Load().id
}

// GetIDString returns the preformatted decimal string of the node's cluster ID.
func (n *Node) GetIDString() string {
	return n.state.Load().idStr
}

// GetRole returns the node's current role string.
func (n *Node) GetRole() string {
	return n.state.Load().role
}

// GetLeaderID returns the leader ID known to this node.
func (n *Node) GetLeaderID() int {
	return n.state.Load().leaderID
}

// GetTerm returns the current term of the node.
func (n *Node) GetTerm() uint64 {
	return n.state.Load().term
}

// GetLastSeen returns the last seen timestamp of the node.
func (n *Node) GetLastSeen() time.Time {
	return n.state.Load().lastSeen
}

// IsHealthy returns true if the node is marked healthy.
func (n *Node) IsHealthy() bool {
	return n.state.Load().healthy
}

// IsLeader returns true if the node is actively healthy and reporting Leader role.
func (n *Node) IsLeader() bool {
	st := n.state.Load()
	return st.healthy && st.role == "Leader"
}

// IsNonLeader returns true if the node is healthy and serving as a Follower
// (both voting followers and non-voting learners report Raft FSM role "Follower").
func (n *Node) IsNonLeader() bool {
	st := n.state.Load()
	return st.healthy && st.role == "Follower"
}
