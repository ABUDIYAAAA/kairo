package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type metaSnapshot struct {
	leaderID    int
	term        uint64
	confRev     uint64
	activePeers string
	leaderIDStr string
	termStr     string
	confRevStr  string
}

type routingSnapshot struct {
	leader     *Node
	nonLeaders []*Node
	healthy    []*Node
}

// StatusResponse matches the JSON structure returned by Kairo's /status endpoint.
type StatusResponse struct {
	NodeID   int    `json:"node_id"`
	Role     string `json:"role"`
	Term     uint64 `json:"term"`
	LeaderID int    `json:"leader_id"`
}

// ClusterTracker continuously monitors cluster membership, node roles, and health.
type ClusterTracker struct {
	mu           sync.RWMutex
	nodes        []*Node
	httpClient   *http.Client
	sseClient    *http.Client // Dedicated client with Timeout: 0 for long-lived SSE event streams
	pollInterval time.Duration
	authUser     string
	authPassword string

	// Lock-free hot-path caches
	lastMeta   atomic.Pointer[metaSnapshot]
	leaderNode atomic.Pointer[Node]
	routeSnap  atomic.Pointer[routingSnapshot]
	staleRR    atomic.Uint64

	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

// NewClusterTracker creates a new cluster tracker seeded with endpoints and optional credentials.
func NewClusterTracker(endpoints []string, pollInterval time.Duration, auth ...string) (*ClusterTracker, error) {
	if pollInterval <= 0 {
		pollInterval = 1 * time.Second
	}

	user := "kairo"
	pass := "kairo-secret"
	if len(auth) > 0 && auth[0] != "" {
		user = auth[0]
	}
	if len(auth) > 1 && auth[1] != "" {
		pass = auth[1]
	}

	nodes := make([]*Node, 0, len(endpoints))
	for _, ep := range endpoints {
		n, err := NewNode(ep)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, n)
	}

	ct := &ClusterTracker{
		nodes:        nodes,
		pollInterval: pollInterval,
		authUser:     user,
		authPassword: pass,
		httpClient: &http.Client{
			Timeout: 1 * time.Second,
		},
		sseClient: &http.Client{
			Timeout: 0, // Persistent SSE stream must not time out every 1s
		},
		stopCh: make(chan struct{}),
	}

	for _, n := range nodes {
		n.SetMetadataCallback(ct.IngestMetadata)
	}
	ct.refreshLeaderCacheLocked()

	return ct, nil
}

// Start begins the background cluster discovery and health monitoring loop.
func (ct *ClusterTracker) Start() {
	// Immediate probe on start
	ct.pollAll(context.Background())

	// Start real-time leader event stream (heartbeat health + dynamic topology push)
	ct.wg.Add(2)
	go func() {
		defer ct.wg.Done()
		ct.runEventStream()
	}()

	go func() {
		defer ct.wg.Done()
		ticker := time.NewTicker(ct.pollInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ct.stopCh:
				return
			case <-ticker.C:
				ct.pollAll(context.Background())
			}
		}
	}()
}

// Close stops the tracker and event-stream goroutines cleanly and is safe for concurrent callers.
func (ct *ClusterTracker) Close() {
	ct.stopOnce.Do(func() {
		close(ct.stopCh)
	})
	ct.wg.Wait()
}

func (ct *ClusterTracker) sleepOrStop(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ct.stopCh:
		return false
	case <-t.C:
		return true
	}
}

// Refresh immediately probes all nodes synchronously.
func (ct *ClusterTracker) Refresh(ctx context.Context) {
	ct.pollAll(ctx)
}

func (ct *ClusterTracker) pollAll(ctx context.Context) {
	ct.mu.RLock()
	nodesSnapshot := make([]*Node, len(ct.nodes))
	copy(nodesSnapshot, ct.nodes)
	ct.mu.RUnlock()

	var wg sync.WaitGroup
	for _, n := range nodesSnapshot {
		wg.Add(1)
		go func(node *Node) {
			defer wg.Done()
			ct.pollNode(ctx, node)
		}(n)
	}
	wg.Wait()

	ct.mu.Lock()
	ct.refreshLeaderCacheLocked()
	ct.mu.Unlock()
}

func (ct *ClusterTracker) pollNode(ctx context.Context, n *Node) {
	statusURL := fmt.Sprintf("%s/status", strings.TrimRight(n.RawAddr, "/"))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, statusURL, nil)
	if err != nil {
		n.SetHealthy(false)
		return
	}
	if ct.authUser != "" || ct.authPassword != "" {
		req.SetBasicAuth(ct.authUser, ct.authPassword)
	}

	resp, err := ct.httpClient.Do(req)
	if err != nil {
		n.SetHealthy(false)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		n.SetHealthy(false)
		return
	}

	if leaderID, term, confRev, activePeers, ok := parseMetadataHeaders(resp.Header); ok {
		ct.IngestMetadata(leaderID, term, confRev, activePeers)
	}

	var status StatusResponse
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
		n.SetHealthy(false)
		return
	}

	n.UpdateStatus(status.NodeID, status.Role, status.Term, status.LeaderID)
}

func normalizeNodeURL(addr string) (string, string) {
	nodeURL := strings.TrimSpace(addr)
	if !strings.HasPrefix(nodeURL, "http://") && !strings.HasPrefix(nodeURL, "https://") {
		nodeURL = "http://" + nodeURL
	}
	host := strings.TrimPrefix(strings.TrimPrefix(nodeURL, "http://"), "https://")
	if idx := strings.IndexByte(host, '/'); idx >= 0 {
		host = host[:idx]
	}
	return nodeURL, host
}

func (ct *ClusterTracker) updateLeaderRoleLocked(leaderID int, markHealthy bool) {
	if leaderID <= 0 {
		for _, n := range ct.nodes {
			if n.GetRole() == "Leader" {
				n.SetRole("Follower")
			}
		}
		return
	}
	for _, n := range ct.nodes {
		if n.GetID() == leaderID {
			n.SetRole("Leader")
			if markHealthy {
				n.SetHealthy(true)
			}
		} else if n.GetRole() == "Leader" {
			n.SetRole("Follower")
		}
	}
}

func (ct *ClusterTracker) upsertNodeLocked(id int, addr string, leaderID int, source string, markHealthy bool) {
	nodeURL, targetHost := normalizeNodeURL(addr)
	if targetHost == "" {
		return
	}

	for _, n := range ct.nodes {
		if (id > 0 && n.GetID() == id) || n.URL.Host == targetHost {
			if id > 0 && n.GetID() <= 0 {
				n.SetID(id)
			}
			if markHealthy {
				n.SetHealthy(true)
			}
			return
		}
	}

	newNode, err := NewNode(nodeURL)
	if err != nil {
		return
	}
	newNode.SetID(id)
	newNode.SetHealthy(markHealthy)
	if id == leaderID {
		newNode.SetRole("Leader")
	} else {
		newNode.SetRole("Follower")
	}
	newNode.SetMetadataCallback(ct.IngestMetadata)
	ct.nodes = append(ct.nodes, newNode)
	slog.Info("dynamically discovered new node", slog.String("source", source), slog.Int("node_id", id), slog.String("addr", nodeURL))
}

// IngestMetadata dynamically updates routing state from piggybacked response headers.
// Uses a lock-free fast path when topology metadata has not changed.
func (ct *ClusterTracker) IngestMetadata(leaderID int, term uint64, confRev uint64, activePeers string) {
	if last := ct.lastMeta.Load(); last != nil &&
		last.leaderID == leaderID &&
		last.term == term &&
		last.confRev == confRev &&
		last.activePeers == activePeers {
		return
	}

	ct.mu.Lock()
	defer ct.mu.Unlock()

	ct.updateLeaderRoleLocked(leaderID, true)

	if activePeers != "" {
		for _, item := range strings.Split(activePeers, ",") {
			parts := strings.SplitN(strings.TrimSpace(item), "=", 2)
			if len(parts) != 2 {
				continue
			}
			id, err := strconv.Atoi(parts[0])
			if err != nil || id <= 0 {
				continue
			}
			ct.upsertNodeLocked(id, parts[1], leaderID, "metadata", true)
		}
	}

	ct.refreshLeaderCacheLocked()
	ct.lastMeta.Store(&metaSnapshot{
		leaderID:    leaderID,
		term:        term,
		confRev:     confRev,
		activePeers: activePeers,
		leaderIDStr: strconv.Itoa(leaderID),
		termStr:     strconv.FormatUint(term, 10),
		confRevStr:  strconv.FormatUint(confRev, 10),
	})
}

func firstHeaderVal(h http.Header, key string) string {
	if vals := h[key]; len(vals) > 0 {
		return vals[0]
	}
	return ""
}

// IngestMetadataFromHeaders checks piggybacked response headers using a zero-alloc,
// lock-free string comparison fast path before falling back to parsing and IngestMetadata.
func (ct *ClusterTracker) IngestMetadataFromHeaders(h http.Header) {
	leaderIDStr := firstHeaderVal(h, "X-Kairo-Leader-Id")
	activePeers := firstHeaderVal(h, "X-Kairo-Active-Peers")
	if leaderIDStr == "" && activePeers == "" {
		return
	}
	termStr := firstHeaderVal(h, "X-Kairo-Term")
	confRevStr := firstHeaderVal(h, "X-Kairo-Conf-Rev")

	if last := ct.lastMeta.Load(); last != nil &&
		last.leaderIDStr == leaderIDStr &&
		last.termStr == termStr &&
		last.confRevStr == confRevStr &&
		last.activePeers == activePeers {
		return
	}

	leaderID, _ := strconv.Atoi(leaderIDStr)
	term, _ := strconv.ParseUint(termStr, 10, 64)
	confRev, _ := strconv.ParseUint(confRevStr, 10, 64)
	ct.IngestMetadata(leaderID, term, confRev, activePeers)
}

func (ct *ClusterTracker) runEventStream() {
	for {
		select {
		case <-ct.stopCh:
			return
		default:
		}

		leader := ct.Leader()
		if leader == nil {
			if !ct.sleepOrStop(200 * time.Millisecond) {
				return
			}
			continue
		}

		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			select {
			case <-ct.stopCh:
				cancel()
			case <-ctx.Done():
			}
		}()

		eventsURL := fmt.Sprintf("%s/cluster/events", strings.TrimRight(leader.RawAddr, "/"))
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, eventsURL, nil)
		if err != nil {
			cancel()
			if !ct.sleepOrStop(500 * time.Millisecond) {
				return
			}
			continue
		}
		if ct.authUser != "" || ct.authPassword != "" {
			req.SetBasicAuth(ct.authUser, ct.authPassword)
		}

		resp, err := ct.sseClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			if resp != nil {
				_ = resp.Body.Close()
			}
			cancel()
			if !ct.sleepOrStop(500 * time.Millisecond) {
				return
			}
			continue
		}

		ct.consumeEventStream(resp.Body)
		_ = resp.Body.Close()
		cancel()

		if !ct.sleepOrStop(200 * time.Millisecond) {
			return
		}
	}
}

type clusterEventPayload struct {
	Type     string            `json:"type"`
	NodeID   int               `json:"node_id"`
	Addr     string            `json:"addr"`
	Healthy  bool              `json:"healthy"`
	LeaderID int               `json:"leader_id"`
	Term     uint64            `json:"term"`
	ConfRev  uint64            `json:"conf_rev"`
	Peers    map[string]string `json:"peers"`
}

func (ct *ClusterTracker) consumeEventStream(r io.Reader) {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		select {
		case <-ct.stopCh:
			return
		default:
		}

		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		rawJSON := strings.TrimPrefix(line, "data: ")

		var ev clusterEventPayload
		if err := json.Unmarshal([]byte(rawJSON), &ev); err != nil {
			continue
		}

		ct.handleClusterEvent(ev)
	}
	if err := scanner.Err(); err != nil {
		slog.Debug("cluster event stream ended with error", slog.Any("error", err))
	}
}

func (ct *ClusterTracker) handleClusterEvent(ev clusterEventPayload) {
	ct.mu.Lock()
	defer ct.mu.Unlock()

	switch ev.Type {
	case "peer_health":
		var targetHost string
		if ev.Addr != "" {
			_, targetHost = normalizeNodeURL(ev.Addr)
		}
		for _, n := range ct.nodes {
			if (ev.NodeID > 0 && n.GetID() == ev.NodeID) || (targetHost != "" && n.URL.Host == targetHost) {
				n.SetHealthy(ev.Healthy)
				break
			}
		}

	case "leader_change":
		ct.updateLeaderRoleLocked(ev.LeaderID, true)

	case "init", "conf_change":
		ct.updateLeaderRoleLocked(ev.LeaderID, false)
		activeIDs := make(map[int]struct{}, len(ev.Peers))
		for idStr, addr := range ev.Peers {
			id, _ := strconv.Atoi(idStr)
			if id <= 0 || addr == "" {
				continue
			}
			activeIDs[id] = struct{}{}
			ct.upsertNodeLocked(id, addr, ev.LeaderID, "cluster_events", false)
		}
		if ev.Type == "conf_change" && len(activeIDs) > 0 {
			kept := ct.nodes[:0]
			for _, n := range ct.nodes {
				if id := n.GetID(); id > 0 {
					if _, exists := activeIDs[id]; !exists {
						continue
					}
				}
				kept = append(kept, n)
			}
			ct.nodes = kept
		}
	}

	ct.refreshLeaderCacheLocked()
}

func (ct *ClusterTracker) refreshLeaderCacheLocked() {
	var leader *Node
	nonLeaders := make([]*Node, 0, len(ct.nodes))
	healthy := make([]*Node, 0, len(ct.nodes))

	for _, n := range ct.nodes {
		if n.IsHealthy() {
			healthy = append(healthy, n)
			if n.IsLeader() && leader == nil {
				leader = n
			} else if n.IsNonLeader() {
				nonLeaders = append(nonLeaders, n)
			}
		}
	}

	if leader == nil {
		for _, n := range healthy {
			leaderID := n.GetLeaderID()
			if leaderID > 0 {
				for _, candidate := range healthy {
					if candidate.GetID() == leaderID {
						leader = candidate
						break
					}
				}
				if leader != nil {
					break
				}
			}
		}
	}

	ct.leaderNode.Store(leader)
	ct.routeSnap.Store(&routingSnapshot{
		leader:     leader,
		nonLeaders: nonLeaders,
		healthy:    healthy,
	})
}

// Leader returns the current healthy Leader node (lock-free fast path), or nil if none found.
func (ct *ClusterTracker) Leader() *Node {
	if cached := ct.leaderNode.Load(); cached != nil && cached.IsLeader() {
		return cached
	}

	ct.mu.RLock()
	defer ct.mu.RUnlock()

	for _, n := range ct.nodes {
		if n.IsLeader() {
			ct.leaderNode.Store(n)
			return n
		}
	}

	for _, n := range ct.nodes {
		leaderID := n.GetLeaderID()
		if n.IsHealthy() && leaderID > 0 {
			for _, candidate := range ct.nodes {
				if candidate.IsHealthy() && candidate.GetID() == leaderID {
					ct.leaderNode.Store(candidate)
					return candidate
				}
			}
		}
	}

	ct.leaderNode.Store(nil)
	return nil
}

func (ct *ClusterTracker) pickNonLeaderOrAny(metricFn func(*Node) int64) *Node {
	if snap := ct.routeSnap.Load(); snap != nil {
		if len(snap.nonLeaders) > 0 {
			var best *Node
			minVal := int64(math.MaxInt64)
			for _, n := range snap.nonLeaders {
				if !n.IsNonLeader() {
					continue
				}
				val := metricFn(n)
				if val < minVal {
					minVal = val
					best = n
				}
			}
			if best != nil {
				return best
			}
		}
		for _, n := range snap.healthy {
			if n.IsHealthy() {
				return n
			}
		}
	}

	ct.mu.RLock()
	defer ct.mu.RUnlock()

	var nonLeaders []*Node
	for _, n := range ct.nodes {
		if n.IsNonLeader() {
			nonLeaders = append(nonLeaders, n)
		}
	}

	if len(nonLeaders) > 0 {
		return pickLeastLoaded(nonLeaders, metricFn)
	}

	for _, n := range ct.nodes {
		if n.IsHealthy() {
			return n
		}
	}
	return nil
}

// PickForWatch aggressively selects a healthy non-leader (Follower or Learner) with the lowest active watches.
// If no non-leaders are available, it falls back to the leader or any healthy node.
func (ct *ClusterTracker) PickForWatch() *Node {
	return ct.pickNonLeaderOrAny(func(n *Node) int64 { return n.ActiveWatches.Load() })
}

// PickForStaleRead aggressively selects a healthy non-leader via lock-free round-robin.
// Falls back to the leader or any healthy node if non-leaders are unavailable.
func (ct *ClusterTracker) PickForStaleRead() *Node {
	if snap := ct.routeSnap.Load(); snap != nil {
		if nLen := len(snap.nonLeaders); nLen > 0 {
			start := int(ct.staleRR.Add(1) % uint64(nLen))
			for i := 0; i < nLen; i++ {
				cand := snap.nonLeaders[(start+i)%nLen]
				if cand.IsNonLeader() {
					return cand
				}
			}
		}
		if hLen := len(snap.healthy); hLen > 0 {
			start := int(ct.staleRR.Add(1) % uint64(hLen))
			for i := 0; i < hLen; i++ {
				cand := snap.healthy[(start+i)%hLen]
				if cand.IsHealthy() {
					return cand
				}
			}
		}
	}
	return ct.pickNonLeaderOrAny(func(n *Node) int64 { return n.ActiveReads.Load() })
}

// PickForLinearRead selects a healthy node to serve linearizable reads.
// Routes directly to the Leader to exploit zero-RTT Leader Leases (falling back to followers if no leader).
func (ct *ClusterTracker) PickForLinearRead() *Node {
	if leader := ct.Leader(); leader != nil {
		return leader
	}
	return ct.pickNonLeaderOrAny(func(n *Node) int64 { return n.ActiveReads.Load() })
}

// Nodes returns a snapshot list of all tracked nodes.
func (ct *ClusterTracker) Nodes() []*Node {
	ct.mu.RLock()
	defer ct.mu.RUnlock()
	res := make([]*Node, len(ct.nodes))
	copy(res, ct.nodes)
	return res
}

func pickLeastLoaded(candidates []*Node, metricFn func(*Node) int64) *Node {
	if len(candidates) == 0 {
		return nil
	}
	if len(candidates) == 1 {
		return candidates[0]
	}

	var best *Node
	minVal := int64(math.MaxInt64)

	for _, n := range candidates {
		val := metricFn(n)
		if val < minVal {
			minVal = val
			best = n
		}
	}
	return best
}
