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
	"time"
)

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
	pollInterval time.Duration
	authUser     string
	authPassword string

	stopCh chan struct{}
	doneCh chan struct{}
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
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}

	for _, n := range nodes {
		n.SetMetadataCallback(ct.IngestMetadata)
	}

	return ct, nil
}

// Start begins the background cluster discovery and health monitoring loop.
func (ct *ClusterTracker) Start() {
	// Immediate probe on start
	ct.pollAll(context.Background())

	// Start real-time leader event stream (heartbeat health + dynamic topology push)
	go ct.runEventStream()

	go func() {
		defer close(ct.doneCh)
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

// Close stops the tracker loop.
func (ct *ClusterTracker) Close() {
	select {
	case <-ct.stopCh:
		return
	default:
		close(ct.stopCh)
		<-ct.doneCh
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
}

func (ct *ClusterTracker) pollNode(ctx context.Context, n *Node) {
	statusURL := fmt.Sprintf("%s/status", n.RawAddr)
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

func (ct *ClusterTracker) updateLeaderRoleLocked(leaderID int, markHealthy bool) {
	if leaderID <= 0 {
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

func (ct *ClusterTracker) upsertNodeLocked(id int, addr string, leaderID int, source string) {
	for _, n := range ct.nodes {
		if n.GetID() == id || strings.Contains(n.RawAddr, addr) || strings.Contains(addr, n.URL.Host) {
			if n.GetID() <= 0 {
				n.SetID(id)
			}
			n.SetHealthy(true)
			return
		}
	}

	nodeURL := addr
	if !strings.HasPrefix(nodeURL, "http://") && !strings.HasPrefix(nodeURL, "https://") {
		nodeURL = "http://" + nodeURL
	}
	newNode, err := NewNode(nodeURL)
	if err != nil {
		return
	}
	newNode.SetID(id)
	newNode.SetHealthy(true)
	if id == leaderID {
		newNode.SetRole("Leader")
	} else {
		newNode.SetRole("Follower")
	}
	newNode.SetMetadataCallback(ct.IngestMetadata)
	ct.nodes = append(ct.nodes, newNode)
	slog.Info("dynamically discovered new node", slog.String("source", source), slog.Int("node_id", id), slog.String("addr", addr))
}

// IngestMetadata dynamically updates routing state from piggybacked response headers.
func (ct *ClusterTracker) IngestMetadata(leaderID int, _ uint64, _ uint64, activePeers string) {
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
			ct.upsertNodeLocked(id, parts[1], leaderID, "metadata")
		}
	}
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
			time.Sleep(200 * time.Millisecond)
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

		eventsURL := fmt.Sprintf("%s/cluster/events", leader.RawAddr)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, eventsURL, nil)
		if err != nil {
			cancel()
			time.Sleep(500 * time.Millisecond)
			continue
		}
		if ct.authUser != "" || ct.authPassword != "" {
			req.SetBasicAuth(ct.authUser, ct.authPassword)
		}

		resp, err := ct.httpClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			if resp != nil {
				_ = resp.Body.Close()
			}
			cancel()
			time.Sleep(500 * time.Millisecond)
			continue
		}

		ct.consumeEventStream(resp.Body)
		_ = resp.Body.Close()
		cancel()

		select {
		case <-ct.stopCh:
			return
		case <-time.After(200 * time.Millisecond):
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
		for _, n := range ct.nodes {
			if n.GetID() == ev.NodeID || (ev.Addr != "" && (strings.Contains(n.RawAddr, ev.Addr) || strings.Contains(ev.Addr, n.URL.Host))) {
				n.SetHealthy(ev.Healthy)
				break
			}
		}

	case "leader_change":
		ct.updateLeaderRoleLocked(ev.LeaderID, true)

	case "init", "conf_change":
		ct.updateLeaderRoleLocked(ev.LeaderID, false)
		for idStr, addr := range ev.Peers {
			id, _ := strconv.Atoi(idStr)
			if id <= 0 || addr == "" {
				continue
			}
			ct.upsertNodeLocked(id, addr, ev.LeaderID, "cluster_events")
		}
	}
}

// Leader returns the current healthy Leader node, or nil if none found.
func (ct *ClusterTracker) Leader() *Node {
	ct.mu.RLock()
	defer ct.mu.RUnlock()

	// 1. First look for node explicitly reporting Leader
	for _, n := range ct.nodes {
		if n.IsLeader() {
			return n
		}
	}

	// 2. Fallback: find node matching LeaderID reported by healthy nodes
	for _, n := range ct.nodes {
		leaderID := n.GetLeaderID()
		if n.IsHealthy() && leaderID > 0 {
			for _, candidate := range ct.nodes {
				if candidate.IsHealthy() && candidate.GetID() == leaderID {
					return candidate
				}
			}
		}
	}

	return nil
}

func (ct *ClusterTracker) pickNonLeaderOrAny(metricFn func(*Node) int64) *Node {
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

// PickForStaleRead aggressively selects a healthy non-leader with the lowest active reads.
// Falls back to the leader or any healthy node if non-leaders are unavailable.
func (ct *ClusterTracker) PickForStaleRead() *Node {
	return ct.pickNonLeaderOrAny(func(n *Node) int64 { return n.ActiveReads.Load() })
}

// PickForLinearRead selects a healthy node to serve linearizable reads.
// With Ongaro §6.4.1 Follower ReadIndex implemented, followers can safely serve linearizable reads.
// We prefer non-leaders to preserve leader bandwidth for mutations, falling back to leader.
func (ct *ClusterTracker) PickForLinearRead() *Node {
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
