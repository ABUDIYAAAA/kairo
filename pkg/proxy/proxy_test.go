package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// mockNodeServer simulates a Kairo HTTP node for proxy routing testing.
type mockNodeServer struct {
	mu       sync.RWMutex
	id       int
	role     string
	term     uint64
	leaderID int
	healthy  atomic.Bool

	putCalls   atomic.Uint64
	getCalls   atomic.Uint64
	watchCalls atomic.Uint64

	server *httptest.Server
}

func newMockNode(id int, role string, term uint64, leaderID int) *mockNodeServer {
	m := &mockNodeServer{
		id:       id,
		role:     role,
		term:     term,
		leaderID: leaderID,
	}
	m.healthy.Store(true)

	mux := http.NewServeMux()

	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		if !m.healthy.Load() {
			http.Error(w, "offline", http.StatusServiceUnavailable)
			return
		}
		m.mu.RLock()
		sr := StatusResponse{
			NodeID:   m.id,
			Role:     m.role,
			Term:     m.term,
			LeaderID: m.leaderID,
		}
		m.mu.RUnlock()
		_ = json.NewEncoder(w).Encode(sr)
	})

	mux.HandleFunc("/put", func(w http.ResponseWriter, r *http.Request) {
		if !m.healthy.Load() {
			http.Error(w, "offline", http.StatusServiceUnavailable)
			return
		}
		m.mu.RLock()
		role := m.role
		m.mu.RUnlock()
		if role != "Leader" {
			http.Error(w, `{"error":"cluster has no elected leader"}`, http.StatusServiceUnavailable)
			return
		}
		m.putCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","key":"test","value":"val"}`))
	})

	mux.HandleFunc("/get", func(w http.ResponseWriter, r *http.Request) {
		if !m.healthy.Load() {
			http.Error(w, "offline", http.StatusServiceUnavailable)
			return
		}
		m.getCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"key":"test","value":"val","version":1}`))
	})

	mux.HandleFunc("/watch", func(w http.ResponseWriter, r *http.Request) {
		if !m.healthy.Load() {
			http.Error(w, "offline", http.StatusServiceUnavailable)
			return
		}
		m.watchCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		flusher, ok := w.(http.Flusher)
		if ok {
			flusher.Flush()
		}

		// Hold stream open until client disconnects
		<-r.Context().Done()
	})

	m.server = httptest.NewServer(mux)
	return m
}

func authedGet(url string) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth("kairo", "kairo-secret")
	return http.DefaultClient.Do(req)
}

func authedPost(url, contentType string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodPost, url, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", contentType)
	req.SetBasicAuth("kairo", "kairo-secret")
	return http.DefaultClient.Do(req)
}

func TestProxyRoutingMutationsToLeader(t *testing.T) {
	node1 := newMockNode(1, "Leader", 1, 1)
	defer node1.server.Close()
	node2 := newMockNode(2, "Follower", 1, 1)
	defer node2.server.Close()
	node3 := newMockNode(3, "Follower", 1, 1)
	defer node3.server.Close()

	tracker, err := NewClusterTracker([]string{node1.server.URL, node2.server.URL, node3.server.URL}, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to create tracker: %v", err)
	}
	defer tracker.Close()
	tracker.Start()

	// Wait for discovery probe
	time.Sleep(100 * time.Millisecond)

	router := NewRouter(tracker)
	proxySrv := httptest.NewServer(router)
	defer proxySrv.Close()

	// Execute 10 PUTs via proxy
	for i := 0; i < 10; i++ {
		resp, err := authedPost(proxySrv.URL+"/put", "application/json", strings.NewReader(`{"key":"k","value":"v"}`))
		if err != nil {
			t.Fatalf("PUT failed: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
		}
		_ = resp.Body.Close()
	}

	// Node 1 (Leader) must have received all 10 PUTs, followers must have received 0
	if node1.putCalls.Load() != 10 {
		t.Fatalf("expected node 1 (Leader) to receive 10 PUTs, got %d", node1.putCalls.Load())
	}
	if node2.putCalls.Load() != 0 || node3.putCalls.Load() != 0 {
		t.Fatalf("followers unexpectedly received PUT calls: n2=%d, n3=%d", node2.putCalls.Load(), node3.putCalls.Load())
	}
}

func TestProxyAggressiveWatchSpreading(t *testing.T) {
	node1 := newMockNode(1, "Leader", 1, 1)
	defer node1.server.Close()
	node2 := newMockNode(2, "Follower", 1, 1)
	defer node2.server.Close()
	node3 := newMockNode(3, "Follower", 1, 1)
	defer node3.server.Close()

	tracker, err := NewClusterTracker([]string{node1.server.URL, node2.server.URL, node3.server.URL}, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to create tracker: %v", err)
	}
	defer tracker.Close()
	tracker.Start()

	time.Sleep(100 * time.Millisecond)

	router := NewRouter(tracker)
	proxySrv := httptest.NewServer(router)
	defer proxySrv.Close()

	// Connect 6 concurrent watchers
	const watcherCount = 6
	var wg sync.WaitGroup
	ctxs, cancels := make([]context.Context, watcherCount), make([]context.CancelFunc, watcherCount)

	for i := 0; i < watcherCount; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		ctxs[i] = ctx
		cancels[i] = cancel

		wg.Add(1)
		go func(c context.Context) {
			defer wg.Done()
			req, _ := http.NewRequestWithContext(c, http.MethodGet, proxySrv.URL+"/watch?key=test", nil)
			req.SetBasicAuth("kairo", "kairo-secret")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return
			}
			defer resp.Body.Close()
			reader := bufio.NewReader(resp.Body)
			_, _ = reader.ReadString('\n')
		}(ctx)
	}

	// Give watchers time to establish
	time.Sleep(150 * time.Millisecond)

	// Leader (node 1) should have ZERO watches!
	// Followers (node 2 & 3) should have evenly spread 3 and 3
	if node1.watchCalls.Load() != 0 {
		t.Fatalf("expected node 1 (Leader) to have 0 watches, got %d", node1.watchCalls.Load())
	}
	n2Watches := node2.watchCalls.Load()
	n3Watches := node3.watchCalls.Load()
	if n2Watches == 0 || n3Watches == 0 || (n2Watches+n3Watches != watcherCount) {
		t.Fatalf("expected watches evenly distributed across followers, got n2=%d, n3=%d", n2Watches, n3Watches)
	}

	// Clean up watchers
	for _, cancel := range cancels {
		cancel()
	}
	wg.Wait()
}

func TestProxyStaleReadSpreading(t *testing.T) {
	node1 := newMockNode(1, "Leader", 1, 1)
	defer node1.server.Close()
	node2 := newMockNode(2, "Follower", 1, 1)
	defer node2.server.Close()
	node3 := newMockNode(3, "Follower", 1, 1)
	defer node3.server.Close()

	tracker, err := NewClusterTracker([]string{node1.server.URL, node2.server.URL, node3.server.URL}, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to create tracker: %v", err)
	}
	defer tracker.Close()
	tracker.Start()

	time.Sleep(100 * time.Millisecond)

	router := NewRouter(tracker)
	proxySrv := httptest.NewServer(router)
	defer proxySrv.Close()

	// Send 20 stale reads
	for i := 0; i < 20; i++ {
		resp, err := authedGet(proxySrv.URL + "/get?key=test&stale=true")
		if err != nil {
			t.Fatalf("stale GET failed: %v", err)
		}
		_ = resp.Body.Close()
	}

	// Leader should have 0 stale reads
	if node1.getCalls.Load() != 0 {
		t.Fatalf("expected node 1 (Leader) to have 0 stale reads, got %d", node1.getCalls.Load())
	}

	// Followers should split the reads
	totalFollowerReads := node2.getCalls.Load() + node3.getCalls.Load()
	if totalFollowerReads != 20 {
		t.Fatalf("expected 20 reads across followers, got %d", totalFollowerReads)
	}
}

func TestProxyLeaderFailoverRetry(t *testing.T) {
	node1 := newMockNode(1, "Leader", 1, 1)
	defer node1.server.Close()
	node2 := newMockNode(2, "Follower", 1, 1)
	defer node2.server.Close()

	tracker, err := NewClusterTracker([]string{node1.server.URL, node2.server.URL}, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to create tracker: %v", err)
	}
	defer tracker.Close()
	tracker.Start()

	time.Sleep(100 * time.Millisecond)

	router := NewRouter(tracker)
	proxySrv := httptest.NewServer(router)
	defer proxySrv.Close()

	// Initial PUT succeeds on node 1
	resp, err := authedPost(proxySrv.URL+"/put", "application/json", strings.NewReader(`{"key":"k1","value":"v1"}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("initial PUT failed: %v, status: %v", err, resp.StatusCode)
	}
	_ = resp.Body.Close()

	// Simulate node 1 stepping down / crashing and node 2 becoming Leader
	node1.mu.Lock()
	node1.role = "Follower"
	node1.leaderID = 2
	node1.mu.Unlock()
	node2.mu.Lock()
	node2.role = "Leader"
	node2.leaderID = 2
	node2.mu.Unlock()

	// Next PUT should detect node 1 error, trigger refresh, and redirect to node 2
	resp2, err := authedPost(proxySrv.URL+"/put", "application/json", strings.NewReader(`{"key":"k2","value":"v2"}`))
	if err != nil {
		t.Fatalf("failover PUT failed: %v", err)
	}
	defer resp2.Body.Close()

	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK after leader failover, got %d", resp2.StatusCode)
	}

	if node2.putCalls.Load() != 1 {
		t.Fatalf("expected node 2 to receive the failover PUT, got %d", node2.putCalls.Load())
	}
}

func TestProxyInspectionEndpoint(t *testing.T) {
	node1 := newMockNode(1, "Leader", 1, 1)
	defer node1.server.Close()
	node2 := newMockNode(2, "Follower", 1, 1)
	defer node2.server.Close()

	tracker, err := NewClusterTracker([]string{node1.server.URL, node2.server.URL}, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to create tracker: %v", err)
	}
	defer tracker.Close()
	tracker.Start()

	time.Sleep(100 * time.Millisecond)

	router := NewRouter(tracker)
	proxySrv := httptest.NewServer(router)
	defer proxySrv.Close()

	resp, err := authedGet(proxySrv.URL + "/proxy/status")
	if err != nil {
		t.Fatalf("proxy status failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}

	var result struct {
		Nodes []struct {
			ID   int    `json:"id"`
			Role string `json:"role"`
		} `json:"nodes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("failed to decode proxy status: %v", err)
	}

	if len(result.Nodes) != 2 {
		t.Fatalf("expected 2 nodes reported, got %d", len(result.Nodes))
	}
}

func TestProxySimpleAuthAndCustomProtocol(t *testing.T) {
	node1 := newMockNode(1, "Leader", 1, 1)
	defer node1.server.Close()

	tracker, err := NewClusterTracker([]string{node1.server.URL}, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to create tracker: %v", err)
	}
	defer tracker.Close()
	tracker.Start()

	time.Sleep(100 * time.Millisecond)

	const expectedUser = "kairo-user"
	const expectedPass = "kairo-pass"

	router := NewRouter(tracker, expectedUser, expectedPass)
	proxySrv := httptest.NewServer(router)
	defer proxySrv.Close()

	// 1. Healthz should bypass auth
	healthResp, err := http.Get(proxySrv.URL + "/healthz")
	if err != nil {
		t.Fatalf("health check failed: %v", err)
	}
	_ = healthResp.Body.Close()
	if healthResp.StatusCode != http.StatusOK {
		t.Fatalf("expected healthz 200 OK, got %d", healthResp.StatusCode)
	}
	if healthResp.Header.Get("X-Kairo-Protocol") != "kairo/1.0" {
		t.Fatalf("expected X-Kairo-Protocol: kairo/1.0, got %q", healthResp.Header.Get("X-Kairo-Protocol"))
	}

	// 2. Unauthenticated request to /get should return 401 Unauthorized
	unauthResp, err := http.Get(proxySrv.URL + "/get?key=test")
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	_ = unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 Unauthorized, got %d", unauthResp.StatusCode)
	}

	// 3. Request with wrong credentials to proxy-local /proxy/status should return 401 Unauthorized
	reqBad, _ := http.NewRequest(http.MethodGet, proxySrv.URL+"/proxy/status", nil)
	reqBad.SetBasicAuth("wrong", "credentials")
	badResp, err := http.DefaultClient.Do(reqBad)
	if err != nil {
		t.Fatalf("GET with bad auth failed: %v", err)
	}
	_ = badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 Unauthorized, got %d", badResp.StatusCode)
	}

	// 4. Request with valid credentials should succeed
	reqGood, _ := http.NewRequest(http.MethodGet, proxySrv.URL+"/get?key=test", nil)
	reqGood.SetBasicAuth(expectedUser, expectedPass)
	reqGood.Header.Set("X-Kairo-Protocol", "kairo/1.0")
	goodResp, err := http.DefaultClient.Do(reqGood)
	if err != nil {
		t.Fatalf("GET with good auth failed: %v", err)
	}
	_ = goodResp.Body.Close()
	if goodResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", goodResp.StatusCode)
	}
	if goodResp.Header.Get("X-Kairo-Protocol") != "kairo/1.0" {
		t.Fatalf("expected X-Kairo-Protocol: kairo/1.0, got %q", goodResp.Header.Get("X-Kairo-Protocol"))
	}
}

// TestProxyDynamicDiscoveryViaPiggyback verifies that the proxy automatically discovers
// a new remote node when its address is piggybacked in an upstream response.
func TestProxyDynamicDiscoveryViaPiggyback(t *testing.T) {
	var includeNode4 atomic.Bool

	leaderSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Kairo-Protocol", "kairo/1.0")
		w.Header().Set("X-Kairo-Leader-Id", "1")
		w.Header().Set("X-Kairo-Term", "2")
		w.Header().Set("X-Kairo-Conf-Rev", "3")

		if includeNode4.Load() {
			w.Header().Set("X-Kairo-Active-Peers", "1="+r.Host+",4=10.0.0.4:8999")
		} else {
			w.Header().Set("X-Kairo-Active-Peers", "1="+r.Host)
		}

		if r.URL.Path == "/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(StatusResponse{
				NodeID:   1,
				Role:     "Leader",
				Term:     2,
				LeaderID: 1,
			})
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer leaderSrv.Close()

	// 2. Start ClusterTracker seeded ONLY with node 1
	tracker, err := NewClusterTracker([]string{leaderSrv.URL}, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to create tracker: %v", err)
	}
	defer tracker.Close()
	tracker.Start()

	if len(tracker.Nodes()) != 1 {
		t.Fatalf("expected 1 initial node, got %d", len(tracker.Nodes()))
	}

	router := NewRouter(tracker)
	proxySrv := httptest.NewServer(router)
	defer proxySrv.Close()

	// 3. New node joins cluster! Next write to leader carries active peers including node 4
	includeNode4.Store(true)

	req, _ := http.NewRequest(http.MethodPost, proxySrv.URL+"/put", strings.NewReader(`{"key":"foo","value":"bar"}`))
	req.SetBasicAuth("kairo", "kairo-secret")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("failed request: %v", err)
	}
	_ = resp.Body.Close()

	// 4. Verify that Node 4 was dynamically ingested into the tracker on the fly!
	nodes := tracker.Nodes()
	if len(nodes) != 2 {
		t.Fatalf("expected 2 nodes after piggyback discovery, got %d", len(nodes))
	}

	var node4Found bool
	for _, n := range nodes {
		if n.GetID() == 4 && strings.Contains(n.RawAddr, "10.0.0.4:8999") {
			node4Found = true
			if !n.IsHealthy() {
				t.Fatalf("expected discovered Node 4 to be healthy")
			}
		}
	}
	if !node4Found {
		t.Fatalf("expected Node 4 to be discovered via piggyback metadata")
	}
}

// TestProxyClusterEventsHealthPush verifies that leader heartbeat notifications
// pushed via SSE instantly update the proxy's routing table without waiting for polling.
func TestProxyClusterEventsHealthPush(t *testing.T) {
	eventsCh := make(chan string, 10)

	leaderSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Kairo-Leader-Id", "1")
		w.Header().Set("X-Kairo-Term", "1")
		w.Header().Set("X-Kairo-Conf-Rev", "1")

		if r.URL.Path == "/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(StatusResponse{
				NodeID:   1,
				Role:     "Leader",
				Term:     1,
				LeaderID: 1,
			})
			return
		}

		if r.URL.Path == "/cluster/events" {
			flusher, ok := w.(http.Flusher)
			if !ok {
				http.Error(w, "streaming unsupported", 500)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			flusher.Flush()

			for {
				select {
				case <-r.Context().Done():
					return
				case msg, ok := <-eventsCh:
					if !ok {
						return
					}
					_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", "peer_health", msg)
					flusher.Flush()
				}
			}
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer leaderSrv.Close()

	followerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(StatusResponse{
			NodeID:   2,
			Role:     "Follower",
			Term:     1,
			LeaderID: 1,
		})
	}))
	defer followerSrv.Close()

	// Seed tracker with leader and follower with a very long polling interval (1 hour!)
	tracker, err := NewClusterTracker([]string{leaderSrv.URL, followerSrv.URL}, 1*time.Hour)
	if err != nil {
		t.Fatalf("failed to create tracker: %v", err)
	}
	defer tracker.Close()
	defer close(eventsCh)
	tracker.Start()

	// Wait for tracker to discover roles
	time.Sleep(100 * time.Millisecond)

	var node2 *Node
	for _, n := range tracker.Nodes() {
		if n.GetID() == 2 {
			node2 = n
		}
	}
	if node2 == nil || !node2.IsHealthy() {
		t.Fatalf("expected node 2 to be initially healthy")
	}

	// Leader detects peer 2 failed heartbeats and pushes event down the stream
	eventsCh <- `{"type":"peer_health","node_id":2,"healthy":false}`

	// Wait for SSE ingestion
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if !node2.IsHealthy() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if node2.IsHealthy() {
		t.Fatalf("expected node 2 to be marked UNHEALTHY via SSE heartbeat push within 500ms")
	}
}

// TestClusterTracker_EventSemantics verifies Finding 03 proxy fixes:
// 1. leader_change with leader_id=0 demotes existing leader and clears atomic leader cache.
// 2. init does not force an unhealthy node back to healthy.
// 3. conf_change prunes nodes removed from ev.Peers.
func TestClusterTracker_EventSemantics(t *testing.T) {
	ct, err := NewClusterTracker([]string{"http://kairo-1:9000", "http://kairo-2:9000", "http://kairo-3:9000"}, time.Hour)
	if err != nil {
		t.Fatalf("NewClusterTracker: %v", err)
	}

	nodes := ct.Nodes()
	nodes[0].SetID(1)
	nodes[0].SetRole("Leader")
	nodes[0].SetHealthy(true)
	nodes[1].SetID(2)
	nodes[1].SetRole("Follower")
	nodes[1].SetHealthy(false) // currently down
	nodes[2].SetID(3)
	nodes[2].SetRole("Follower")
	nodes[2].SetHealthy(true)
	ct.mu.Lock()
	ct.refreshLeaderCacheLocked()
	ct.mu.Unlock()

	if ct.Leader() == nil || ct.Leader().GetID() != 1 {
		t.Fatalf("expected initial cached leader 1, got %v", ct.Leader())
	}

	// 1. init must NOT force unhealthy node 2 back to healthy
	ct.handleClusterEvent(clusterEventPayload{
		Type:     "init",
		LeaderID: 1,
		Peers:    map[string]string{"1": "kairo-1:9000", "2": "kairo-2:9000", "3": "kairo-3:9000"},
	})
	if nodes[1].IsHealthy() {
		t.Fatalf("init event must not force unhealthy node 2 back to healthy")
	}

	// 2. leader_change with leader_id=0 must demote node 1 and clear Leader() cache
	ct.handleClusterEvent(clusterEventPayload{
		Type:     "leader_change",
		LeaderID: 0,
	})
	if nodes[0].GetRole() == "Leader" {
		t.Fatalf("expected node 1 to be demoted on leader_id=0")
	}
	if ct.Leader() != nil {
		t.Fatalf("expected Leader() cache to be nil after step-down, got %v", ct.Leader())
	}

	// 3. conf_change without node 3 must prune node 3
	ct.handleClusterEvent(clusterEventPayload{
		Type:     "conf_change",
		LeaderID: 1,
		Peers:    map[string]string{"1": "kairo-1:9000", "2": "kairo-2:9000"},
	})
	remaining := ct.Nodes()
	if len(remaining) != 2 {
		t.Fatalf("expected node 3 to be pruned on conf_change, got %d nodes", len(remaining))
	}
	for _, n := range remaining {
		if n.GetID() == 3 {
			t.Fatalf("removed node 3 still present after conf_change")
		}
	}
}

// TestProxyContractAlignment verifies Finding 06:
// 1. /docs and /openapi.yaml bypass auth through the proxy (matching internal/auth.Manager).
// 2. GET /members routes via routeDefault (any healthy node) instead of leader-only routeMutation.
func TestProxyContractAlignment(t *testing.T) {
	followerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			_ = json.NewEncoder(w).Encode(StatusResponse{NodeID: 2, Role: "Follower", Term: 1, LeaderID: 0})
		case "/docs":
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte("<html>docs</html>"))
		case "/openapi.yaml":
			w.Header().Set("Content-Type", "text/yaml")
			_, _ = w.Write([]byte("openapi: 3.1.0"))
		case "/members":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"voters":[1,2,3]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer followerSrv.Close()

	// Cluster has ONLY a healthy follower (no leader)
	tracker, err := NewClusterTracker([]string{followerSrv.URL}, time.Hour)
	if err != nil {
		t.Fatalf("NewClusterTracker: %v", err)
	}
	defer tracker.Close()
	tracker.Start()

	proxySrv := httptest.NewServer(NewRouter(tracker))
	defer proxySrv.Close()

	// 1. /docs and /openapi.yaml succeed without Authorization header
	for _, p := range []string{"/docs", "/openapi.yaml"} {
		resp, err := http.Get(proxySrv.URL + p)
		if err != nil {
			t.Fatalf("GET %s failed: %v", p, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 on unauthenticated %s via proxy, got %d", p, resp.StatusCode)
		}
	}

	// 2. GET /members succeeds on follower without an elected leader
	resp, err := authedGet(proxySrv.URL + "/members")
	if err != nil {
		t.Fatalf("GET /members failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on GET /members without leader, got %d", resp.StatusCode)
	}
}

// TestClusterTracker_ConcurrentCloseSafe verifies Finding 08:
// Close() is idempotent under concurrent callers and exits promptly while runEventStream is sleeping.
func TestClusterTracker_ConcurrentCloseSafe(t *testing.T) {
	ct, err := NewClusterTracker([]string{"http://127.0.0.1:1/"}, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("NewClusterTracker: %v", err)
	}
	ct.Start()

	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ct.Close()
		}()
	}
	wg.Wait()

	if time.Since(start) > 1*time.Second {
		t.Fatalf("Close() took too long (%v); runEventStream likely slept without checking stopCh", time.Since(start))
	}
}
