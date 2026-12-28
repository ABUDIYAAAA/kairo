package raft_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/api"
	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
	"github.com/ABUDIYAAAA/kairo/internal/transport"
	"github.com/ABUDIYAAAA/kairo/internal/wire"
	"github.com/ABUDIYAAAA/kairo/pkg/client"
	"github.com/ABUDIYAAAA/kairo/pkg/proxy"
)

func TestLeaseRBACAndRaftAuthReplicationAndProxyPerUserAuth(t *testing.T) {
	// 1. Spin up a 3-node Raft cluster, each with its own auth.Manager wired via SetAuthSyncHook.
	addrs := map[int]string{
		1: freeTCPAddr(t),
		2: freeTCPAddr(t),
		3: freeTCPAddr(t),
	}
	clientAddrs := map[int]string{
		1: freeTCPAddr(t),
		2: freeTCPAddr(t),
		3: freeTCPAddr(t),
	}

	nodes := make(map[int]*raft.RaftServer, 3)
	trServers := make(map[int]*transport.Server, 3)
	mgrs := make(map[int]*auth.Manager, 3)
	httpSrvs := make(map[int]*httptest.Server, 3)

	for id := 1; id <= 3; id++ {
		peers := make(map[int]string)
		for pid, paddr := range addrs {
			if pid != id {
				peers[pid] = paddr
			}
		}
		srv, err := raft.NewRaftServer(raft.ServerConfig{
			ID:             id,
			Addr:           addrs[id],
			ClientAddr:     clientAddrs[id],
			Peers:          peers,
			ClientPeers:    clientAddrs,
			Storage:        storage.NewMemoryStorage(),
			Transport:      transport.NewClient(300 * time.Millisecond),
			TickInterval:   25 * time.Millisecond,
			ElectionTicks:  10,
			HeartbeatTicks: 2,
		})
		if err != nil {
			t.Fatalf("NewRaftServer(%d) failed: %v", id, err)
		}
		trSrv, err := transport.NewServer(addrs[id], srv)
		if err != nil {
			t.Fatalf("transport.NewServer(%d) failed: %v", id, err)
		}
		trServers[id] = trSrv

		mgr := auth.NewStaticManager("admin", "secret")
		srv.SetAuthSyncHook(func(data []byte) {
			_ = mgr.ApplyReplicatedUsersJSON(data)
		})
		nodes[id] = srv
		mgrs[id] = mgr
		httpSrvs[id] = httptest.NewServer(api.NewHandler(srv, mgr))
	}
	defer func() {
		for id := 1; id <= 3; id++ {
			httpSrvs[id].Close()
			_ = trServers[id].Close()
			nodes[id].Stop()
		}
	}()

	// Wait for leader election.
	var leaderID int
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) && leaderID == 0 {
		for id, srv := range nodes {
			if srv.Role() == state.Leader {
				leaderID = id
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if leaderID == 0 {
		t.Fatal("cluster failed to elect leader")
	}

	// Helper for authenticated HTTP POST.
	doPost := func(baseURL, user, pass, path string, body any) *http.Response {
		b, _ := json.Marshal(body)
		req, err := http.NewRequest(http.MethodPost, baseURL+path, bytes.NewReader(b))
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		req.SetBasicAuth(user, pass)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("HTTP POST %s failed: %v", path, err)
		}
		return resp
	}

	// 2. Create alice (readwrite, prefix app/) and bob (readonly, prefix app/) on the leader.
	for _, u := range []map[string]any{
		{"username": "alice", "password": "alice-pw", "role": "readwrite", "prefixes": []string{"app/"}},
		{"username": "bob", "password": "bob-pw", "role": "readonly", "prefixes": []string{"app/"}},
	} {
		resp := doPost(httpSrvs[leaderID].URL, "admin", "secret", "/auth/users", u)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("create user %v failed: status=%d", u["username"], resp.StatusCode)
		}
	}

	// 3. Verify Raft replicated both users to ALL 3 nodes (including both followers!).
	syncDeadline := time.Now().Add(3 * time.Second)
	for id := 1; id <= 3; id++ {
		ok := false
		for time.Now().Before(syncDeadline) {
			if _, v1 := mgrs[id].VerifyUser("alice", "alice-pw"); v1 {
				if _, v2 := mgrs[id].VerifyUser("bob", "bob-pw"); v2 {
					ok = true
					break
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		if !ok {
			t.Fatalf("node %d did not receive Raft-replicated auth users", id)
		}
	}

	// 4. Verify RBAC on /lease/*: readonly (bob) gets 403; readwrite (alice) succeeds.
	respBobGrant := doPost(httpSrvs[leaderID].URL, "bob", "bob-pw", "/lease/grant", map[string]any{"ttl_ms": 5000})
	respBobGrant.Body.Close()
	if respBobGrant.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden for readonly bob on /lease/grant, got %d", respBobGrant.StatusCode)
	}

	respAliceGrant := doPost(httpSrvs[leaderID].URL, "alice", "alice-pw", "/lease/grant", map[string]any{"ttl_ms": 5000})
	var leaseInfo state.LeaseInfo
	_ = json.NewDecoder(respAliceGrant.Body).Decode(&leaseInfo)
	respAliceGrant.Body.Close()
	if respAliceGrant.StatusCode != http.StatusOK || leaseInfo.ID == 0 {
		t.Fatalf("expected 200 OK for readwrite alice on /lease/grant, got status=%d info=%+v", respAliceGrant.StatusCode, leaseInfo)
	}

	respBobKA := doPost(httpSrvs[leaderID].URL, "bob", "bob-pw", "/lease/keepalive", map[string]any{"lease_id": leaseInfo.ID})
	respBobKA.Body.Close()
	if respBobKA.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden for readonly bob on /lease/keepalive, got %d", respBobKA.StatusCode)
	}

	respBobRevoke := doPost(httpSrvs[leaderID].URL, "bob", "bob-pw", "/lease/revoke", map[string]any{"lease_id": leaseInfo.ID})
	respBobRevoke.Body.Close()
	if respBobRevoke.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden for readonly bob on /lease/revoke, got %d", respBobRevoke.StatusCode)
	}

	respAliceRevoke := doPost(httpSrvs[leaderID].URL, "alice", "alice-pw", "/lease/revoke", map[string]any{"lease_id": leaseInfo.ID})
	respAliceRevoke.Body.Close()
	if respAliceRevoke.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK for readwrite alice on /lease/revoke, got %d", respAliceRevoke.StatusCode)
	}

	// 5. Verify kairo-proxy forwards & validates per-user credentials (HTTP + KRP1) even when
	// proxy itself is only configured with static admin/secret!
	// Start a muxed HTTP+KRP1 server on the leader so proxy can route both HTTP and KRP1.
	muxAddr := freeTCPAddr(t)
	wireSrv := wire.NewHandlerServer(nodes[leaderID], mgrs[leaderID])
	muxLn, err := net.Listen("tcp", muxAddr)
	if err != nil {
		t.Fatalf("listen muxAddr: %v", err)
	}
	ml := wire.NewMuxListener(muxLn, wireSrv.ServeConn)
	backendHTTP := &http.Server{Handler: api.NewHandler(nodes[leaderID], mgrs[leaderID])}
	go func() { _ = backendHTTP.Serve(ml) }()
	defer func() {
		_ = backendHTTP.Close()
		_ = wireSrv.Close()
	}()

	proxyAddr := freeTCPAddr(t)
	pSrv, err := proxy.NewServer(proxy.Config{
		ListenAddr:   proxyAddr,
		Endpoints:    []string{"http://" + muxAddr},
		AuthUser:     "admin",
		AuthPassword: "secret",
	})
	if err != nil {
		t.Fatalf("proxy.NewServer failed: %v", err)
	}
	go func() { _ = pSrv.Start() }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = pSrv.Close(ctx)
	}()

	// Wait for proxy to discover the leader.
	time.Sleep(300 * time.Millisecond)

	ctx := context.Background()

	// Test per-user creds through proxy over BOTH HTTP and KRP1!
	for _, forceHTTP := range []bool{true, false} {
		mode := "KRP1"
		endpoint := "kairo://" + proxyAddr
		if forceHTTP {
			mode = "HTTP"
			endpoint = "http://" + proxyAddr
		}
		t.Run("ProxyPerUser_"+mode, func(t *testing.T) {
			aliceCli, err := client.New(client.Config{
				Endpoints: []string{endpoint},
				Username:  "alice",
				Password:  "alice-pw",
				ForceHTTP: forceHTTP,
			})
			if err != nil {
				t.Fatalf("alice client.New: %v", err)
			}
			defer func() { _ = aliceCli.Close() }()

			key := fmt.Sprintf("app/%s/hello", mode)
			if _, err := aliceCli.Put(ctx, key, "from-alice"); err != nil {
				t.Fatalf("alice Put(%s) through proxy failed: %v", key, err)
			}
			// alice must be rejected on forbidden prefix "secret/"
			if _, err := aliceCli.Put(ctx, "secret/denied", "nope"); err == nil {
				t.Fatalf("expected alice Put(secret/denied) to be rejected by upstream RBAC")
			}

			bobCli, err := client.New(client.Config{
				Endpoints: []string{endpoint},
				Username:  "bob",
				Password:  "bob-pw",
				ForceHTTP: forceHTTP,
			})
			if err != nil {
				t.Fatalf("bob client.New: %v", err)
			}
			defer func() { _ = bobCli.Close() }()

			if got, err := bobCli.Get(ctx, key); err != nil || got.Value != "from-alice" {
				t.Fatalf("bob Get(%s) through proxy failed: (%+v, %v)", key, got, err)
			}
			if _, err := bobCli.Put(ctx, "app/bob-write", "nope"); err == nil {
				t.Fatalf("expected readonly bob Put(app/bob-write) to be rejected by upstream RBAC")
			}
		})
	}
}
