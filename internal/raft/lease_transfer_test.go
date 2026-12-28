package raft_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/api"
	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
	"github.com/ABUDIYAAAA/kairo/internal/transport"
	"github.com/ABUDIYAAAA/kairo/pkg/client"
)

func TestTTLAndLeaseAutomaticExpirationEndToEnd(t *testing.T) {
	srv, err := raft.NewRaftServer(raft.ServerConfig{
		ID:         1,
		Addr:       "127.0.0.1:18101",
		ClientAddr: "127.0.0.1:19101",
		Storage:    storage.NewMemoryStorage(),
	})
	if err != nil {
		t.Fatalf("NewRaftServer failed: %v", err)
	}
	defer srv.Stop()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && srv.Role() != state.Leader {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.Role() != state.Leader {
		t.Fatal("failed to elect single-node leader")
	}

	mgr := auth.NewStaticManager("admin", "secret")
	ts := httptest.NewServer(api.NewHandler(srv, mgr))
	defer ts.Close()

	c, err := client.New(client.Config{
		Endpoints: []string{ts.URL},
		Username:  "admin",
		Password:  "secret",
		ForceHTTP: true,
	})
	if err != nil {
		t.Fatalf("client.New failed: %v", err)
	}
	defer func() { _ = c.Close() }()

	ctx := context.Background()

	// 1. Standalone TTL key expires automatically via leader's 200ms sweeper.
	if _, err := c.Put(ctx, "ttl/k1", "temp", client.WithTTL(250*time.Millisecond)); err != nil {
		t.Fatalf("Put WithTTL failed: %v", err)
	}
	if kv, err := c.Get(ctx, "ttl/k1"); err != nil || kv.Value != "temp" {
		t.Fatalf("expected ttl/k1=temp immediately, got (%+v, %v)", kv, err)
	}

	// 2. Lease with 300ms TTL + attached lock key expires automatically.
	lease, err := c.GrantLease(ctx, 300*time.Millisecond)
	if err != nil || lease.ID == 0 {
		t.Fatalf("GrantLease failed: (%+v, %v)", lease, err)
	}
	if _, err := c.Put(ctx, "lock/job1", "worker-A", client.WithLease(lease.ID)); err != nil {
		t.Fatalf("Put WithLease failed: %v", err)
	}

	// Wait for sweeper to deterministically expire both.
	expDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(expDeadline) {
		_, err1 := c.Get(ctx, "ttl/k1")
		_, err2 := c.Get(ctx, "lock/job1")
		if errors.Is(err1, client.ErrKeyNotFound) && errors.Is(err2, client.ErrKeyNotFound) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("timed out waiting for TTL key and leased key to expire")
}

func TestGracefulLeadershipTransferThreeNodes(t *testing.T) {
	addrs := map[int]string{
		1: freeTCPAddr(t),
		2: freeTCPAddr(t),
		3: freeTCPAddr(t),
	}

	servers := make(map[int]*raft.RaftServer, 3)
	trServers := make(map[int]*transport.Server, 3)

	for id := 1; id <= 3; id++ {
		peers := make(map[int]string, 2)
		for pid, paddr := range addrs {
			if pid != id {
				peers[pid] = paddr
			}
		}
		srv, err := raft.NewRaftServer(raft.ServerConfig{
			ID:             id,
			Addr:           addrs[id],
			Peers:          peers,
			Storage:        storage.NewMemoryStorage(),
			Transport:      transport.NewClient(300 * time.Millisecond),
			TickInterval:   25 * time.Millisecond,
			ElectionTicks:  10,
			HeartbeatTicks: 2,
		})
		if err != nil {
			t.Fatalf("NewRaftServer %d failed: %v", id, err)
		}
		servers[id] = srv
		trSrv, err := transport.NewServer(addrs[id], srv)
		if err != nil {
			t.Fatalf("transport.NewServer %d failed: %v", id, err)
		}
		trServers[id] = trSrv
	}
	defer func() {
		for id := 1; id <= 3; id++ {
			_ = trServers[id].Close()
			servers[id].Stop()
		}
	}()

	// Wait for initial leader election.
	var leaderID int
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && leaderID == 0 {
		for id, srv := range servers {
			if srv.Role() == state.Leader {
				leaderID = id
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if leaderID == 0 {
		t.Fatal("3-node cluster failed to elect initial leader")
	}

	// Commit a write so all nodes have committed entries.
	if _, err := servers[leaderID].Put("before-transfer", "ok"); err != nil {
		t.Fatalf("Put before transfer failed: %v", err)
	}

	targetID := (leaderID % 3) + 1
	if err := servers[leaderID].TransferLeader(targetID); err != nil {
		t.Fatalf("TransferLeader(%d -> %d) failed: %v", leaderID, targetID, err)
	}

	// Verify targetID becomes leader cleanly via MsgTimeoutNow (bypassing leader stickiness).
	tDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(tDeadline) {
		if servers[targetID].Role() == state.Leader {
			// Confirm new leader can commit writes immediately.
			if _, err := servers[targetID].Put("after-transfer", "ok"); err == nil {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("leadership did not transfer from node %d to target node %d in time", leaderID, targetID)
}
