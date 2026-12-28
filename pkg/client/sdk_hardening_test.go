package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ABUDIYAAAA/kairo/internal/wire"
)

func TestKeyTooLargeRejectedBeforeWireEncode(t *testing.T) {
	c, err := New(Config{
		Endpoints: []string{"http://127.0.0.1:1"},
		ForceHTTP: true,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer func() { _ = c.Close() }()

	oversized := strings.Repeat("k", wire.MaxKeyBytes+1)
	ctx := context.Background()

	if _, err := c.Get(ctx, oversized); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("Get oversized key: got %v, want ErrKeyTooLarge", err)
	}
	if _, err := c.Put(ctx, oversized, "v"); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("Put oversized key: got %v, want ErrKeyTooLarge", err)
	}
	if _, err := c.Delete(ctx, oversized); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("Delete oversized key: got %v, want ErrKeyTooLarge", err)
	}
	if _, err := c.PrefixScan(ctx, oversized); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("PrefixScan oversized prefix: got %v, want ErrKeyTooLarge", err)
	}
	wch := c.Watch(ctx, oversized)
	resp := <-wch
	if !errors.Is(resp.Err, ErrKeyTooLarge) {
		t.Fatalf("Watch oversized key: got %v, want ErrKeyTooLarge", resp.Err)
	}
}

func TestClusterAdminClientAPI(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"node_id": 1, "role": "Leader", "term": 5, "leader_id": 1, "revision": 42,
		})
	})
	mux.HandleFunc("/cluster/members", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"leader_id": 1, "term": 5, "voters": []int{1, 2, 3},
		})
	})
	mux.HandleFunc("/cluster/add", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "applied", "voters": []int{1, 2, 3}, "learners": []int{4},
		})
	})
	mux.HandleFunc("/cluster/promote", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "applied", "voters": []int{1, 2, 3, 4},
		})
	})
	mux.HandleFunc("/cluster/remove", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "applied", "voters": []int{1, 2, 3},
		})
	})
	mux.HandleFunc("/snapshot", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok"})
	})

	ts := httptest.NewServer(mux)
	defer ts.Close()

	c, err := New(Config{
		Endpoints: []string{ts.URL},
		ForceHTTP: true,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer func() { _ = c.Close() }()

	ctx := context.Background()
	cc := c.Cluster()

	st, err := cc.Status(ctx)
	if err != nil || st.NodeID != 1 || st.Role != "Leader" || st.Revision != 42 {
		t.Fatalf("Status mismatch: (%+v, %v)", st, err)
	}
	mem, err := cc.Members(ctx)
	if err != nil || len(mem.Voters) != 3 {
		t.Fatalf("Members mismatch: (%+v, %v)", mem, err)
	}
	addRes, err := cc.AddMember(ctx, 4, "127.0.0.1:8004", "127.0.0.1:9004")
	if err != nil || len(addRes.Learners) != 1 || addRes.Learners[0] != 4 {
		t.Fatalf("AddMember mismatch: (%+v, %v)", addRes, err)
	}
	promRes, err := cc.PromoteMember(ctx, 4)
	if err != nil || len(promRes.Voters) != 4 {
		t.Fatalf("PromoteMember mismatch: (%+v, %v)", promRes, err)
	}
	remRes, err := cc.RemoveMember(ctx, 4)
	if err != nil || len(remRes.Voters) != 3 {
		t.Fatalf("RemoveMember mismatch: (%+v, %v)", remRes, err)
	}
	if err := cc.Snapshot(ctx); err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}
}
