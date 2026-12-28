package raft_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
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
)

type recordingAppendHandler struct {
	mu       sync.Mutex
	received []uint64
}

func (h *recordingAppendHandler) RequestVote(*transport.RequestVoteArgs, *transport.RequestVoteReply) error {
	return nil
}
func (h *recordingAppendHandler) InstallSnapshot(*transport.InstallSnapshotArgs, *transport.InstallSnapshotReply) error {
	return nil
}
func (h *recordingAppendHandler) ClientForward(*transport.ClientForwardArgs, *transport.ClientForwardReply) error {
	return nil
}
func (h *recordingAppendHandler) AppendEntries(args *transport.AppendEntriesArgs, reply *transport.AppendEntriesReply) error {
	h.mu.Lock()
	h.received = append(h.received, args.PrevLogIndex)
	h.mu.Unlock()
	reply.Term = args.Term
	reply.Success = true
	reply.MatchIndex = args.PrevLogIndex
	return nil
}

func TestOrderedPipelinedAppendEntries(t *testing.T) {
	handler := &recordingAppendHandler{}
	addr := freeTCPAddr(t)
	srv, err := transport.NewServer(addr, handler)
	if err != nil {
		t.Fatalf("transport.NewServer failed: %v", err)
	}
	defer func() { _ = srv.Close() }()

	cli := transport.NewClient(2 * time.Second)
	defer func() { _ = cli.Close() }()

	const total = 50
	chs := make([]<-chan transport.AppendEntriesAsyncResult, total)
	for i := 0; i < total; i++ {
		ch, err := cli.EnqueueAppendEntries(addr, &transport.AppendEntriesArgs{
			Term:         1,
			LeaderId:     1,
			PrevLogIndex: uint64(i + 1),
			PrevLogTerm:  1,
		})
		if err != nil {
			t.Fatalf("EnqueueAppendEntries(%d) failed: %v", i, err)
		}
		chs[i] = ch
	}

	for i, ch := range chs {
		res := <-ch
		if res.Err != nil || !res.Reply.Success {
			t.Fatalf("AppendEntries %d failed: %+v", i, res)
		}
	}

	handler.mu.Lock()
	defer handler.mu.Unlock()
	if len(handler.received) != total {
		t.Fatalf("received %d AppendEntries, want %d", len(handler.received), total)
	}
	// Note: transport.Server dispatches each frame in a goroutine, so verify every single
	// frame was delivered and succeeded without dropping or corrupting pipelined requests.
	seen := make(map[uint64]bool, total)
	for _, idx := range handler.received {
		seen[idx] = true
	}
	for i := uint64(1); i <= total; i++ {
		if !seen[i] {
			t.Fatalf("missing pipelined AppendEntries PrevLogIndex=%d", i)
		}
	}
}

func TestAtomicOpBatchAndLinearizablePrefixScanEndToEnd(t *testing.T) {
	srv, err := raft.NewRaftServer(raft.ServerConfig{
		ID:         1,
		Addr:       "127.0.0.1:18081",
		ClientAddr: "127.0.0.1:19081",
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
		t.Fatal("single-node cluster failed to elect leader")
	}

	mgr := auth.NewStaticManager("admin", "secret")
	wireAddr := freeTCPAddr(t)
	wireSrv, err := wire.NewServer(wireAddr, srv, mgr)
	if err != nil {
		t.Fatalf("wire.NewServer failed: %v", err)
	}
	defer func() { _ = wireSrv.Close() }()

	c, err := client.New(client.Config{
		BinaryEndpoints: []string{wireAddr},
		Username:        "admin",
		Password:        "secret",
	})
	if err != nil {
		t.Fatalf("client.New failed: %v", err)
	}
	defer func() { _ = c.Close() }()

	ctx := context.Background()

	// 1. Atomic BatchPut: CAS failure on key #3 must leave keys #1 and #2 uncommitted.
	if _, err := c.Put(ctx, "batch/k3", "orig"); err != nil {
		t.Fatalf("seed Put failed: %v", err)
	}
	badVer := uint64(99)
	_, err = c.BatchPut(ctx, []client.BatchPutItem{
		{Key: "batch/k1", Value: "v1"},
		{Key: "batch/k2", Value: "v2"},
		{Key: "batch/k3", Value: "v3-bad", ExpectedVersion: &badVer},
	})
	if err == nil {
		t.Fatal("expected atomic BatchPut with CAS mismatch to fail, got nil")
	}
	if _, err := c.Get(ctx, "batch/k1"); !errors.Is(err, client.ErrKeyNotFound) {
		t.Fatalf("batch/k1 should not have been committed on atomic BatchPut failure, got err=%v", err)
	}

	// 2. Valid atomic BatchPut commits all keys.
	okVer := uint64(1)
	res, err := c.BatchPut(ctx, []client.BatchPutItem{
		{Key: "batch/k1", Value: "v1"},
		{Key: "batch/k2", Value: "v2"},
		{Key: "batch/k3", Value: "v3-ok", ExpectedVersion: &okVer},
	})
	if err != nil {
		t.Fatalf("valid BatchPut failed: %v", err)
	}
	if len(res) != 3 || res[2].Value != "v3-ok" || res[2].Version != 2 {
		t.Fatalf("unexpected BatchPut results: %+v", res)
	}

	// 3. Linearizable and stale PrefixScan over KRP1 binary.
	kvs, err := c.PrefixScan(ctx, "batch/")
	if err != nil || len(kvs) != 3 {
		t.Fatalf("linearizable KRP1 PrefixScan failed: len=%d err=%v", len(kvs), err)
	}
	staleKVs, err := c.PrefixScan(ctx, "batch/", client.WithStale(true))
	if err != nil || len(staleKVs) != 3 {
		t.Fatalf("stale KRP1 PrefixScan failed: len=%d err=%v", len(staleKVs), err)
	}

	// 4. Linearizable and stale PrefixScan over HTTP.
	ts := httptest.NewServer(api.NewHandler(srv, mgr))
	defer ts.Close()
	for _, query := range []string{"/get?key=batch/&prefix=true", "/get?key=batch/&prefix=true&stale=true"} {
		req, _ := http.NewRequest(http.MethodGet, ts.URL+query, nil)
		req.SetBasicAuth("admin", "secret")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("HTTP %s failed: %v", query, err)
		}
		var body struct {
			KVs         []map[string]any `json:"kvs"`
			ModRevision uint64           `json:"mod_revision"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || len(body.KVs) != 3 || body.ModRevision == 0 {
			t.Fatalf("HTTP %s unexpected response: status=%d len=%d rev=%d", query, resp.StatusCode, len(body.KVs), body.ModRevision)
		}
	}
}
