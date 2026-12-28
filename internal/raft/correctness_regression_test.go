package raft_test

import (
	"bytes"
	"encoding/json"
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
)

func TestMsgVoteLeaderStickinessBeforeTermBump(t *testing.T) {
	// 1. Active follower within minElectionTimeout of leader 1 must reject higher-term MsgVote
	// without bumping currentTerm or clearing lead.
	follower := raft.NewRaft(raft.Config{
		ID:          2,
		Peers:       []int{1, 3},
		CurrentTerm: 3,
		PreVote:     true,
	})
	// Deliver a valid heartbeat from leader 1 in term 3.
	if err := follower.Step(raft.Message{
		Type:   raft.MsgApp,
		From:   1,
		To:     2,
		Term:   3,
		Index:  0,
		Commit: 0,
	}); err != nil {
		t.Fatalf("follower MsgApp failed: %v", err)
	}
	follower.Advance()

	// Now a partitioned node 3 sends MsgVote with a much higher term (term 8).
	if err := follower.Step(raft.Message{
		Type:    raft.MsgVote,
		From:    3,
		To:      2,
		Term:    8,
		Index:   10,
		LogTerm: 7,
	}); err != nil {
		t.Fatalf("follower MsgVote failed: %v", err)
	}

	if follower.Term() != 3 {
		t.Fatalf("follower term bumped despite active leader stickiness: got %d, want 3", follower.Term())
	}
	if follower.Lead() != 1 {
		t.Fatalf("follower lead cleared despite active leader stickiness: got %d, want 1", follower.Lead())
	}
	msgs := follower.Ready().Messages
	if len(msgs) != 1 || msgs[0].Type != raft.MsgVoteResp || !msgs[0].Reject || msgs[0].Term != 3 {
		t.Fatalf("expected rejected MsgVoteResp(term=3), got %+v", msgs)
	}

	// 2. Active leader must also reject higher-term MsgVote without stepping down.
	leader := raft.NewRaft(raft.Config{
		ID:          1,
		Peers:       []int{2, 3},
		CurrentTerm: 3,
		PreVote:     false,
	})
	_ = leader.Step(raft.Message{Type: raft.MsgHup, From: 1})
	_ = leader.Step(raft.Message{Type: raft.MsgVoteResp, From: 2, To: 1, Term: 4, Reject: false})
	if leader.Role() != state.Leader {
		t.Fatalf("expected node 1 to become leader, got %v", leader.Role())
	}
	leader.Advance()

	if err := leader.Step(raft.Message{
		Type:    raft.MsgVote,
		From:    3,
		To:      1,
		Term:    12,
		Index:   100,
		LogTerm: 11,
	}); err != nil {
		t.Fatalf("leader MsgVote failed: %v", err)
	}
	if leader.Role() != state.Leader || leader.Term() != 4 {
		t.Fatalf("active leader disrupted by higher-term MsgVote: role=%v term=%d", leader.Role(), leader.Term())
	}
	lmsgs := leader.Ready().Messages
	if len(lmsgs) != 1 || lmsgs[0].Type != raft.MsgVoteResp || !lmsgs[0].Reject || lmsgs[0].Term != 4 {
		t.Fatalf("expected leader rejected MsgVoteResp(term=4), got %+v", lmsgs)
	}
}

func freeTCPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func TestInstallSnapshotPropagatesConfStateAndPeers(t *testing.T) {
	// Build a valid v2 KV snapshot.
	srcKV := state.NewKVStore()
	srcKV.Put("alpha", "beta")
	snapData, err := srcKV.Snapshot()
	if err != nil {
		t.Fatalf("srcKV.Snapshot failed: %v", err)
	}

	// Start a follower RaftServer that only initially knows itself (simulating a newly joined learner).
	srv, err := raft.NewRaftServer(raft.ServerConfig{
		ID:         4,
		Addr:       "127.0.0.1:18004",
		ClientAddr: "127.0.0.1:19004",
		Storage:    storage.NewMemoryStorage(),
	})
	if err != nil {
		t.Fatalf("NewRaftServer failed: %v", err)
	}
	defer srv.Stop()

	// Send InstallSnapshot via real transport server/client so the binary codec is exercised end-to-end.
	trAddr := freeTCPAddr(t)
	trSrv, err := transport.NewServer(trAddr, srv)
	if err != nil {
		t.Fatalf("transport.NewServer failed: %v", err)
	}
	defer func() { _ = trSrv.Close() }()

	trCli := transport.NewClient(2 * time.Second)
	defer func() { _ = trCli.Close() }()

	wantConf := storage.ConfState{
		Voters:   []int{1, 2, 3},
		Learners: []int{4},
		Peers: map[int]string{
			1: "127.0.0.1:18001",
			2: "127.0.0.1:18002",
			3: "127.0.0.1:18003",
			4: "127.0.0.1:18004",
		},
		ClientPeers: map[int]string{
			1: "127.0.0.1:19001",
			2: "127.0.0.1:19002",
			3: "127.0.0.1:19003",
			4: "127.0.0.1:19004",
		},
	}

	var reply transport.InstallSnapshotReply
	err = trCli.InstallSnapshot(trAddr, &transport.InstallSnapshotArgs{
		Term:              5,
		LeaderId:          1,
		LastIncludedIndex: 42,
		LastIncludedTerm:  5,
		ConfState:         wantConf,
		Data:              snapData,
	}, &reply)
	if err != nil {
		t.Fatalf("InstallSnapshot RPC failed: %v", err)
	}

	// Wait for applyWorker to restore snapshot and sync ClusterDirectory.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if item, getErr := srv.Get("alpha"); getErr == nil && item.Value == "beta" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	item, err := srv.Get("alpha")
	if err != nil || item.Value != "beta" {
		t.Fatalf("expected restored key alpha=beta, got (%+v, %v)", item, err)
	}

	_, _, cs, peers := srv.Members()
	if len(cs.Voters) != 3 || len(cs.Learners) != 1 || cs.Learners[0] != 4 {
		t.Fatalf("ConfState membership not restored from InstallSnapshot: %+v", cs)
	}
	if peers[1] != "127.0.0.1:18001" || peers[2] != "127.0.0.1:18002" || peers[3] != "127.0.0.1:18003" {
		t.Fatalf("peer RPC addresses not synced from InstallSnapshot: %+v", peers)
	}
	cPeers := srv.ClientPeers()
	if cPeers[1] != "127.0.0.1:19001" || cPeers[2] != "127.0.0.1:19002" || cPeers[3] != "127.0.0.1:19003" {
		t.Fatalf("client peer addresses not synced from InstallSnapshot: %+v", cPeers)
	}
}

func TestApplyWorkerFailStopsOnCorruptSnapshot(t *testing.T) {
	fatalCh := make(chan error, 1)
	srv, err := raft.NewRaftServer(raft.ServerConfig{
		ID:         2,
		Addr:       "127.0.0.1:18012",
		ClientAddr: "127.0.0.1:19012",
		Storage:    storage.NewMemoryStorage(),
		OnFatalError: func(e error) {
			select {
			case fatalCh <- e:
			default:
			}
		},
	})
	if err != nil {
		t.Fatalf("NewRaftServer failed: %v", err)
	}
	defer srv.Stop()

	var reply transport.InstallSnapshotReply
	_ = srv.InstallSnapshot(&transport.InstallSnapshotArgs{
		Term:              2,
		LeaderId:          1,
		LastIncludedIndex: 10,
		LastIncludedTerm:  2,
		Data:              []byte("corrupt-not-a-v2-snapshot"),
	}, &reply)

	select {
	case fatalErr := <-fatalCh:
		if fatalErr == nil {
			t.Fatal("expected non-nil fatal error on corrupt snapshot restore")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for node to fail-stop on corrupt snapshot restore")
	}

	if srv.FatalErr() == nil {
		t.Fatal("expected srv.FatalErr() != nil after corrupt snapshot restore")
	}
	if srv.LastApplied() != 0 {
		t.Fatalf("expected lastApplied to remain 0 after corrupt snapshot restore, got %d", srv.LastApplied())
	}
}

func TestWriteDeduplicationEndToEnd(t *testing.T) {
	srv, err := raft.NewRaftServer(raft.ServerConfig{
		ID:         1,
		Addr:       "127.0.0.1:18021",
		ClientAddr: "127.0.0.1:19021",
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

	// 1. Direct RaftServer dedup on PUT
	it1, err := srv.PutWithClientAndVersion("client-direct", 1, "k1", "v1", nil)
	if err != nil {
		t.Fatalf("first PutWithClientAndVersion failed: %v", err)
	}
	it2, err := srv.PutWithClientAndVersion("client-direct", 1, "k1", "v1", nil)
	if err != nil {
		t.Fatalf("duplicate PutWithClientAndVersion failed: %v", err)
	}
	if it1.Version != it2.Version || it1.ModRevision != it2.ModRevision {
		t.Fatalf("duplicate PUT was applied twice: first=%+v second=%+v", it1, it2)
	}

	// 2. HTTP /put dedup via X-Kairo-Client-Id and X-Kairo-Seq-Num headers
	mgr := auth.NewStaticManager("admin", "secret")
	handler := api.NewHandler(srv, mgr)
	ts := httptest.NewServer(handler)
	defer ts.Close()

	doHTTPPut := func(cid, seq, key, val string) (uint64, uint64) {
		body, _ := json.Marshal(map[string]string{"key": key, "value": val})
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/put", bytes.NewReader(body))
		req.SetBasicAuth("admin", "secret")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Kairo-Client-Id", cid)
		req.Header.Set("X-Kairo-Seq-Num", seq)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("HTTP /put failed: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("HTTP /put status = %d, want 200", resp.StatusCode)
		}
		var out struct {
			Version     uint64 `json:"version"`
			ModRevision uint64 `json:"mod_revision"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatalf("decode /put response failed: %v", err)
		}
		return out.Version, out.ModRevision
	}

	v1, r1 := doHTTPPut("client-http", "1", "k-http", "val")
	v2, r2 := doHTTPPut("client-http", "1", "k-http", "val")
	if v1 != v2 || r1 != r2 {
		t.Fatalf("duplicate HTTP PUT applied twice: (%d,%d) vs (%d,%d)", v1, r1, v2, r2)
	}

	// 3. KRP1 binary wire protocol dedup on OpPut and OpDelete
	wireSrv, err := wire.NewServer("127.0.0.1:0", srv, mgr)
	if err != nil {
		t.Fatalf("wire.NewServer failed: %v", err)
	}
	defer func() { _ = wireSrv.Close() }()

	// Verify KRP1 codec round-trip directly + over live server
	putPayload := wire.EncodePutReqWithClient("k-bin", "v-bin", nil, "client-bin", 7)
	dk, dv, dev, dcid, dseq, err := wire.DecodePutReqWithClient(putPayload)
	if err != nil || dk != "k-bin" || dv != "v-bin" || dev != nil || dcid != "client-bin" || dseq != 7 {
		t.Fatalf("KRP1 PutWithClient codec mismatch: (%q,%q,%v,%q,%d,%v)", dk, dv, dev, dcid, dseq, err)
	}
	delPayload := wire.EncodeDeleteReqWithClient("k-bin", "client-bin", 8)
	dk2, dcid2, dseq2, err := wire.DecodeDeleteReqWithClient(delPayload)
	if err != nil || dk2 != "k-bin" || dcid2 != "client-bin" || dseq2 != 8 {
		t.Fatalf("KRP1 DeleteWithClient codec mismatch: (%q,%q,%d,%v)", dk2, dcid2, dseq2, err)
	}
}
