package raft

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
	"github.com/ABUDIYAAAA/kairo/internal/transport"
)

// TestRPCCorrelator_TimeoutDoesNotCrossWires verifies that cancelling an RPC on timeout
// never causes its late response to wake a different in-flight RPC from the same peer.
func TestRPCCorrelator_TimeoutDoesNotCrossWires(t *testing.T) {
	c := newRPCCorrelator()

	id1, ch1 := c.registerApp()
	id2, ch2 := c.registerApp()

	// RPC #1 times out and unregisters itself
	c.cancelApp(id1)

	// Late response for RPC #1 arrives; must be discarded and must NOT wake ch2
	if delivered := c.deliverApp(id1, transport.AppendEntriesReply{Term: 1, Success: false, MatchIndex: 1}); delivered {
		t.Fatalf("expected cancelled ReqID %d not to be delivered", id1)
	}
	select {
	case got := <-ch2:
		t.Fatalf("RPC #2 received RPC #1's stale reply: %+v", got)
	default:
	}

	// Response for RPC #2 arrives and wakes ch2 with the exact reply
	want := transport.AppendEntriesReply{Term: 2, Success: true, MatchIndex: 42}
	if delivered := c.deliverApp(id2, want); !delivered {
		t.Fatalf("expected ReqID %d to be delivered", id2)
	}
	select {
	case got := <-ch2:
		if got != want {
			t.Fatalf("expected %+v, got %+v", want, got)
		}
	default:
		t.Fatalf("expected ch2 to receive reply")
	}

	// ch1 must remain empty
	select {
	case got := <-ch1:
		t.Fatalf("cancelled ch1 unexpectedly received reply: %+v", got)
	default:
	}
}

// TestPureRaftFSM_EchoesReqID verifies that Raft.Step echoes Message.ReqID onto
// MsgVoteResp, MsgPreVoteResp, MsgAppResp, and MsgSnapResp.
func TestPureRaftFSM_EchoesReqID(t *testing.T) {
	r := NewRaft(Config{ID: 1, Peers: []int{2, 3}})

	_ = r.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 1, Index: 0, LogTerm: 0, ReqID: 101})
	rd := r.Ready()
	if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgAppResp || rd.Messages[0].ReqID != 101 {
		t.Fatalf("expected MsgAppResp with ReqID 101, got %+v", rd.Messages)
	}
	r.Advance()

	_ = r.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 2, Index: 0, LogTerm: 0, ReqID: 202})
	rd = r.Ready()
	if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgVoteResp || rd.Messages[0].ReqID != 202 {
		t.Fatalf("expected MsgVoteResp with ReqID 202, got %+v", rd.Messages)
	}
	r.Advance()

	_ = r.Step(Message{Type: MsgPreVote, From: 3, To: 1, Term: 3, Index: 0, LogTerm: 0, ReqID: 303})
	rd = r.Ready()
	if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgPreVoteResp || rd.Messages[0].ReqID != 303 {
		t.Fatalf("expected MsgPreVoteResp with ReqID 303, got %+v", rd.Messages)
	}
	r.Advance()

	_ = r.Step(Message{
		Type:     MsgSnap,
		From:     2,
		To:       1,
		Term:     2,
		ReqID:    404,
		Snapshot: &Snapshot{Metadata: storage.SnapshotMeta{LastIncludedIndex: 5, LastIncludedTerm: 2}},
	})
	rd = r.Ready()
	if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgSnapResp || rd.Messages[0].ReqID != 404 {
		t.Fatalf("expected MsgSnapResp with ReqID 404, got %+v", rd.Messages)
	}
	r.Advance()
}

// TestProposeConfChange_ImmediateValidationError verifies that synchronous ProposeConfChange
// returns FSM validation errors immediately rather than hanging until context deadline.
func TestProposeConfChange_ImmediateValidationError(t *testing.T) {
	store := storage.NewMemoryStorage()
	rs, err := NewRaftServer(ServerConfig{
		ID:      1,
		Addr:    "127.0.0.1:0",
		Peers:   map[int]string{},
		Storage: store,
	})
	if err != nil {
		t.Fatalf("NewRaftServer: %v", err)
	}
	defer rs.Stop()

	// Wait for single-node leader election and initial current-term no-op commit
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if rs.Role() == state.Leader {
			if _, err := rs.Put("init", "ok"); err == nil {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if rs.Role() != state.Leader {
		t.Fatalf("single node failed to become leader")
	}

	// Attempt to add node 1 (already exists) with a long context — must fail immediately with ErrNodeExists
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	start := time.Now()
	err = rs.ProposeConfChange(ctx, storage.ConfChange{
		Type:   storage.ConfAddLearner,
		NodeID: 1,
		Addr:   "127.0.0.1:19999",
	})
	elapsed := time.Since(start)

	if !errors.Is(err, ErrNodeExists) {
		t.Fatalf("expected ErrNodeExists, got %v", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("expected immediate validation error, took %v", elapsed)
	}

	// Attempt to remove nonexistent node 99 — must fail immediately with ErrNodeNotFound
	err = rs.ProposeConfChange(ctx, storage.ConfChange{
		Type:   storage.ConfRemoveNode,
		NodeID: 99,
	})
	if !errors.Is(err, ErrNodeNotFound) {
		t.Fatalf("expected ErrNodeNotFound, got %v", err)
	}
}

type failOnAppendStorage struct {
	*storage.MemoryStorage
	failAppend atomic.Bool
}

func (f *failOnAppendStorage) Append(entries ...storage.LogEntry) error {
	if f.failAppend.Load() {
		return errors.New("injected disk I/O error: ENOSPC")
	}
	return f.MemoryStorage.Append(entries...)
}

// TestRaftServer_FailStopOnStorageError verifies that a storage persistence failure
// immediately fail-stops the node, invokes OnFatalError, revokes the lease, wakes
// pending proposals with ErrStorageFatal, and exits cleanly on Stop().
func TestRaftServer_FailStopOnStorageError(t *testing.T) {
	store := &failOnAppendStorage{MemoryStorage: storage.NewMemoryStorage()}
	fatalCh := make(chan error, 1)

	rs, err := NewRaftServer(ServerConfig{
		ID:      1,
		Addr:    "127.0.0.1:0",
		Peers:   map[int]string{},
		Storage: store,
		OnFatalError: func(err error) {
			fatalCh <- err
		},
	})
	if err != nil {
		t.Fatalf("NewRaftServer: %v", err)
	}
	defer rs.Stop()

	// Wait for leader election and first commit
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if rs.Role() == state.Leader {
			if _, err := rs.Put("k0", "v0"); err == nil {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if rs.Role() != state.Leader {
		t.Fatalf("single node failed to become leader")
	}

	// Inject persistent disk failure and submit a write
	store.failAppend.Store(true)
	_, propErr := rs.Put("k1", "v1")
	if !errors.Is(propErr, ErrStorageFatal) {
		t.Fatalf("expected ErrStorageFatal from Put, got %v", propErr)
	}

	select {
	case fatalErr := <-fatalCh:
		if !errors.Is(fatalErr, ErrStorageFatal) {
			t.Fatalf("expected OnFatalError to wrap ErrStorageFatal, got %v", fatalErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("OnFatalError was not invoked after storage failure")
	}

	if !errors.Is(rs.FatalErr(), ErrStorageFatal) {
		t.Fatalf("expected FatalErr() to wrap ErrStorageFatal, got %v", rs.FatalErr())
	}
	if rs.HasValidLease() {
		t.Fatalf("expected leader lease to be revoked on fail-stop")
	}
	// Key k1 must NOT have been applied to the state machine
	if _, getErr := rs.Get("k1"); !errors.Is(getErr, state.ErrKeyNotFound) {
		t.Fatalf("unpersisted entry k1 should not have been applied; got err=%v", getErr)
	}
}
