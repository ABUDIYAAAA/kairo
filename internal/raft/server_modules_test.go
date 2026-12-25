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

// TestLeaderLease_StaleAckDoesNotExtendLease verifies B1:
// 1. A delayed MsgAppResp with an old SentAt produces an already-expired LeaseStartNano.
// 2. On a 5-node cluster, quorum LeaseStartNano requires 2 fresh voter peers (3/5 with self).
func TestLeaderLease_StaleAckDoesNotExtendLease(t *testing.T) {
	// 5-node cluster: voters = {1 (self), 2, 3, 4, 5}, majority = 3 (need 2 peer ACKs)
	r := NewRaft(Config{ID: 1, Peers: []int{2, 3, 4, 5}})
	_ = r.Step(Message{Type: MsgHup, From: 1})
	_ = r.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1, Reject: false})
	_ = r.Step(Message{Type: MsgVoteResp, From: 3, To: 1, Term: 1, Reject: false})
	if r.Role() != state.Leader {
		t.Fatalf("expected Leader, got %v", r.Role())
	}
	r.Advance()

	now := monoNow()
	staleTs := now - int64(400*time.Millisecond)
	freshTs1 := now - int64(10*time.Millisecond)
	freshTs2 := now - int64(5*time.Millisecond)

	// Commit current-term no-op entry (index 1) via peer 2 (stale) and peer 3 (stale)
	_ = r.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 1, Index: 1, SentAt: staleTs})
	_ = r.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: 1, Index: 1, SentAt: staleTs})
	rd := r.Ready()
	if rd.LeaseStartNano != staleTs {
		t.Fatalf("expected LeaseStartNano=%d (staleTs), got %d", staleTs, rd.LeaseStartNano)
	}
	if rd.LeaseStartNano+int64(defaultLeaseDuration) >= now {
		t.Fatalf("stale ACK must yield an already-expired lease deadline")
	}
	r.Advance()

	// Only 1 fresh peer (peer 2) ACKs; quorum-th timestamp must still be bounded by peer 3's staleTs
	_ = r.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 1, Index: 1, SentAt: freshTs1})
	rd = r.Ready()
	if rd.LeaseStartNano != staleTs {
		t.Fatalf("with only 1 fresh peer in 5-node cluster, expected LeaseStartNano=%d, got %d", staleTs, rd.LeaseStartNano)
	}
	r.Advance()

	// 2nd fresh peer (peer 4) ACKs; now quorum (self + peer 2 + peer 4) is confirmed at min(freshTs1, freshTs2) = freshTs1
	_ = r.Step(Message{Type: MsgAppResp, From: 4, To: 1, Term: 1, Index: 1, SentAt: freshTs2})
	rd = r.Ready()
	if rd.LeaseStartNano != freshTs1 {
		t.Fatalf("expected quorum LeaseStartNano=%d, got %d", freshTs1, rd.LeaseStartNano)
	}
	if rd.LeaseStartNano+int64(defaultLeaseDuration) <= now {
		t.Fatalf("fresh quorum ACKs should yield a valid lease deadline")
	}
	r.Advance()
}

// TestSnapshotCompaction_NoIndexSkewUnderConcurrentWrites verifies A1:
// Capturing snapshots concurrently with continuous mutations to the same key produces
// a snapshot whose LastIncludedIndex matches the exact KVStore Version/ModRevision,
// so restoring the snapshot + replaying remaining WAL entries yields identical state.
func TestSnapshotCompaction_NoIndexSkewUnderConcurrentWrites(t *testing.T) {
	store := storage.NewMemoryStorage()
	rs, err := NewRaftServer(ServerConfig{
		ID:                1,
		Addr:              "127.0.0.1:0",
		Peers:             map[int]string{},
		Storage:           store,
		SnapshotThreshold: 5,
	})
	if err != nil {
		t.Fatalf("NewRaftServer: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if rs.Role() == state.Leader {
			if _, err := rs.Put("counter", "0"); err == nil {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if rs.Role() != state.Leader {
		rs.Stop()
		t.Fatalf("single node failed to become leader")
	}

	// Hammer the same key while concurrently triggering manual snapshots alongside threshold compaction
	doneSnap := make(chan struct{})
	go func() {
		defer close(doneSnap)
		for i := 0; i < 15; i++ {
			_ = rs.Snapshot()
			time.Sleep(2 * time.Millisecond)
		}
	}()

	const totalWrites = 40
	for i := 1; i <= totalWrites; i++ {
		if _, err := rs.Put("counter", "v"); err != nil {
			t.Fatalf("Put #%d failed: %v", i, err)
		}
	}
	<-doneSnap

	liveItem, err := rs.Get("counter")
	if err != nil {
		rs.Stop()
		t.Fatalf("live Get failed: %v", err)
	}
	rs.Stop()

	// Reconstruct state machine from persisted snapshot + remaining uncompacted log entries
	snapMeta, snapData, err := store.GetSnapshot()
	if err != nil || snapMeta == nil {
		t.Fatalf("expected persisted snapshot, meta=%v err=%v", snapMeta, err)
	}

	rebuilt := state.NewKVStore()
	if err := rebuilt.Restore(snapData); err != nil {
		t.Fatalf("Restore snapshot failed: %v", err)
	}

	firstIdx := store.FirstIndex()
	lastIdx := store.LastIndex()
	if lastIdx >= firstIdx {
		entries, err := store.GetEntries(firstIdx, lastIdx+1)
		if err != nil {
			t.Fatalf("GetEntries(%d, %d): %v", firstIdx, lastIdx+1, err)
		}
		for _, e := range entries {
			if e.Type == storage.EntryNormal && len(e.Data) > 0 {
				if _, err := rebuilt.Apply(e.Data); err != nil {
					t.Fatalf("replay entry %d failed: %v", e.Index, err)
				}
			}
		}
	}

	rebuiltItem, err := rebuilt.Get("counter")
	if err != nil {
		t.Fatalf("rebuilt Get failed: %v", err)
	}
	if rebuiltItem != liveItem {
		t.Fatalf("snapshot-index skew detected: live=%+v rebuilt=%+v (snapIdx=%d lastIdx=%d)",
			liveItem, rebuiltItem, snapMeta.LastIncludedIndex, lastIdx)
	}
}

// TestClusterDirectory_ActivePeersHeaderNeverLeaksRaftPort verifies Finding 03:
// ActivePeersHeader and ClientPeers strictly expose advertised HTTP client addresses
// and never leak internal Raft RPC addresses (:8000).
func TestClusterDirectory_ActivePeersHeaderNeverLeaksRaftPort(t *testing.T) {
	store := storage.NewMemoryStorage()
	rs, err := NewRaftServer(ServerConfig{
		ID:          1,
		Addr:        "0.0.0.0:8000",
		ClientAddr:  "kairo-1:9000",
		Peers:       map[int]string{2: "kairo-2:8000", 3: "kairo-3:8000"},
		ClientPeers: map[int]string{2: "kairo-2:9000"}, // node 3 intentionally has no client addr
		Storage:     store,
	})
	if err != nil {
		t.Fatalf("NewRaftServer: %v", err)
	}
	defer rs.Stop()

	hdr := rs.ActivePeersHeader()
	if hdr == "" {
		t.Fatalf("expected non-empty ActivePeersHeader")
	}
	for _, forbidden := range []string{":8000", "0.0.0.0"} {
		if containsSubstr(hdr, forbidden) {
			t.Fatalf("ActivePeersHeader leaked internal Raft address %q: %s", forbidden, hdr)
		}
	}
	if !containsSubstr(hdr, "1=kairo-1:9000") || !containsSubstr(hdr, "2=kairo-2:9000") {
		t.Fatalf("expected advertised HTTP client addresses in ActivePeersHeader, got %q", hdr)
	}
	if containsSubstr(hdr, "3=") {
		t.Fatalf("peer without ClientAddr should be omitted from ActivePeersHeader, got %q", hdr)
	}
}

func containsSubstr(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexSubstr(s, sub) >= 0)
}

func indexSubstr(s, sub string) int {
	for i := 0; i <= len(s)-len(sub); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// TestForwardErrorCode_RoundTrip verifies Finding 04: wrapped domain sentinels
// survive ClientForwardReply.ErrorCode encoding without string matching.
func TestForwardErrorCode_RoundTrip(t *testing.T) {
	sentinels := []error{
		ErrNotLeader,
		state.ErrKeyNotFound,
		state.ErrVersionMismatch,
		state.ErrMemoryLimitExceeded,
		ErrPendingConfChange,
		ErrNoCurrentTermEntry,
		ErrInvalidNodeID,
		ErrNodeExists,
		ErrNodeNotFound,
		ErrLearnerNotCaughtUp,
	}

	for _, want := range sentinels {
		// Wrap sentinel to prove encoding uses errors.Is, not string equality
		code := encodeForwardError(errors.Join(errors.New("wrapped context"), want))
		if code == transport.FwdErrNone || code == transport.FwdErrUnknown {
			t.Fatalf("expected typed ForwardErrorCode for %v, got %d", want, code)
		}
		got := decodeForwardError(code, "ignored message")
		if !errors.Is(got, want) {
			t.Fatalf("expected decoded error %v to match %v", got, want)
		}
	}
}

// TestRaftFSM_ConflictBacktrackingDoesNotLivelock verifies that a leader can reconcile
// a follower holding longer, uncommitted conflicting entries from an older term without
// optimistic pipelining resetting nextIndex into an infinite reject loop.
func TestRaftFSM_ConflictBacktrackingDoesNotLivelock(t *testing.T) {
	// Shared prefix: index 1..2 in term 1
	shared := []storage.LogEntry{
		{Index: 1, Term: 1, Data: []byte("a")},
		{Index: 2, Term: 1, Data: []byte("b")},
	}
	// Leader (node 1) has term 2 entries at index 3..4
	leaderEntries := append(append([]storage.LogEntry(nil), shared...),
		storage.LogEntry{Index: 3, Term: 2, Data: []byte("new-1")},
		storage.LogEntry{Index: 4, Term: 2, Data: []byte("new-2")},
	)
	// Partitioned follower (node 2) has LONGER conflicting term 1 entries at index 3..7
	followerEntries := append(append([]storage.LogEntry(nil), shared...),
		storage.LogEntry{Index: 3, Term: 1, Data: []byte("stale-1")},
		storage.LogEntry{Index: 4, Term: 1, Data: []byte("stale-2")},
		storage.LogEntry{Index: 5, Term: 1, Data: []byte("stale-3")},
		storage.LogEntry{Index: 6, Term: 1, Data: []byte("stale-4")},
		storage.LogEntry{Index: 7, Term: 1, Data: []byte("stale-5")},
	)

	leader := NewRaft(Config{ID: 1, Peers: []int{2, 3}, CurrentTerm: 2, Entries: leaderEntries})
	follower := NewRaft(Config{ID: 2, Peers: []int{1, 3}, CurrentTerm: 1, Entries: followerEntries})

	// Force node 1 to Leader in term 2 (appends no-op at index 5)
	leader.becomeLeader()

	// Exchange messages between leader and follower; must converge within a few rounds
	converged := false
	for round := 0; round < 10; round++ {
		rdL := leader.Ready()
		msgsL := rdL.Messages
		leader.Advance()

		for _, m := range msgsL {
			if m.To == 2 {
				_ = follower.Step(m)
			}
		}

		rdF := follower.Ready()
		msgsF := rdF.Messages
		follower.Advance()

		for _, m := range msgsF {
			if m.To == 1 {
				_ = leader.Step(m)
			}
		}

		if leader.matchIndex[2] == leader.LastIndex() {
			converged = true
			break
		}
	}

	if !converged {
		t.Fatalf("leader/follower failed to reconcile conflicting log within 10 rounds (matchIndex=%d, nextIndex=%d, leaderLast=%d, followerLast=%d)",
			leader.matchIndex[2], leader.nextIndex[2], leader.LastIndex(), follower.LastIndex())
	}
}
