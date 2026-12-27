package wire

import (
	"bufio"
	"net"
	"sync"
	"testing"

	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/state"
)

type fakeKVBackend struct {
	mu   sync.Mutex
	data map[string]state.Item
}

func (f *fakeKVBackend) Leader() int { return 1 }
func (f *fakeKVBackend) Get(key string) (state.Item, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	item, ok := f.data[key]
	if !ok {
		return state.Item{}, state.ErrKeyNotFound
	}
	return item, nil
}
func (f *fakeKVBackend) TryFastLinearizableGet(key string) (state.Item, bool, error) {
	item, err := f.Get(key)
	return item, true, err
}
func (f *fakeKVBackend) ExecuteOrForwardLinearizableGet(key string) (state.Item, error) {
	return f.Get(key)
}
func (f *fakeKVBackend) ExecuteOrForwardPut(key, value string, _ *uint64) (state.Item, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	item := state.Item{Value: value, Version: 1, ModRevision: 1}
	f.data[key] = item
	return item, nil
}
func (f *fakeKVBackend) ExecuteOrForwardDelete(key string) (state.Item, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	item, ok := f.data[key]
	if !ok {
		return state.Item{}, state.ErrKeyNotFound
	}
	delete(f.data, key)
	return item, nil
}

// TestWireServer_NarrowKVBackendSeam verifies wire.Server operates end-to-end
// against a lightweight fake KVBackend without starting Raft or storage.
func TestWireServer_NarrowKVBackendSeam(t *testing.T) {
	backend := &fakeKVBackend{data: make(map[string]state.Item)}
	authMgr := auth.NewStaticManager("u", "p")

	srv, err := NewServer("127.0.0.1:0", backend, authMgr)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()

	bw := bufio.NewWriter(conn)
	br := bufio.NewReader(conn)

	if err := WriteHandshake(bw, "u", "p"); err != nil {
		t.Fatalf("WriteHandshake: %v", err)
	}
	_ = bw.Flush()

	st, lead, err := ReadHandshakeReply(br)
	if err != nil || st != StatusOK || lead != 1 {
		t.Fatalf("handshake failed: status=%d lead=%d err=%v", st, lead, err)
	}

	// PUT
	if err := WriteFrame(bw, 1, OpPut, EncodePutReq("hello", "world", nil)); err != nil {
		t.Fatalf("WriteFrame PUT: %v", err)
	}
	_ = bw.Flush()

	reqID, respSt, payload, err := ReadFrame(br)
	if err != nil || reqID != 1 || respSt != StatusOK {
		t.Fatalf("PUT reply failed: reqID=%d st=%d err=%v", reqID, respSt, err)
	}

	// GET
	if err := WriteFrame(bw, 2, OpGet, EncodeGetReq("hello", false)); err != nil {
		t.Fatalf("WriteFrame GET: %v", err)
	}
	_ = bw.Flush()

	reqID, respSt, payload, err = ReadFrame(br)
	if err != nil || reqID != 2 || respSt != StatusOK {
		t.Fatalf("GET reply failed: reqID=%d st=%d err=%v", reqID, respSt, err)
	}
	val, ver, _, err := DecodeItemResp(payload)
	if err != nil || val != "world" || ver != 1 {
		t.Fatalf("unexpected item: val=%q ver=%d err=%v", val, ver, err)
	}
}

type blockingLinearGetBackend struct {
	fakeKVBackend
	unblock chan struct{}
}

func (b *blockingLinearGetBackend) TryFastLinearizableGet(string) (state.Item, bool, error) {
	return state.Item{}, false, nil
}

func (b *blockingLinearGetBackend) ExecuteOrForwardLinearizableGet(key string) (state.Item, error) {
	<-b.unblock
	return b.Get(key)
}

// TestWireServer_SlowGetDoesNotBlockMultiplexedPing verifies Finding 05:
// When TryFastLinearizableGet returns false, linearizable GET runs off the TCP read loop
// so a pipelined OpPing on the same connection completes immediately without HOL blocking.
func TestWireServer_SlowGetDoesNotBlockMultiplexedPing(t *testing.T) {
	backend := &blockingLinearGetBackend{
		fakeKVBackend: fakeKVBackend{data: map[string]state.Item{"k": {Value: "v", Version: 1, ModRevision: 1}}},
		unblock:       make(chan struct{}),
	}
	authMgr := auth.NewStaticManager("u", "p")

	srv, err := NewServer("127.0.0.1:0", backend, authMgr)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()

	bw := bufio.NewWriter(conn)
	br := bufio.NewReader(conn)

	_ = WriteHandshake(bw, "u", "p")
	_ = bw.Flush()
	if st, _, err := ReadHandshakeReply(br); err != nil || st != StatusOK {
		t.Fatalf("handshake failed: st=%d err=%v", st, err)
	}

	// Send blocking linearizable GET (#10) followed immediately by Ping (#11) on the same socket
	_ = WriteFrame(bw, 10, OpGet, EncodeGetReq("k", false))
	_ = WriteFrame(bw, 11, OpPing, nil)
	_ = bw.Flush()

	// Ping (#11) must return BEFORE GET (#10) is unblocked!
	reqID, respSt, _, err := ReadFrame(br)
	if err != nil || reqID != 11 || respSt != StatusOK {
		t.Fatalf("expected Ping #11 to bypass blocked GET #10; got reqID=%d st=%d err=%v", reqID, respSt, err)
	}

	// Now unblock GET (#10) and verify it finishes cleanly
	close(backend.unblock)
	reqID, respSt, _, err = ReadFrame(br)
	if err != nil || reqID != 10 || respSt != StatusOK {
		t.Fatalf("expected GET #10 after unblock; got reqID=%d st=%d err=%v", reqID, respSt, err)
	}
}

func TestWireServer_BatchAndRedirect(t *testing.T) {
	backend := &fakeKVBackend{data: make(map[string]state.Item)}
	authMgr := auth.NewStaticManager("u", "p")

	srv, err := NewServer("127.0.0.1:0", backend, authMgr)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()

	bw := bufio.NewWriter(conn)
	br := bufio.NewReader(conn)

	_ = WriteHandshake(bw, "u", "p")
	_ = bw.Flush()
	if st, _, err := ReadHandshakeReply(br); err != nil || st != StatusOK {
		t.Fatalf("handshake failed: st=%d err=%v", st, err)
	}

	// OpBatch: 2 PUTs + 2 GETs in a single frame
	batchReq := EncodeBatchReq([]BatchSubReq{
		{OpCode: OpPut, Payload: EncodePutReq("b1", "v1", nil)},
		{OpCode: OpPut, Payload: EncodePutReq("b2", "v2", nil)},
		{OpCode: OpGet, Payload: EncodeGetReq("b1", false)},
		{OpCode: OpGet, Payload: EncodeGetReq("missing", false)},
	})
	if err := WriteFrame(bw, 42, OpBatch, batchReq); err != nil {
		t.Fatalf("WriteFrame BATCH: %v", err)
	}
	_ = bw.Flush()

	reqID, respSt, payload, err := ReadFrame(br)
	if err != nil || reqID != 42 || respSt != StatusOK {
		t.Fatalf("BATCH reply failed: reqID=%d st=%d err=%v", reqID, respSt, err)
	}
	subResps, err := DecodeBatchResp(payload)
	if err != nil || len(subResps) != 4 {
		t.Fatalf("DecodeBatchResp: len=%d err=%v", len(subResps), err)
	}
	if subResps[0].Status != StatusOK || subResps[1].Status != StatusOK || subResps[2].Status != StatusOK || subResps[3].Status != StatusNotFound {
		t.Fatalf("unexpected sub-statuses: %+v", subResps)
	}
	val, _, _, err := DecodeItemResp(subResps[2].Payload)
	if err != nil || val != "v1" {
		t.Fatalf("unexpected batch GET value: %q err=%v", val, err)
	}

	// Verify Redirect codec round-trip
	redir := EncodeRedirect(2, "127.0.0.1:9002")
	lid, laddr, ok := DecodeRedirect(redir)
	if !ok || lid != 2 || laddr != "127.0.0.1:9002" {
		t.Fatalf("DecodeRedirect mismatch: ok=%v id=%d addr=%q", ok, lid, laddr)
	}

	// Parallel OpBatch: homogeneous distinct-key PUTs execute concurrently and preserve order
	parReq := EncodeBatchReq([]BatchSubReq{
		{OpCode: OpPut, Payload: EncodePutReq("p1", "pv1", nil)},
		{OpCode: OpPut, Payload: EncodePutReq("p2", "pv2", nil)},
		{OpCode: OpPut, Payload: EncodePutReq("p3", "pv3", nil)},
	})
	if err := WriteFrame(bw, 43, OpBatch, parReq); err != nil {
		t.Fatalf("WriteFrame parallel BATCH: %v", err)
	}
	_ = bw.Flush()

	reqID, respSt, payload, err = ReadFrame(br)
	if err != nil || reqID != 43 || respSt != StatusOK {
		t.Fatalf("parallel BATCH reply failed: reqID=%d st=%d err=%v", reqID, respSt, err)
	}
	parResps, err := DecodeBatchResp(payload)
	if err != nil || len(parResps) != 3 {
		t.Fatalf("DecodeBatchResp parallel: len=%d err=%v", len(parResps), err)
	}
	for i, exp := range []string{"pv1", "pv2", "pv3"} {
		v, _, _, decErr := DecodeItemResp(parResps[i].Payload)
		if decErr != nil || parResps[i].Status != StatusOK || v != exp {
			t.Fatalf("parallel sub-resp %d mismatch: st=%d val=%q err=%v", i, parResps[i].Status, v, decErr)
		}
	}
}
