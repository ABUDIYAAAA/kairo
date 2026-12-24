package wire

import (
	"bufio"
	"net"
	"testing"

	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/state"
)

type fakeKVBackend struct {
	data map[string]state.Item
}

func (f *fakeKVBackend) Leader() int         { return 1 }
func (f *fakeKVBackend) HasValidLease() bool { return true }
func (f *fakeKVBackend) Get(key string) (state.Item, error) {
	item, ok := f.data[key]
	if !ok {
		return state.Item{}, state.ErrKeyNotFound
	}
	return item, nil
}
func (f *fakeKVBackend) LinearizableGet(key string) (state.Item, error) { return f.Get(key) }
func (f *fakeKVBackend) ExecuteOrForwardLinearizableGet(key string) (state.Item, error) {
	return f.Get(key)
}
func (f *fakeKVBackend) ExecuteOrForwardPut(key, value string, _ *uint64) (state.Item, error) {
	item := state.Item{Value: value, Version: 1, ModRevision: 1}
	f.data[key] = item
	return item, nil
}
func (f *fakeKVBackend) ExecuteOrForwardDelete(key string) (state.Item, error) {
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
