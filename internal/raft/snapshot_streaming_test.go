package raft_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
	"github.com/ABUDIYAAAA/kairo/internal/transport"
)

func TestChunkedInstallSnapshotStreaming(t *testing.T) {
	// Build a ~2.5 MB valid v2 snapshot (will span 3 x 1 MB chunks).
	srcKV := state.NewKVStore()
	defer srcKV.Close()

	bigVal := strings.Repeat("x", 10*1024) // 10 KB per value
	for i := 0; i < 260; i++ {
		srcKV.Put(fmt.Sprintf("chunk-key-%04d", i), bigVal)
	}
	snapData, err := srcKV.Snapshot()
	if err != nil {
		t.Fatalf("srcKV.Snapshot failed: %v", err)
	}
	if len(snapData) < 2*1024*1024 {
		t.Fatalf("expected snapshot > 2 MB, got %d bytes", len(snapData))
	}

	srv, err := raft.NewRaftServer(raft.ServerConfig{
		ID:         2,
		Addr:       "127.0.0.1:18052",
		ClientAddr: "127.0.0.1:19052",
		Storage:    storage.NewMemoryStorage(),
	})
	if err != nil {
		t.Fatalf("NewRaftServer failed: %v", err)
	}
	defer srv.Stop()

	trAddr := freeTCPAddr(t)
	trSrv, err := transport.NewServer(trAddr, srv)
	if err != nil {
		t.Fatalf("transport.NewServer failed: %v", err)
	}
	defer func() { _ = trSrv.Close() }()

	// Use a short 150ms normal timeout to prove InstallSnapshot uses its dedicated 30s snapshot timeout.
	trCli := transport.NewClient(150 * time.Millisecond)
	defer func() { _ = trCli.Close() }()

	wantConf := storage.ConfState{
		Voters: []int{1, 2, 3},
		Peers: map[int]string{
			1: "127.0.0.1:18051",
			2: "127.0.0.1:18052",
			3: "127.0.0.1:18053",
		},
	}

	// Verify out-of-order chunk (Offset > 0 without Offset == 0 first) is rejected cleanly.
	var badReply transport.InstallSnapshotReply
	if err := trCli.InstallSnapshot(trAddr, &transport.InstallSnapshotArgs{
		Term:              3,
		LeaderId:          1,
		LastIncludedIndex: 100,
		LastIncludedTerm:  3,
		Data:              []byte("bad"),
		Offset:            1024,
		Done:              false,
		Chunked:           true,
	}, &badReply); err == nil {
		t.Fatal("expected out-of-order chunk to be rejected, got nil error")
	}

	// Stream the 2.5+ MB snapshot in 1 MB chunks.
	const chunkSize = 1 << 20
	chunksSent := 0
	for off := 0; off < len(snapData); off += chunkSize {
		end := off + chunkSize
		if end > len(snapData) {
			end = len(snapData)
		}
		done := end >= len(snapData)
		args := &transport.InstallSnapshotArgs{
			Term:              3,
			LeaderId:          1,
			LastIncludedIndex: 100,
			LastIncludedTerm:  3,
			Data:              snapData[off:end],
			Offset:            uint64(off),
			Done:              done,
			Chunked:           true,
		}
		if off == 0 || done {
			args.ConfState = wantConf
		}
		var reply transport.InstallSnapshotReply
		if err := trCli.InstallSnapshot(trAddr, args, &reply); err != nil {
			t.Fatalf("InstallSnapshot chunk offset=%d failed: %v", off, err)
		}
		chunksSent++
	}
	if chunksSent < 3 {
		t.Fatalf("expected >= 3 chunks sent, got %d", chunksSent)
	}

	// Wait for applyWorker to restore the streamed snapshot.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if srv.LastApplied() == 100 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if srv.LastApplied() != 100 {
		t.Fatalf("expected LastApplied == 100 after chunked snapshot, got %d", srv.LastApplied())
	}

	// Spot-check restored keys + ConfState.
	for _, k := range []string{"chunk-key-0000", "chunk-key-0128", "chunk-key-0259"} {
		it, err := srv.Get(k)
		if err != nil || it.Value != bigVal {
			t.Fatalf("restored key %q mismatch: err=%v len=%d", k, err, len(it.Value))
		}
	}
	_, _, cs, peers := srv.Members()
	if len(cs.Voters) != 3 || peers[1] != "127.0.0.1:18051" || peers[3] != "127.0.0.1:18053" {
		t.Fatalf("ConfState/peers not restored from chunked snapshot: cs=%+v peers=%+v", cs, peers)
	}
}
