package storage

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFileStorageAppendAtomicOnIOFailure(t *testing.T) {
	dir := t.TempDir()
	fs, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatalf("OpenFileStorage failed: %v", err)
	}
	defer func() { _ = fs.Close() }()

	if err := fs.Append(LogEntry{Index: 1, Term: 1, Data: []byte("ok")}); err != nil {
		t.Fatalf("initial Append failed: %v", err)
	}

	// Induce an I/O write failure by closing the active WAL segment handle underneath FileStorage.
	fs.mu.Lock()
	_ = fs.activeSeg.file.Close()
	fs.mu.Unlock()

	err = fs.Append(
		LogEntry{Index: 2, Term: 1, Data: []byte("should-not-persist")},
		LogEntry{Index: 3, Term: 1, Data: []byte("should-not-persist-2")},
	)
	if err == nil {
		t.Fatal("expected Append to fail on closed WAL segment file, got nil")
	}

	if got := fs.LastIndex(); got != 1 {
		t.Fatalf("in-memory WAL corrupted after failed Append: LastIndex = %d, want 1", got)
	}
	lastIdx, lastTerm, err := fs.LastLog()
	if err != nil || lastIdx != 1 || lastTerm != 1 {
		t.Fatalf("unexpected LastLog after failed Append: (%d, %d, %v), want (1, 1, nil)", lastIdx, lastTerm, err)
	}
	entries, err := fs.GetEntries(1, 2)
	if err != nil || len(entries) != 1 || string(entries[0].Data) != "ok" {
		t.Fatalf("unexpected entries after failed Append: %v, err=%v", entries, err)
	}
}

func TestFileStorageSnapshotChecksumsAndLegacyRejection(t *testing.T) {
	dir := t.TempDir()
	fs, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatalf("OpenFileStorage failed: %v", err)
	}

	for i := uint64(1); i <= 5; i++ {
		if err := fs.Append(LogEntry{Index: i, Term: 1, Data: []byte("entry")}); err != nil {
			t.Fatalf("Append %d failed: %v", i, err)
		}
	}

	meta := SnapshotMeta{
		LastIncludedIndex: 5,
		LastIncludedTerm:  1,
		ConfState: ConfState{
			Voters:      []int{1, 2, 3},
			Peers:       map[int]string{1: "127.0.0.1:8001", 2: "127.0.0.1:8002"},
			ClientPeers: map[int]string{1: "127.0.0.1:9001", 2: "127.0.0.1:9002"},
		},
	}
	payload := []byte("snapshot-payload-v2")
	if err := fs.SaveSnapshot(meta, payload); err != nil {
		t.Fatalf("SaveSnapshot failed: %v", err)
	}

	// Valid round-trip check
	gotMeta, gotData, err := fs.GetSnapshot()
	if err != nil {
		t.Fatalf("GetSnapshot failed: %v", err)
	}
	if gotMeta == nil || gotMeta.LastIncludedIndex != 5 || string(gotData) != string(payload) {
		t.Fatalf("unexpected snapshot round-trip: meta=%+v data=%q", gotMeta, string(gotData))
	}
	if err := fs.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Corrupt 1 byte of snapshot.dat -> GetSnapshot must fail with checksum mismatch.
	dataPath := filepath.Join(dir, snapshotDataFileName)
	rawData, err := os.ReadFile(dataPath)
	if err != nil {
		t.Fatalf("ReadFile snapshot.dat failed: %v", err)
	}
	corruptData := append([]byte(nil), rawData...)
	corruptData[len(corruptData)-1] ^= 0xFF
	if err := os.WriteFile(dataPath, corruptData, 0644); err != nil {
		t.Fatalf("WriteFile corrupt snapshot.dat failed: %v", err)
	}

	fs2, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatalf("OpenFileStorage unexpectedly failed before GetSnapshot: %v", err)
	}
	if _, _, err := fs2.GetSnapshot(); err == nil {
		t.Fatal("expected GetSnapshot to fail on bit-flipped snapshot.dat, got nil")
	}
	_ = fs2.Close()

	// Restore valid snapshot.dat, then corrupt 1 byte of snapshot.meta -> OpenFileStorage must fail.
	if err := os.WriteFile(dataPath, rawData, 0644); err != nil {
		t.Fatalf("restore snapshot.dat failed: %v", err)
	}
	metaPath := filepath.Join(dir, snapshotMetaFileName)
	rawMeta, err := os.ReadFile(metaPath)
	if err != nil {
		t.Fatalf("ReadFile snapshot.meta failed: %v", err)
	}
	corruptMeta := append([]byte(nil), rawMeta...)
	corruptMeta[len(corruptMeta)-1] ^= 0xFF
	if err := os.WriteFile(metaPath, corruptMeta, 0644); err != nil {
		t.Fatalf("WriteFile corrupt snapshot.meta failed: %v", err)
	}
	if _, err := OpenFileStorage(dir); err == nil {
		t.Fatal("expected OpenFileStorage to fail on bit-flipped snapshot.meta, got nil")
	}

	// Legacy unchecksummed JSON snapshot.meta must be rejected cleanly on startup.
	if err := os.WriteFile(metaPath, []byte(`{"last_included_index":5,"last_included_term":1}`), 0644); err != nil {
		t.Fatalf("WriteFile legacy snapshot.meta failed: %v", err)
	}
	if _, err := OpenFileStorage(dir); err == nil {
		t.Fatal("expected OpenFileStorage to reject legacy unchecksummed snapshot.meta, got nil")
	}
}
