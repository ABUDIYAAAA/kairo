package storage

import (
	"fmt"
	"testing"
)

func TestFileStorageBoundedWALCacheAndPread(t *testing.T) {
	dir := t.TempDir()
	const cacheCap = 64
	const totalEntries = 2000

	// Use tiny 4 KB segments so entries span many rotated segments.
	fs, err := OpenFileStorageWithOptions(dir, 4096, cacheCap)
	if err != nil {
		t.Fatalf("OpenFileStorageWithOptions failed: %v", err)
	}

	for i := uint64(1); i <= totalEntries; i++ {
		payload := []byte(fmt.Sprintf("wal-payload-%06d", i))
		if err := fs.Append(LogEntry{Index: i, Term: 1 + (i / 500), Data: payload}); err != nil {
			t.Fatalf("Append %d failed: %v", i, err)
		}
	}

	if got := fs.CachedEntryCount(); got > cacheCap {
		t.Fatalf("WAL LRU cache exceeded cap: got %d, want <= %d", got, cacheCap)
	}

	// Read cold entries (evicted from cache, must pread from sealed WAL segments).
	for _, idx := range []uint64{1, 10, 250, 777, 1500, totalEntries} {
		e, err := fs.GetEntry(idx)
		if err != nil {
			t.Fatalf("GetEntry(%d) failed: %v", idx, err)
		}
		want := fmt.Sprintf("wal-payload-%06d", idx)
		if e.Index != idx || string(e.Data) != want {
			t.Fatalf("GetEntry(%d) mismatch: got (%d, %q), want (%d, %q)", idx, e.Index, string(e.Data), idx, want)
		}
	}

	// Range read spanning cold + hot entries across multiple segments.
	batch, err := fs.GetEntries(50, 300)
	if err != nil {
		t.Fatalf("GetEntries(50, 300) failed: %v", err)
	}
	if len(batch) != 250 {
		t.Fatalf("expected 250 entries, got %d", len(batch))
	}
	for i, e := range batch {
		idx := uint64(50 + i)
		want := fmt.Sprintf("wal-payload-%06d", idx)
		if e.Index != idx || string(e.Data) != want {
			t.Fatalf("batch[%d] mismatch: got (%d, %q), want (%d, %q)", i, e.Index, string(e.Data), idx, want)
		}
	}

	if got := fs.CachedEntryCount(); got > cacheCap {
		t.Fatalf("WAL LRU cache exceeded cap after reads: got %d, want <= %d", got, cacheCap)
	}

	if err := fs.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen from disk and verify bounded cache + cold pread after restart.
	fs2, err := OpenFileStorageWithOptions(dir, 4096, cacheCap)
	if err != nil {
		t.Fatalf("reopen OpenFileStorageWithOptions failed: %v", err)
	}
	defer func() { _ = fs2.Close() }()

	if fs2.LastIndex() != totalEntries {
		t.Fatalf("reopened LastIndex = %d, want %d", fs2.LastIndex(), totalEntries)
	}
	if got := fs2.CachedEntryCount(); got > cacheCap {
		t.Fatalf("reopened cache exceeded cap: got %d, want <= %d", got, cacheCap)
	}
	e1, err := fs2.GetEntry(1)
	if err != nil || string(e1.Data) != "wal-payload-000001" {
		t.Fatalf("reopened cold GetEntry(1) failed: (%+v, %v)", e1, err)
	}
}
