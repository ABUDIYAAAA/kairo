package lsm

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestLSMMVCCPersistenceCompactionAndConsistentRange(t *testing.T) {
	dir := t.TempDir()
	// Small memtable limit (4 KB) forces multiple SSTable flushes to disk.
	db, err := Open(dir, 4096)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	// Write 3 revisions of 50 keys across multiple SSTables.
	var rev uint64
	var revAfterV1 uint64
	for ver := 1; ver <= 3; ver++ {
		for i := 0; i < 50; i++ {
			rev++
			k := fmt.Sprintf("k/%03d", i)
			v := fmt.Sprintf("v%d-%03d", ver, i)
			if err := db.Put(Record{Key: k, Value: v, Version: uint64(ver), ModRevision: rev}); err != nil {
				t.Fatalf("Put(%s, v%d): %v", k, ver, err)
			}
		}
		if ver == 1 {
			revAfterV1 = rev
		}
	}
	// Delete k/010 at latest revision.
	rev++
	if err := db.Put(Record{Key: "k/010", Version: 4, ModRevision: rev, Tombstone: true}); err != nil {
		t.Fatalf("Put tombstone: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Re-open from disk and verify SSTables survive restart with Bloom filters & CRCs intact.
	db2, err := Open(dir, 4096)
	if err != nil {
		t.Fatalf("Re-open failed: %v", err)
	}
	defer func() { _ = db2.Close() }()

	// 1. Historical GetAt(revAfterV1) sees v1 even for deleted k/010!
	rOld, ok, err := db2.GetAt("k/010", revAfterV1)
	if err != nil || !ok || rOld.Value != "v1-010" {
		t.Fatalf("expected v1-010 at rev %d, got (%+v, %v, %v)", revAfterV1, rOld, ok, err)
	}
	// Latest GetAt(0) sees k/010 as deleted.
	if _, ok, err := db2.GetAt("k/010", 0); err != nil || ok {
		t.Fatalf("expected k/010 deleted at latest rev, got ok=%v err=%v", ok, err)
	}

	// 2. Consistent multi-page RangeAt pinned at revAfterV1 returns all 50 v1 values.
	var collected []Record
	cursor := ""
	for {
		page, more, nextCur, err := db2.RangeAt("k/", "l/", cursor, revAfterV1, 13, nil, 0)
		if err != nil {
			t.Fatalf("RangeAt failed: %v", err)
		}
		collected = append(collected, page...)
		if !more {
			break
		}
		cursor = nextCur
	}
	if len(collected) != 50 {
		t.Fatalf("expected 50 v1 keys at pinned rev %d, got %d", revAfterV1, len(collected))
	}
	for i, r := range collected {
		want := fmt.Sprintf("v1-%03d", i)
		if r.Value != want {
			t.Fatalf("pinned RangeAt[%d]: got %q want %q", i, r.Value, want)
		}
	}

	// 3. Compact before latest rev drops superseded v1/v2 versions while retaining all 49 live v3 keys.
	dropped, err := db2.Compact(rev)
	if err != nil {
		t.Fatalf("Compact failed: %v", err)
	}
	if dropped < 100 {
		t.Fatalf("expected >= 100 superseded versions dropped by Compact, got %d", dropped)
	}
	live, _, _, err := db2.RangeAt("k/", "l/", "", 0, 0, nil, 0)
	if err != nil || len(live) != 49 {
		t.Fatalf("expected 49 live keys after Compact, got %d (err=%v)", len(live), err)
	}
}


func TestLSMManifestPreventsResurrectionAndPersistsCompactedRev(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, 1024)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := db.Put(Record{Key: "ghost", Value: "alive", Version: 1, ModRevision: 1}); err != nil {
		t.Fatalf("Put ghost: %v", err)
	}
	if err := db.Flush(); err != nil {
		t.Fatalf("Flush 1: %v", err)
	}
	// Copy table 1 as an orphan to simulate a crash mid-unlink after compaction.
	oldSSTPath := filepath.Join(dir, sstFileName(1))
	oldSSTBytes, err := os.ReadFile(oldSSTPath)
	if err != nil {
		t.Fatalf("ReadFile old SST: %v", err)
	}

	if err := db.Put(Record{Key: "ghost", Version: 2, ModRevision: 2, Tombstone: true}); err != nil {
		t.Fatalf("Delete ghost: %v", err)
	}
	if err := db.Put(Record{Key: "keeper", Value: "ok", Version: 1, ModRevision: 3}); err != nil {
		t.Fatalf("Put keeper: %v", err)
	}
	if _, err := db.Compact(5); err != nil {
		t.Fatalf("Compact(5): %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate crash before oldSSTPath was unlinked by putting table 1 back on disk!
	if err := os.WriteFile(oldSSTPath, oldSSTBytes, 0o600); err != nil {
		t.Fatalf("restore orphan SST: %v", err)
	}

	// Reopen: MANIFEST must ignore orphan table 1, prevent "ghost" resurrection,
	// delete the orphan file, and preserve CompactedRevision() == 5.
	db2, err := Open(dir, 1024)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()

	if db2.CompactedRevision() != 5 {
		t.Fatalf("expected persisted CompactedRevision=5, got %d", db2.CompactedRevision())
	}
	if _, ok, err := db2.GetAt("ghost", 0); err != nil || ok {
		t.Fatalf("MANIFEST failed to prevent resurrection of deleted key 'ghost': ok=%v err=%v", ok, err)
	}
	if got, ok, err := db2.GetAt("keeper", 0); err != nil || !ok || got.Value != "ok" {
		t.Fatalf("expected keeper=ok, got (%+v, %v, %v)", got, ok, err)
	}
	if _, err := os.Stat(oldSSTPath); !os.IsNotExist(err) {
		t.Fatalf("expected orphaned SSTable %s to be cleaned up on Open", oldSSTPath)
	}
}

func TestLSMDataCRCDetectsBitRotAndWALRecoversUnflushedMemTable(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, 1<<20) // large memtable so Put stays unflushed in WAL+MemTable
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := db.Put(Record{Key: "wal/k1", Value: "durable", Version: 1, ModRevision: 1}); err != nil {
		t.Fatalf("Put wal/k1: %v", err)
	}
	// Simulate abrupt crash without Flush: close only the underlying WAL FD without calling db.Close().
	_ = db.wal.file.Sync()
	_ = db.wal.file.Close()

	// Reopen on same dir: lsm.wal must replay wal/k1!
	db2, err := Open(dir, 1<<20)
	if err != nil {
		t.Fatalf("Reopen after WAL crash: %v", err)
	}
	got, ok, err := db2.GetAt("wal/k1", 0)
	if err != nil || !ok || got.Value != "durable" {
		t.Fatalf("lsm.wal failed to recover unflushed record: (%+v, %v, %v)", got, ok, err)
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("Close db2: %v", err)
	}

	// Corrupt 1 byte in the data block of the flushed SSTable and verify OpenSSTable rejects it via dataCRC.
	sstPath := filepath.Join(dir, sstFileName(1))
	raw, err := os.ReadFile(sstPath)
	if err != nil {
		t.Fatalf("ReadFile SST: %v", err)
	}
	raw[2] ^= 0xFF
	if err := os.WriteFile(sstPath, raw, 0o600); err != nil {
		t.Fatalf("WriteFile corrupt SST: %v", err)
	}
	if _, err := OpenSSTable(sstPath, 1); err == nil {
		t.Fatal("expected OpenSSTable to reject bit-rotted SSTable via dataCRC, but it succeeded")
	}
}
