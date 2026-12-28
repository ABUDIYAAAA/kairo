package lsm

import (
	"fmt"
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
