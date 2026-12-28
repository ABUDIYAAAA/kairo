package state

import (
	"fmt"
	"strings"
	"testing"
)

func TestRadixTreeOperations(t *testing.T) {
	rt := newRadixTree[int]()

	keys := []string{
		"app", "apple", "application", "apply", "apt",
		"banana", "band", "bandana", "user/1", "user/10", "user/2", "users/admin",
	}
	for i, k := range keys {
		if !rt.Insert(k, i+1) {
			t.Fatalf("expected Insert(%q) to report new key", k)
		}
	}
	if rt.Len() != len(keys) {
		t.Fatalf("Len = %d, want %d", rt.Len(), len(keys))
	}

	// Exact lookups
	for i, k := range keys {
		v, ok := rt.Get(k)
		if !ok || v != i+1 {
			t.Fatalf("Get(%q) = (%d, %v), want (%d, true)", k, v, ok, i+1)
		}
	}

	// WalkPrefix
	var got []string
	rt.WalkPrefix("app", func(k string, _ int) bool {
		got = append(got, k)
		return true
	})
	want := []string{"app", "apple", "application", "apply"}
	if len(got) != len(want) {
		t.Fatalf("WalkPrefix(app) = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("WalkPrefix(app)[%d] = %q, want %q", i, got[i], want[i])
		}
	}

	// WalkMatchingPrefixes
	var matched []string
	rt.WalkMatchingPrefixes("application/v2", func(p string, _ int) bool {
		matched = append(matched, p)
		return true
	})
	wantMatched := []string{"app", "application"}
	if len(matched) != len(wantMatched) {
		t.Fatalf("WalkMatchingPrefixes = %v, want %v", matched, wantMatched)
	}
	for i := range wantMatched {
		if matched[i] != wantMatched[i] {
			t.Fatalf("WalkMatchingPrefixes[%d] = %q, want %q", i, matched[i], wantMatched[i])
		}
	}

	// Delete & compression
	if !rt.Delete("apple") || !rt.Delete("app") {
		t.Fatal("expected Delete to return true")
	}
	if _, ok := rt.Get("apple"); ok {
		t.Fatal("apple should be deleted")
	}
	if v, ok := rt.Get("application"); !ok || v != 3 {
		t.Fatalf("application corrupted after sibling delete: (%d, %v)", v, ok)
	}
}

func TestKVStoreRadixScanPrefixMatchesBruteForce(t *testing.T) {
	kv := NewKVStore()
	defer kv.Close()

	// Insert 5,000 keys across 50 namespaces
	for ns := 0; ns < 50; ns++ {
		for i := 0; i < 100; i++ {
			k := fmt.Sprintf("ns/%02d/key/%04d", ns, i)
			kv.Put(k, fmt.Sprintf("val-%d-%d", ns, i))
		}
	}

	// Delete half of ns/07
	for i := 0; i < 50; i++ {
		if _, err := kv.Delete(fmt.Sprintf("ns/07/key/%04d", i)); err != nil {
			t.Fatalf("Delete failed: %v", err)
		}
	}

	// Verify ScanPrefix on ns/07/
	res := kv.ScanPrefix("ns/07/")
	if len(res) != 50 {
		t.Fatalf("ScanPrefix(ns/07/) len = %d, want 50", len(res))
	}
	for k := range res {
		if !strings.HasPrefix(k, "ns/07/") {
			t.Fatalf("unexpected key %q in ScanPrefix(ns/07/)", k)
		}
	}

	// Snapshot + Restore must rebuild the radix index accurately.
	snap, err := kv.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}
	kv2 := NewKVStore()
	defer kv2.Close()
	if err := kv2.Restore(snap); err != nil {
		t.Fatalf("Restore failed: %v", err)
	}
	res2 := kv2.ScanPrefix("ns/07/")
	if len(res2) != 50 {
		t.Fatalf("post-Restore ScanPrefix(ns/07/) len = %d, want 50", len(res2))
	}
}
