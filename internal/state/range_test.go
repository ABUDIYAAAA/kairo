package state

import (
	"bytes"
	"fmt"
	"testing"
)

func TestKVStoreRangeSortedPaginationAndBounds(t *testing.T) {
	kv := NewKVStore()
	defer kv.Close()

	const total = 1000
	for i := total - 1; i >= 0; i-- {
		k := fmt.Sprintf("k/%04d", i)
		v := fmt.Sprintf("val-%04d", i)
		kv.Put(k, v)
	}
	// Add out-of-range keys on both sides.
	kv.Put("a/before", "x")
	kv.Put("z/after", "y")

	// 1. Half-open [k/0100, k/0250) paginated 37 keys at a time.
	var collected []string
	cursor := ""
	pages := 0
	for {
		res := kv.Range(RangeOptions{
			StartKey: "k/0100",
			EndKey:   "k/0250",
			Cursor:   cursor,
			Limit:    37,
		})
		pages++
		for i, entry := range res.Entries {
			if i > 0 && entry.Key <= res.Entries[i-1].Key {
				t.Fatalf("entries not strictly sorted: %q <= %q", entry.Key, res.Entries[i-1].Key)
			}
			expectedVal := fmt.Sprintf("val-%s", entry.Key[2:])
			if entry.Item.Value != expectedVal {
				t.Fatalf("unexpected value for %s: got %q want %q", entry.Key, entry.Item.Value, expectedVal)
			}
			collected = append(collected, entry.Key)
		}
		if !res.More {
			if res.NextCursor != "" {
				t.Fatalf("expected empty NextCursor when More=false, got %q", res.NextCursor)
			}
			break
		}
		if res.NextCursor == "" {
			t.Fatal("expected non-empty NextCursor when More=true")
		}
		cursor = res.NextCursor
	}
	if len(collected) != 150 {
		t.Fatalf("expected 150 keys in [k/0100, k/0250), got %d across %d pages", len(collected), pages)
	}
	for i := 0; i < 150; i++ {
		want := fmt.Sprintf("k/%04d", 100+i)
		if collected[i] != want {
			t.Fatalf("index %d: got %q want %q", i, collected[i], want)
		}
	}

	// 2. PrefixEnd("k/") covers all 1,000 k/* keys and excludes a/before and z/after.
	prefRes := kv.Range(RangeOptions{
		StartKey: "k/",
		EndKey:   PrefixEnd("k/"),
		KeysOnly: true,
	})
	if len(prefRes.Entries) != total || prefRes.More {
		t.Fatalf("expected %d keys with More=false, got %d (More=%v)", total, len(prefRes.Entries), prefRes.More)
	}
	for _, entry := range prefRes.Entries {
		if entry.Item.Value != "" {
			t.Fatalf("KeysOnly=true must omit values, got %q for %s", entry.Item.Value, entry.Key)
		}
	}

	// 3. Unbounded EndKey returns everything >= "k/0998" (k/0998, k/0999, z/after).
	tail := kv.Range(RangeOptions{StartKey: "k/0998"})
	wantTail := []string{"k/0998", "k/0999", "z/after"}
	if len(tail.Entries) != len(wantTail) {
		t.Fatalf("expected %v, got %d entries", wantTail, len(tail.Entries))
	}
	for i, w := range wantTail {
		if tail.Entries[i].Key != w {
			t.Fatalf("tail[%d]: got %q want %q", i, tail.Entries[i].Key, w)
		}
	}
}

func TestKVStoreBinaryValueSnapshotRoundTrip(t *testing.T) {
	kv := NewKVStore()
	defer kv.Close()

	raw := []byte{0x00, 0xFF, 0xFE, 0x80, 0x01, 0x00, 0x7F, 0xDE, 0xAD, 0xBE, 0xEF}
	kv.Put("bin/payload", string(raw))

	snap, err := kv.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	restored := NewKVStore()
	defer restored.Close()
	if err := restored.Restore(snap); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	got, err := restored.Get("bin/payload")
	if err != nil {
		t.Fatalf("expected bin/payload after Restore, got err=%v", err)
	}
	if !bytes.Equal([]byte(got.Value), raw) {
		t.Fatalf("binary value corrupted across snapshot: got %x want %x", []byte(got.Value), raw)
	}
}
