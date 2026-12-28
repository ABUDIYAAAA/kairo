package state

import (
	"errors"
	"fmt"
	"testing"
)

func TestKVStoreSnapshotRestoreDeterministicLRU(t *testing.T) {
	leader := NewKVStore()

	// Insert 20 keys in order k00..k19.
	for i := 0; i < 20; i++ {
		leader.Put(fmt.Sprintf("k%02d", i), "val0000000")
	}

	// Touch k00..k04 so they move to the MRU tail; k05..k19 are now the oldest (LRU head).
	for i := 0; i < 5; i++ {
		leader.Put(fmt.Sprintf("k%02d", i), "val1111111")
	}

	snapBytes, err := leader.Snapshot()
	if err != nil {
		t.Fatalf("leader.Snapshot failed: %v", err)
	}

	// Calculate a memory limit that forces eviction of exactly 5 keys when a new key is inserted.
	used, _, _ := leader.MemoryStats()
	itemFootprint := itemSize("k05", "val0000000")
	limit := used - 4*itemFootprint

	leader.SetMemoryLimit(limit, EvictionPolicyLRU)
	leader.Put("trigger", "val0000000")
	leaderKeys := leader.ScanPrefix("")

	// Restore into 50 independent replicas to defeat Go's randomized map iteration.
	for r := 0; r < 50; r++ {
		replica := NewKVStore()
		if err := replica.Restore(snapBytes); err != nil {
			t.Fatalf("replica %d Restore failed: %v", r, err)
		}
		replica.SetMemoryLimit(limit, EvictionPolicyLRU)
		replica.Put("trigger", "val0000000")
		replicaKeys := replica.ScanPrefix("")
		if len(replicaKeys) != len(leaderKeys) {
			t.Fatalf("replica %d key count mismatch: got %d, want %d", r, len(replicaKeys), len(leaderKeys))
		}
		for k, want := range leaderKeys {
			got, ok := replicaKeys[k]
			if !ok || got != want {
				t.Fatalf("replica %d diverged on key %q: got (%v, %v), want %v", r, k, got, ok, want)
			}
		}
	}
}

func TestKVStoreRestoreRejectsLegacySnapshots(t *testing.T) {
	store := NewKVStore()

	cases := []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"legacy_v1_magic", []byte{0xCB, 0, 0, 0, 0, 0, 0, 0, 0}},
		{"legacy_json", []byte(`{"data":{"k":{"value":"v","version":1,"mod_revision":1}},"revision":1}`)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := store.Restore(tc.data)
			if err == nil {
				t.Fatalf("expected error for %s snapshot, got nil", tc.name)
			}
			if !errors.Is(err, ErrUnsupportedSnapshotFormat) {
				t.Fatalf("expected ErrUnsupportedSnapshotFormat, got %v", err)
			}
		})
	}
}
