package state

import (
	"errors"
	"testing"
	"time"
)

func TestKVStoreLeasesTTLAndSnapshotRoundTrip(t *testing.T) {
	kv := NewKVStore()
	defer kv.Close()

	now := time.Now().UnixMilli()
	lease, err := kv.GrantLease(101, 5000, now+5000)
	if err != nil || lease.ID != 101 {
		t.Fatalf("GrantLease failed: (%+v, %v)", lease, err)
	}

	// Attach 3 keys to lease 101 and 1 standalone TTL key.
	for _, k := range []string{"lock/c", "lock/a", "lock/b"} {
		if _, err := kv.PutFull("", 0, k, "holder-1", nil, 0, 101); err != nil {
			t.Fatalf("PutFull with lease failed: %v", err)
		}
	}
	if _, err := kv.PutFull("", 0, "cache/ephemeral", "v", nil, now+1000, 0); err != nil {
		t.Fatalf("PutFull with TTL failed: %v", err)
	}

	// Unknown lease must return ErrLeaseNotFound
	if _, err := kv.PutFull("", 0, "bad", "v", nil, 0, 999); !errors.Is(err, ErrLeaseNotFound) {
		t.Fatalf("expected ErrLeaseNotFound for unknown lease, got %v", err)
	}

	// Snapshot + Restore must preserve both active leases and standalone TTLs.
	snapBytes, err := kv.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}
	kv2 := NewKVStore()
	defer kv2.Close()
	if err := kv2.Restore(snapBytes); err != nil {
		t.Fatalf("Restore failed: %v", err)
	}

	expKeys, expLeases := kv2.ExpiredKeysAndLeases(now + 2000)
	if len(expKeys) != 1 || expKeys[0] != "cache/ephemeral" || len(expLeases) != 0 {
		t.Fatalf("unexpected expiry at +2s: keys=%v leases=%v", expKeys, expLeases)
	}

	// KeepAlive extends lease 101 to +10s
	if _, err := kv2.KeepAliveLease(101, now+10000); err != nil {
		t.Fatalf("KeepAliveLease failed: %v", err)
	}
	_, expLeases = kv2.ExpiredKeysAndLeases(now + 6000)
	if len(expLeases) != 0 {
		t.Fatalf("lease 101 should not be expired after KeepAlive, got %v", expLeases)
	}

	// RevokeLease deterministically deletes all 3 attached keys and emits EventDelete.
	hub := kv2.WatcherHub()
	w, _, err := hub.Watch("lock/", true, 0)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}
	defer w.Close()

	deleted, err := kv2.RevokeLease(101)
	if err != nil || deleted != 3 {
		t.Fatalf("RevokeLease got (%d, %v), want (3, nil)", deleted, err)
	}
	hub.Flush()

	var deletedKeys []string
	for i := 0; i < 3; i++ {
		ev := <-w.Events
		if ev.Type != EventDelete {
			t.Fatalf("expected EventDelete, got %+v", ev)
		}
		deletedKeys = append(deletedKeys, ev.Key)
	}
	if deletedKeys[0] != "lock/a" || deletedKeys[1] != "lock/b" || deletedKeys[2] != "lock/c" {
		t.Fatalf("expected deterministic sorted lease revocation order, got %v", deletedKeys)
	}
}
