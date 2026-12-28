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


func TestKVStoreMonotonicLeaseIDAcrossSnapshotAndRevoke(t *testing.T) {
	kv := NewKVStore()
	defer kv.Close()

	now := time.Now().UnixMilli()

	// 1. Auto-allocated lease IDs are strictly monotonic starting from 1.
	l1, err := kv.GrantLease(0, 5000, now+5000)
	if err != nil || l1.ID != 1 {
		t.Fatalf("expected lease ID 1, got (%+v, %v)", l1, err)
	}
	l2, err := kv.GrantLease(0, 5000, now+5000)
	if err != nil || l2.ID != 2 {
		t.Fatalf("expected lease ID 2, got (%+v, %v)", l2, err)
	}
	l3, err := kv.GrantLease(0, 5000, now+5000)
	if err != nil || l3.ID != 3 {
		t.Fatalf("expected lease ID 3, got (%+v, %v)", l3, err)
	}

	// 2. Revoke the highest lease (3), then snapshot and restore: nextLeaseID must NOT regress.
	if _, err := kv.RevokeLease(3); err != nil {
		t.Fatalf("RevokeLease(3) failed: %v", err)
	}
	snap, err := kv.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}

	kv2 := NewKVStore()
	defer kv2.Close()
	if err := kv2.Restore(snap); err != nil {
		t.Fatalf("Restore failed: %v", err)
	}
	l4, err := kv2.GrantLease(0, 5000, now+5000)
	if err != nil || l4.ID != 4 {
		t.Fatalf("expected monotonic lease ID 4 after revoke+restore, got (%+v, %v)", l4, err)
	}

	// 3. Restoring a snapshot with NextLeaseID=0 derives max(existingLeaseID) so IDs never collide.
	legacySnap := EncodeSnapshot(&SnapshotState{
		Revision: 10,
		Leases:   []LeaseInfo{{ID: 42, TTLMs: 5000, ExpiresAt: now + 5000}},
	})
	kv3 := NewKVStore()
	defer kv3.Close()
	if err := kv3.Restore(legacySnap); err != nil {
		t.Fatalf("Restore legacy snapshot failed: %v", err)
	}
	l43, err := kv3.GrantLease(0, 5000, now+5000)
	if err != nil || l43.ID != 43 {
		t.Fatalf("expected derived lease ID 43 after restoring max(existingLeaseID)=42, got (%+v, %v)", l43, err)
	}
}


func TestOpExpireKeysAtomicAndReadFiltering(t *testing.T) {
	kv := NewKVStore()
	defer kv.Close()

	now := time.Now().UnixMilli()

	// Seed 3 keys: k1 expired in the past, k2 refreshed into the future, k3 never expires.
	if _, err := kv.PutFull("", 0, "ttl/expired", "old", nil, now-100, 0); err != nil {
		t.Fatalf("PutFull expired: %v", err)
	}
	if _, err := kv.PutFull("", 0, "ttl/refreshed", "fresh", nil, now+60_000, 0); err != nil {
		t.Fatalf("PutFull refreshed: %v", err)
	}
	kv.Put("ttl/permanent", "perm")

	// 1. Read-time filtering hides ttl/expired immediately across Get, Range, and ScanPrefix.
	if _, err := kv.Get("ttl/expired"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound for expired key on Get, got %v", err)
	}
	rng := kv.Range(RangeOptions{StartKey: "ttl/", EndKey: PrefixEnd("ttl/"), Limit: 10})
	if len(rng.Entries) != 2 || rng.Entries[0].Key != "ttl/permanent" || rng.Entries[1].Key != "ttl/refreshed" {
		t.Fatalf("expected Range to filter expired key, got %+v", rng.Entries)
	}
	scanned := kv.ScanPrefix("ttl/")
	if len(scanned) != 2 || scanned["ttl/expired"].Value != "" {
		t.Fatalf("expected ScanPrefix to filter expired key, got %+v", scanned)
	}

	// 2. OpExpireKeys via binary Raft command codec deletes ONLY ttl/expired,
	// safely ignoring already-deleted ("ttl/missing"), refreshed ("ttl/refreshed"), and non-TTL ("ttl/permanent").
	cmdBytes := EncodeCommand(&Command{
		Op:         OpExpireKeys,
		ExpiresAt:  now,
		ExpireKeys: []string{"ttl/missing", "ttl/expired", "ttl/refreshed", "ttl/permanent"},
	})
	if _, err := kv.Apply(cmdBytes); err != nil {
		t.Fatalf("Apply(OpExpireKeys) failed: %v", err)
	}

	// ttl/refreshed and ttl/permanent must remain intact.
	if got, err := kv.Get("ttl/refreshed"); err != nil || got.Value != "fresh" {
		t.Fatalf("OpExpireKeys erroneously deleted refreshed key: (%+v, %v)", got, err)
	}
	if got, err := kv.Get("ttl/permanent"); err != nil || got.Value != "perm" {
		t.Fatalf("OpExpireKeys erroneously deleted permanent key: (%+v, %v)", got, err)
	}
	// ttl/expired must be gone from ttlKeys tracking as well.
	expKeys, _ := kv.ExpiredKeysAndLeases(now + 1000)
	if len(expKeys) != 0 {
		t.Fatalf("expected 0 remaining expired keys after OpExpireKeys, got %v", expKeys)
	}
}
