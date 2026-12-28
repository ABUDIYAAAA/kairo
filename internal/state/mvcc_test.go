package state

import (
	"errors"
	"testing"

	"github.com/ABUDIYAAAA/kairo/internal/lsm"
)

func TestKVStoreMVCCHistoricalReadsAndConsistentMultiPageRange(t *testing.T) {
	for _, useLSM := range []bool{false, true} {
		name := "memory"
		if useLSM {
			name = "lsm"
		}
		t.Run(name, func(t *testing.T) {
			kv := NewKVStore()
			defer kv.Close()

			if useLSM {
				db, err := lsm.Open(t.TempDir(), 4096)
				if err != nil {
					t.Fatalf("lsm.Open: %v", err)
				}
				kv.AttachLSM(db)
			}

			kv.Put("a", "a1")
			kv.Put("b", "b1")
			kv.Put("c", "c1")
			snapRev := kv.Revision()

			// Mutate keys AFTER snapRev (while a multi-page Range is in progress!).
			kv.Put("a", "a2")
			kv.Put("c", "c2")
			if _, err := kv.Delete("b"); err != nil {
				t.Fatalf("Delete b: %v", err)
			}
			kv.Put("d", "d2")

			// Historical GetAtRevision(snapRev) still returns b1.
			gotB, err := kv.GetAtRevision("b", snapRev)
			if err != nil || gotB.Value != "b1" {
				t.Fatalf("expected b1 at rev %d, got (%+v, %v)", snapRev, gotB, err)
			}

			// Consistent 2-page RangeAtRevision(snapRev) sees exact snapshot {a:a1, b:b1, c:c1} and NO d!
			p1, err := kv.RangeAtRevision(RangeOptions{StartKey: "a", EndKey: "z", Limit: 2, Rev: snapRev})
			if err != nil || !p1.More || len(p1.Entries) != 2 {
				t.Fatalf("page1 failed: (%+v, %v)", p1, err)
			}
			p2, err := kv.RangeAtRevision(RangeOptions{StartKey: "a", EndKey: "z", Cursor: p1.NextCursor, Limit: 2, Rev: snapRev})
			if err != nil || p2.More || len(p2.Entries) != 1 {
				t.Fatalf("page2 failed: (%+v, %v)", p2, err)
			}
			if p1.Entries[0].Item.Value != "a1" || p1.Entries[1].Item.Value != "b1" || p2.Entries[0].Item.Value != "c1" {
				t.Fatalf("inconsistent pinned range: p1=%+v p2=%+v", p1.Entries, p2.Entries)
			}

			// CompactMVCC up to current rev -> reading snapRev must return ErrCompacted.
			curRev := kv.Revision()
			if _, err := kv.CompactMVCC(curRev); err != nil {
				t.Fatalf("CompactMVCC failed: %v", err)
			}
			if _, err := kv.GetAtRevision("b", snapRev); !errors.Is(err, ErrCompacted) {
				t.Fatalf("expected ErrCompacted after CompactMVCC, got %v", err)
			}
		})
	}
}


func TestKVStoreMVCCBoundedMemoryRestoreSyncLRUEvictionAndHistoricalTTL(t *testing.T) {
	// 1. Default memory mode bounds per-key MVCC history (prevents hot-key OOM leak).
	kvMem := NewKVStore()
	defer kvMem.Close()
	for i := 0; i < 100; i++ {
		kvMem.Put("hot", "val")
	}
	if len(kvMem.mvccMem["hot"]) > maxMVCCVersionsPerKey {
		t.Fatalf("mvccMem leaked unbounded history: got %d > %d", len(kvMem.mvccMem["hot"]), maxMVCCVersionsPerKey)
	}

	// 2. LRU eviction writes an MVCC tombstone so evicted keys never reappear in GetAtRevision.
	kvLRU := NewKVStore()
	defer kvLRU.Close()
	lsmLRU, err := lsm.Open(t.TempDir(), 4096)
	if err != nil {
		t.Fatalf("lsm.Open: %v", err)
	}
	kvLRU.AttachLSM(lsmLRU)
	kvLRU.SetMemoryLimit(200, EvictionPolicyLRU)
	kvLRU.Put("k1", "11111111111111111111") // evicted when k2/k3 arrive
	kvLRU.Put("k2", "22222222222222222222")
	kvLRU.Put("k3", "33333333333333333333")
	if _, err := kvLRU.GetAtRevision("k1", kvLRU.Revision()); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("evicted key k1 reappeared in GetAtRevision: err=%v", err)
	}

	// 3. Restore() resets lsmDB and repopulates from snapshot (zero split-brain with stale pre-snapshot history).
	kvSrc := NewKVStore()
	defer kvSrc.Close()
	kvSrc.Put("fresh", "v1")
	snap, err := kvSrc.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	kvDst := NewKVStore()
	defer kvDst.Close()
	lsmDst, err := lsm.Open(t.TempDir(), 4096)
	if err != nil {
		t.Fatalf("lsm.Open dst: %v", err)
	}
	kvDst.AttachLSM(lsmDst)
	kvDst.Put("stale-pre-snap", "old")
	if err := kvDst.Restore(snap); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if _, err := kvDst.GetAtRevision("stale-pre-snap", kvDst.Revision()); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("stale pre-snapshot key leaked in lsmDB after Restore: err=%v", err)
	}
	if got, err := kvDst.GetAtRevision("fresh", kvDst.Revision()); err != nil || got.Value != "v1" {
		t.Fatalf("restored key missing from lsmDB after Restore: (%+v, %v)", got, err)
	}

	// 4. Historical GetAtRevision(rev > 0) does NOT filter by current time (returns key alive at rev).
	kvTTL := NewKVStore()
	defer kvTTL.Close()
	now := MonotonicNowMs()
	item, err := kvTTL.PutFull("", 0, "exp/hist", "alive-then", nil, now-100, 0)
	if err != nil {
		t.Fatalf("PutFull: %v", err)
	}
	if _, err := kvTTL.Get("exp/hist"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("expected live Get to filter expired key, got %v", err)
	}
	if got, err := kvTTL.GetAtRevision("exp/hist", item.ModRevision); err != nil || got.Value != "alive-then" {
		t.Fatalf("expected historical GetAtRevision to see key alive at rev %d, got (%+v, %v)", item.ModRevision, got, err)
	}
}
