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
