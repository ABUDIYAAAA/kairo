package multiraft

import (
	"fmt"
	"testing"

	"github.com/ABUDIYAAAA/kairo/internal/state"
)

func TestMultiRaftShardingLiveSplitAndCrossRangeScan(t *testing.T) {
	node, err := NewMultiRaftNode(NodeConfig{
		NodeID:        1,
		DataDir:       t.TempDir(),
		StorageEngine: "lsm",
	})
	if err != nil {
		t.Fatalf("NewMultiRaftNode failed: %v", err)
	}
	defer node.Stop()

	// 1. Seed 30 keys ("a/00".."a/09", "m/00".."m/09", "z/00".."z/09") into initial Range 1.
	for _, pref := range []string{"a/", "m/", "z/"} {
		for i := 0; i < 10; i++ {
			k := fmt.Sprintf("%s%02d", pref, i)
			if _, err := node.Put(k, "val-"+k); err != nil {
				t.Fatalf("Put(%s): %v", k, err)
			}
		}
	}

	// 2. Live split Range 1 at "m/" -> Range 1 ["", "m/"), Range 2 ["m/", "")
	left, right, err := node.SplitRange(1, "m/")
	if err != nil {
		t.Fatalf("SplitRange(1, m/) failed: %v", err)
	}
	if left.EndKey != "m/" || left.Epoch != 2 || right.StartKey != "m/" || right.EndKey != "" {
		t.Fatalf("unexpected split descriptors: left=%+v right=%+v", left, right)
	}

	// 3. Split Range 2 at "z/" -> 3 independent Raft groups!
	left2, right2, err := node.SplitRange(right.RangeID, "z/")
	if err != nil {
		t.Fatalf("SplitRange(%d, z/) failed: %v", right.RangeID, err)
	}
	if left2.StartKey != "m/" || left2.EndKey != "z/" || right2.StartKey != "z/" {
		t.Fatalf("unexpected second split descriptors: left2=%+v right2=%+v", left2, right2)
	}
	if len(node.Router().Ranges()) != 3 {
		t.Fatalf("expected 3 ranges, got %d", len(node.Router().Ranges()))
	}

	// 4. Verify all 30 keys are readable across their respective shards + write new keys to each shard.
	for _, pref := range []string{"a/", "m/", "z/"} {
		for i := 0; i < 10; i++ {
			k := fmt.Sprintf("%s%02d", pref, i)
			got, err := node.Get(k)
			if err != nil || got.Value != "val-"+k {
				t.Fatalf("Get(%s) after split failed: (%+v, %v)", k, got, err)
			}
		}
	}
	if _, err := node.Put("a/99", "new-left"); err != nil {
		t.Fatalf("Put a/99: %v", err)
	}
	if _, err := node.Put("z/99", "new-right"); err != nil {
		t.Fatalf("Put z/99: %v", err)
	}

	// 5. Cross-range paginated scan across all 3 Raft groups returns all 32 keys in exact sorted order!
	var keys []string
	cursor := ""
	for {
		res, err := node.Range(state.RangeOptions{
			StartKey: "a/",
			EndKey:   "zz",
			Cursor:   cursor,
			Limit:    7,
		})
		if err != nil {
			t.Fatalf("cross-range Range failed: %v", err)
		}
		for _, e := range res.Entries {
			keys = append(keys, e.Key)
		}
		if !res.More {
			break
		}
		cursor = res.NextCursor
	}
	if len(keys) != 32 {
		t.Fatalf("expected 32 keys across 3 shards, got %d", len(keys))
	}
	for i := 1; i < len(keys); i++ {
		if keys[i] <= keys[i-1] {
			t.Fatalf("cross-range keys not strictly sorted at %d: %q <= %q", i, keys[i], keys[i-1])
		}
	}
}
