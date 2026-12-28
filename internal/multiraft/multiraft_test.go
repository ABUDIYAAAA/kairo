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


func TestMultiRaftSplitPreservesMetadataConcurrentWritesAndRestart(t *testing.T) {
	dir := t.TempDir()
	node, err := NewMultiRaftNode(NodeConfig{
		NodeID:        1,
		DataDir:       dir,
		StorageEngine: "lsm",
	})
	if err != nil {
		t.Fatalf("NewMultiRaftNode: %v", err)
	}

	// Write z/meta 3 times with TTL so Version==3 and ExpiresAt > 0.
	if _, err := node.Put("z/meta", "v1"); err != nil {
		t.Fatalf("Put v1: %v", err)
	}
	if _, err := node.Put("z/meta", "v2"); err != nil {
		t.Fatalf("Put v2: %v", err)
	}
	it3, err := node.PutWithTTL("z/meta", "v3", 60_000)
	if err != nil || it3.Version != 3 || it3.ExpiresAt == 0 {
		t.Fatalf("PutWithTTL v3: (%+v, %v)", it3, err)
	}
	if _, err := node.Put("a/left", "stay-left"); err != nil {
		t.Fatalf("Put a/left: %v", err)
	}

	// Concurrent writer writing keys into [m/, ∞) while SplitRange executes.
	doneCh := make(chan error, 1)
	go func() {
		for i := 0; i < 20; i++ {
			k := fmt.Sprintf("z/conc-%02d", i)
			if _, err := node.Put(k, "ok"); err != nil {
				doneCh <- err
				return
			}
		}
		doneCh <- nil
	}()

	if _, _, err := node.SplitRange(1, "m/"); err != nil {
		t.Fatalf("SplitRange(1, m/): %v", err)
	}
	if err := <-doneCh; err != nil {
		t.Fatalf("concurrent writer failed during split: %v", err)
	}

	// 1. Metadata preserved on migrated key z/meta (Version == 3, ExpiresAt == it3.ExpiresAt).
	gotMeta, err := node.Get("z/meta")
	if err != nil || gotMeta.Value != "v3" || gotMeta.Version != 3 || gotMeta.ExpiresAt != it3.ExpiresAt {
		t.Fatalf("split wiped metadata on z/meta: got %+v want Version=3 ExpiresAt=%d (err=%v)", gotMeta, it3.ExpiresAt, err)
	}
	// 2. Zero concurrent writes lost.
	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("z/conc-%02d", i)
		if got, err := node.Get(k); err != nil || got.Value != "ok" {
			t.Fatalf("lost concurrent write %s across split: (%+v, %v)", k, got, err)
		}
	}

	// 3. Restart durability: Stop and reopen on same DataDir -> both ranges reload from ranges.json!
	node.Stop()

	node2, err := NewMultiRaftNode(NodeConfig{
		NodeID:        1,
		DataDir:       dir,
		StorageEngine: "lsm",
	})
	if err != nil {
		t.Fatalf("Reopen MultiRaftNode: %v", err)
	}
	defer node2.Stop()

	if len(node2.Router().Ranges()) != 2 {
		t.Fatalf("expected 2 persisted ranges after restart, got %d", len(node2.Router().Ranges()))
	}
	if got, err := node2.Get("a/left"); err != nil || got.Value != "stay-left" {
		t.Fatalf("a/left missing after restart: (%+v, %v)", got, err)
	}
	if got, err := node2.Get("z/meta"); err != nil || got.Value != "v3" || got.Version != 3 {
		t.Fatalf("z/meta missing or corrupted after restart: (%+v, %v)", got, err)
	}
}
