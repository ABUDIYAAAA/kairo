package state

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestKVStoreAtomicScanPrefixAndLockFreeMemoryStats(t *testing.T) {
	kv := NewKVStore()
	defer kv.Close()

	// 1. Prove MemoryStats() is 100% lock-free even while writeMu.Lock() is held.
	kv.SetMemoryLimit(1024*1024, EvictionPolicyLRU)
	kv.writeMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, maxB, pol := kv.MemoryStats()
		if maxB != 1024*1024 || pol != EvictionPolicyLRU {
			t.Errorf("unexpected MemoryStats: max=%d pol=%s", maxB, pol)
		}
	}()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		kv.writeMu.Unlock()
		t.Fatal("MemoryStats() blocked on writeMu!")
	}
	kv.writeMu.Unlock()

	// 2. Prove ScanPrefix never observes torn multi-shard writes from ApplyBatch.
	// Seed 4 keys that hash to different shards, all starting with "acct/".
	initOps := []Command{
		{Op: OpPut, Key: "acct/a", Value: "gen-0"},
		{Op: OpPut, Key: "acct/b", Value: "gen-0"},
		{Op: OpPut, Key: "acct/c", Value: "gen-0"},
		{Op: OpPut, Key: "acct/d", Value: "gen-0"},
	}
	if _, err := kv.ApplyBatch(initOps); err != nil {
		t.Fatalf("initial ApplyBatch failed: %v", err)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for g := 1; g <= 500; g++ {
			val := fmt.Sprintf("gen-%d", g)
			_, err := kv.ApplyBatch([]Command{
				{Op: OpPut, Key: "acct/a", Value: val},
				{Op: OpPut, Key: "acct/b", Value: val},
				{Op: OpPut, Key: "acct/c", Value: val},
				{Op: OpPut, Key: "acct/d", Value: val},
			})
			if err != nil {
				t.Errorf("ApplyBatch gen %d failed: %v", g, err)
				return
			}
		}
		close(stop)
	}()

	for {
		select {
		case <-stop:
			wg.Wait()
			return
		default:
			items := kv.ScanPrefix("acct/")
			if len(items) != 4 {
				t.Fatalf("torn ScanPrefix count: got %d, want 4", len(items))
			}
			v0 := items["acct/a"].Value
			for k, it := range items {
				if it.Value != v0 {
					t.Fatalf("torn cross-shard ScanPrefix: acct/a=%q but %s=%q", v0, k, it.Value)
				}
			}
		}
	}
}

func TestKVStoreApplyBatchAllOrNothing(t *testing.T) {
	kv := NewKVStore()
	defer kv.Close()

	kv.Put("k3", "v3") // version = 1
	badVer := uint64(99)

	// 1. CAS failure on key #3 must not commit keys #1 and #2.
	_, err := kv.ApplyBatch([]Command{
		{Op: OpPut, Key: "k1", Value: "v1"},
		{Op: OpPut, Key: "k2", Value: "v2"},
		{Op: OpPut, Key: "k3", Value: "v3-new", ExpectedVersion: &badVer},
	})
	if !errors.Is(err, ErrVersionMismatch) {
		t.Fatalf("expected ErrVersionMismatch, got %v", err)
	}
	if _, err := kv.Get("k1"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("k1 should not exist after failed atomic batch, got err=%v", err)
	}
	if _, err := kv.Get("k2"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("k2 should not exist after failed atomic batch, got err=%v", err)
	}

	// 2. Memory limit failure on key #3 under EvictionPolicyReject must not commit keys #1 and #2.
	used, _, _ := kv.MemoryStats()
	kv.SetMemoryLimit(used+itemSize("k1", "v1")+itemSize("k2", "v2"), EvictionPolicyReject)
	_, err = kv.ApplyBatch([]Command{
		{Op: OpPut, Key: "k1", Value: "v1"},
		{Op: OpPut, Key: "k2", Value: "v2"},
		{Op: OpPut, Key: "k4", Value: "overflow-value"},
	})
	if !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded, got %v", err)
	}
	if _, err := kv.Get("k1"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("k1 should not exist after memory-rejected atomic batch, got err=%v", err)
	}

	// 3. Valid batch commits all keys atomically.
	kv.SetMemoryLimit(0, EvictionPolicyReject)
	okVer := uint64(1)
	items, err := kv.ApplyBatch([]Command{
		{Op: OpPut, Key: "k1", Value: "v1"},
		{Op: OpPut, Key: "k2", Value: "v2"},
		{Op: OpPut, Key: "k3", Value: "v3-updated", ExpectedVersion: &okVer},
	})
	if err != nil {
		t.Fatalf("valid ApplyBatch failed: %v", err)
	}
	if len(items) != 3 || items[2].Version != 2 || items[2].Value != "v3-updated" {
		t.Fatalf("unexpected ApplyBatch results: %+v", items)
	}
}

func TestKVStoreLRUEvictionAdvancesModRevision(t *testing.T) {
	kv := NewKVStore()
	defer kv.Close()

	hub := kv.WatcherHub()
	w, _, err := hub.Watch("", true, 0)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}
	defer w.Close()

	it1 := kv.Put("old", "1234567890")
	// Set memory limit to exact size of 1 key so inserting "new" evicts "old".
	kv.SetMemoryLimit(itemSize("old", "1234567890"), EvictionPolicyLRU)
	it2 := kv.Put("new", "1234567890")
	hub.Flush()

	// Expect 3 events in strictly increasing ModRevision order: Put(old), Delete(old), Put(new).
	var evs []WatchEvent
	for i := 0; i < 3; i++ {
		select {
		case ev := <-w.Events:
			evs = append(evs, ev)
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for watch event %d", i)
		}
	}

	if evs[0].Type != EventPut || evs[0].Key != "old" || evs[0].ModRevision != it1.ModRevision {
		t.Fatalf("unexpected event 0: %+v", evs[0])
	}
	if evs[1].Type != EventDelete || evs[1].Key != "old" {
		t.Fatalf("unexpected event 1 (expected LRU eviction delete): %+v", evs[1])
	}
	if evs[2].Type != EventPut || evs[2].Key != "new" || evs[2].ModRevision != it2.ModRevision {
		t.Fatalf("unexpected event 2: %+v", evs[2])
	}
	if !(evs[0].ModRevision < evs[1].ModRevision && evs[1].ModRevision < evs[2].ModRevision) {
		t.Fatalf("LRU eviction ModRevision did not strictly advance: %d, %d, %d",
			evs[0].ModRevision, evs[1].ModRevision, evs[2].ModRevision)
	}

	// Resuming watch from eviction revision must cleanly replay the triggering Put("new").
	w2, replayed, err := hub.Watch("", true, evs[1].ModRevision)
	if err != nil {
		t.Fatalf("Watch since eviction rev failed: %v", err)
	}
	defer w2.Close()
	if len(replayed) != 1 || replayed[0].Key != "new" || replayed[0].ModRevision != it2.ModRevision {
		t.Fatalf("unexpected replay after eviction rev: %+v", replayed)
	}
}
