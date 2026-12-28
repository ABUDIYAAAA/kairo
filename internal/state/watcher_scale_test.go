package state

import (
	"fmt"
	"testing"
	"time"
)

func TestWatcherHubAsyncRadixScaleAndReplay(t *testing.T) {
	hub := NewWatcherHub(DefaultWatcherHistoryCapacity)
	defer hub.Close()

	// Register 500 distinct prefix watchers + 1 target prefix watcher.
	watchers := make([]*Watcher, 0, 501)
	for i := 0; i < 500; i++ {
		w, _, err := hub.Watch(fmt.Sprintf("tenant/%04d/", i), true, 0)
		if err != nil {
			t.Fatalf("Watch %d failed: %v", i, err)
		}
		watchers = append(watchers, w)
	}
	targetW, _, err := hub.Watch("tenant/0042/orders/", true, 0)
	if err != nil {
		t.Fatalf("target Watch failed: %v", err)
	}
	watchers = append(watchers, targetW)

	// Publish 1,500 events asynchronously; 100 match tenant/0042/orders/.
	const targetEvents = 100
	var rev uint64
	for i := 0; i < 1400; i++ {
		rev++
		hub.Publish(WatchEvent{
			Type:        EventPut,
			Key:         fmt.Sprintf("other/key/%d", i),
			Value:       "v",
			ModRevision: rev,
		})
	}
	for i := 0; i < targetEvents; i++ {
		rev++
		hub.Publish(WatchEvent{
			Type:        EventPut,
			Key:         fmt.Sprintf("tenant/0042/orders/%04d", i),
			Value:       fmt.Sprintf("ord-%d", i),
			ModRevision: rev,
		})
	}
	hub.Flush()

	// Verify strict ModRevision ordering on targetW.
	var lastRev uint64
	for i := 0; i < targetEvents; i++ {
		select {
		case ev := <-targetW.Events:
			if ev.ModRevision <= lastRev {
				t.Fatalf("out-of-order ModRevision: got %d after %d", ev.ModRevision, lastRev)
			}
			lastRev = ev.ModRevision
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for event %d/%d", i+1, targetEvents)
		}
	}

	// Verify 65,536-capacity replay ring buffer retains all 1,500 events without ErrCompacted.
	replayW, replayed, err := hub.Watch("tenant/0042/orders/", true, 1)
	if err != nil {
		t.Fatalf("replay Watch failed: %v", err)
	}
	defer replayW.Close()
	if len(replayed) != targetEvents {
		t.Fatalf("replayed len = %d, want %d", len(replayed), targetEvents)
	}

	for _, w := range watchers {
		w.Close()
	}
}
