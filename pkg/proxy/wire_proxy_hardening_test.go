package proxy

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestWireProxyDeliverReplyBoundedBackpressureDisconnectsSlowClient(t *testing.T) {
	wp := &WireProxy{}
	var closed atomic.Bool
	sink := &clientSink{
		writeCh:  make(chan wireOutFrame, 1),
		connDone: make(chan struct{}),
		closeFn: func() {
			closed.Store(true)
		},
	}

	// Fill writeCh completely.
	wp.deliverReply(sink, wireOutFrame{reqID: 1, status: 0})
	if closed.Load() {
		t.Fatal("client should not be closed while writeCh has capacity")
	}

	// Delivering into a permanently full writeCh must time out and invoke closeFn
	// rather than spawning an unbounded goroutine.
	start := time.Now()
	wp.deliverReply(sink, wireOutFrame{reqID: 2, status: 0})
	elapsed := time.Since(start)

	if !closed.Load() {
		t.Fatal("expected slow client closeFn to be called after backpressure timeout")
	}
	if elapsed < slowClientWriteTimeout-100*time.Millisecond {
		t.Fatalf("deliverReply returned too early (%v < %v)", elapsed, slowClientWriteTimeout)
	}
}
