package raft

import (
	"sync"
	"sync/atomic"

	"github.com/ABUDIYAAAA/kairo/internal/transport"
)

// rpcCorrelator matches incoming Raft RPC handlers to their corresponding outbound
// FSM response messages by unique local ReqID rather than positional FIFO queues.
// If an incoming RPC times out and unregisters its ReqID, any late FSM response
// for that ReqID is cleanly discarded and can never wake a different RPC caller.
type rpcCorrelator struct {
	seq   atomic.Uint64
	mu    sync.Mutex
	votes map[uint64]chan transport.RequestVoteReply
	apps  map[uint64]chan transport.AppendEntriesReply
	snaps map[uint64]chan transport.InstallSnapshotReply
}

func newRPCCorrelator() *rpcCorrelator {
	return &rpcCorrelator{
		votes: make(map[uint64]chan transport.RequestVoteReply),
		apps:  make(map[uint64]chan transport.AppendEntriesReply),
		snaps: make(map[uint64]chan transport.InstallSnapshotReply),
	}
}

func (c *rpcCorrelator) registerVote() (uint64, chan transport.RequestVoteReply) {
	id := c.seq.Add(1)
	ch := make(chan transport.RequestVoteReply, 1)
	c.mu.Lock()
	c.votes[id] = ch
	c.mu.Unlock()
	return id, ch
}

func (c *rpcCorrelator) cancelVote(id uint64) {
	c.mu.Lock()
	delete(c.votes, id)
	c.mu.Unlock()
}

func (c *rpcCorrelator) deliverVote(id uint64, reply transport.RequestVoteReply) bool {
	if id == 0 {
		return false
	}
	c.mu.Lock()
	ch, ok := c.votes[id]
	if ok {
		delete(c.votes, id)
	}
	c.mu.Unlock()
	if ok {
		ch <- reply
	}
	return ok
}

func (c *rpcCorrelator) registerApp() (uint64, chan transport.AppendEntriesReply) {
	id := c.seq.Add(1)
	ch := make(chan transport.AppendEntriesReply, 1)
	c.mu.Lock()
	c.apps[id] = ch
	c.mu.Unlock()
	return id, ch
}

func (c *rpcCorrelator) cancelApp(id uint64) {
	c.mu.Lock()
	delete(c.apps, id)
	c.mu.Unlock()
}

func (c *rpcCorrelator) deliverApp(id uint64, reply transport.AppendEntriesReply) bool {
	if id == 0 {
		return false
	}
	c.mu.Lock()
	ch, ok := c.apps[id]
	if ok {
		delete(c.apps, id)
	}
	c.mu.Unlock()
	if ok {
		ch <- reply
	}
	return ok
}

func (c *rpcCorrelator) registerSnap() (uint64, chan transport.InstallSnapshotReply) {
	id := c.seq.Add(1)
	ch := make(chan transport.InstallSnapshotReply, 1)
	c.mu.Lock()
	c.snaps[id] = ch
	c.mu.Unlock()
	return id, ch
}

func (c *rpcCorrelator) cancelSnap(id uint64) {
	c.mu.Lock()
	delete(c.snaps, id)
	c.mu.Unlock()
}

func (c *rpcCorrelator) deliverSnap(id uint64, reply transport.InstallSnapshotReply) bool {
	if id == 0 {
		return false
	}
	c.mu.Lock()
	ch, ok := c.snaps[id]
	if ok {
		delete(c.snaps, id)
	}
	c.mu.Unlock()
	if ok {
		ch <- reply
	}
	return ok
}
