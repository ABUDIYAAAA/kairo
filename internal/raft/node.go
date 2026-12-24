package raft

import (
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
)

var ErrStopped = errors.New("raft: node stopped")

type nodeSnapshot struct {
	role        state.Role
	term        uint64
	lead        int
	commitIndex uint64
	applied     uint64
	lastIndex   uint64
	confRev     uint64
}

type confPropReq struct {
	data       []byte
	onAssigned func(uint64)
	resp       chan confPropResp
}

type confPropResp struct {
	index uint64
	err   error
}

// Node represents a Raft node powered by the pure state machine,
// coordinating event delivery via channels, matching etcd/raft's Node architecture.
type Node struct {
	id        int
	raft      *Raft
	recvC     chan Message
	confPropC chan confPropReq
	tickC     chan struct{}
	readyC    chan Ready
	advC      chan struct{}
	stopCh    chan struct{}
	wg        sync.WaitGroup
	mu        sync.RWMutex
	snap      atomic.Pointer[nodeSnapshot]
}

// StartNode launches the event-loop goroutine for a pure Raft state machine.
func StartNode(c Config) *Node {
	r := NewRaft(c)
	n := &Node{
		id:        c.ID,
		raft:      r,
		recvC:     make(chan Message, 16384),
		confPropC: make(chan confPropReq, 16),
		tickC:     make(chan struct{}, 128),
		readyC:    make(chan Ready),
		advC:      make(chan struct{}),
		stopCh:    make(chan struct{}),
	}
	n.publishSnapshotLocked()

	n.wg.Add(1)
	go n.run()
	return n
}

func (n *Node) publishSnapshotLocked() {
	n.snap.Store(&nodeSnapshot{
		role:        n.raft.Role(),
		term:        n.raft.Term(),
		lead:        n.raft.Lead(),
		commitIndex: n.raft.CommitIndex(),
		applied:     n.raft.Applied(),
		lastIndex:   n.raft.LastIndex(),
		confRev:     n.raft.ConfRev(),
	})
}

func (n *Node) run() {
	defer n.wg.Done()

	for {
		// Always sweep queued incoming messages BEFORE building Ready so proposals
		// that arrived during disk fsync are coalesced into the very next WAL batch.
		drained := false
		for i := 0; i < 2048; i++ {
			select {
			case m := <-n.recvC:
				if !drained {
					n.mu.Lock()
					n.raft.SetDeferBroadcast(true)
					drained = true
				}
				_ = n.raft.Step(m)
			default:
				i = 2048
			}
		}
		if drained {
			n.raft.FlushBroadcast()
			n.raft.SetDeferBroadcast(false)
			n.publishSnapshotLocked()
			n.mu.Unlock()
		}

		var readyC chan Ready
		var rd Ready

		n.mu.Lock()
		if n.raft.HasReady() {
			rd = n.raft.Ready()
			readyC = n.readyC
		}
		n.mu.Unlock()

		select {
		case <-n.stopCh:
			return

		case <-n.tickC:
			n.mu.Lock()
			n.raft.Tick()
			n.publishSnapshotLocked()
			n.mu.Unlock()

		case req := <-n.confPropC:
			n.mu.Lock()
			err := n.raft.Step(Message{
				Type:    MsgProp,
				From:    n.id,
				Entries: []storage.LogEntry{{Type: storage.EntryConfChange, Data: req.data}},
			})
			var assignedIdx uint64
			if err == nil {
				assignedIdx = n.raft.LastIndex()
			}
			n.publishSnapshotLocked()
			n.mu.Unlock()
			if err == nil && req.onAssigned != nil {
				req.onAssigned(assignedIdx)
			}
			req.resp <- confPropResp{index: assignedIdx, err: err}

		case m := <-n.recvC:
			n.mu.Lock()
			n.raft.SetDeferBroadcast(true)
			_ = n.raft.Step(m)
			// Aggressive opportunistic batching of queued messages to maximize throughput
			for i := 0; i < 2048; i++ {
				select {
				case nextM := <-n.recvC:
					_ = n.raft.Step(nextM)
				default:
					i = 2048
				}
			}
			n.raft.FlushBroadcast()
			n.raft.SetDeferBroadcast(false)
			n.publishSnapshotLocked()
			n.mu.Unlock()

		case readyC <- rd:
			// Wait for caller to advance the processed Ready batch
			select {
			case <-n.advC:
				n.mu.Lock()
				n.raft.Advance()
				n.publishSnapshotLocked()
				n.mu.Unlock()
			case <-n.stopCh:
				return
			}
		}
	}
}

// Tick increments the logical clock of the state machine.
func (n *Node) Tick() {
	select {
	case n.tickC <- struct{}{}:
	case <-n.stopCh:
	}
}

// Step feeds a protocol message into the state machine.
func (n *Node) Step(m Message) error {
	select {
	case n.recvC <- m:
		return nil
	case <-n.stopCh:
		return ErrStopped
	}
}

// Ready returns the channel yielding point-in-time Ready batches to be processed.
func (n *Node) Ready() <-chan Ready {
	return n.readyC
}

// Advance notifies the state machine that the current Ready batch has been written to disk and network.
func (n *Node) Advance() {
	select {
	case n.advC <- struct{}{}:
	case <-n.stopCh:
	}
}

// Stop gracefully terminates the node event loop.
func (n *Node) Stop() {
	select {
	case <-n.stopCh:
		return
	default:
		close(n.stopCh)
	}
	n.wg.Wait()
}

// Role returns current role (lock-free).
func (n *Node) Role() state.Role {
	return n.snap.Load().role
}

// Term returns current term (lock-free).
func (n *Node) Term() uint64 {
	return n.snap.Load().term
}

// Lead returns current leader ID (lock-free).
func (n *Node) Lead() int {
	return n.snap.Load().lead
}

// CommitIndex returns the highest committed log index known (lock-free).
func (n *Node) CommitIndex() uint64 {
	return n.snap.Load().commitIndex
}

// Applied returns the highest applied log index (lock-free).
func (n *Node) Applied() uint64 {
	return n.snap.Load().applied
}

// LastIndex returns the last log entry index in the state machine (lock-free).
func (n *Node) LastIndex() uint64 {
	return n.snap.Load().lastIndex
}

// Propose submits a log entry payload to be replicated across the Raft cluster (lock-free).
func (n *Node) Propose(data []byte) error {
	return n.Step(Message{
		Type:    MsgProp,
		From:    n.id,
		Entries: []storage.LogEntry{{Data: data}},
	})
}

// CompactLog informs the Raft state machine of a discarded log prefix up to meta.LastIncludedIndex.
func (n *Node) CompactLog(meta storage.SnapshotMeta, data []byte) {
	n.mu.Lock()
	n.raft.CompactLog(meta, data)
	n.publishSnapshotLocked()
	n.mu.Unlock()
}

// ReadIndex submits a request context to obtain a confirmed linearizable commitIndex (Raft §8).
func (n *Node) ReadIndex(ctx []byte) error {
	return n.Step(Message{
		Type:    MsgReadIndex,
		From:    n.id,
		Entries: []storage.LogEntry{{Data: ctx}},
	})
}

// ProposeConfChange synchronously validates and appends a configuration change entry
// in the Raft state machine, returning its exact assigned log index or any validation error.
// If onAssigned is provided, it runs inside the Node loop before any subsequent Ready batch
// can emit the entry, guaranteeing waiter registration precedes apply even on single-node clusters.
func (n *Node) ProposeConfChange(cc storage.ConfChange, onAssigned ...func(uint64)) (uint64, error) {
	data, err := json.Marshal(cc)
	if err != nil {
		return 0, err
	}
	var hook func(uint64)
	if len(onAssigned) > 0 {
		hook = onAssigned[0]
	}
	respC := make(chan confPropResp, 1)
	select {
	case n.confPropC <- confPropReq{data: data, onAssigned: hook, resp: respC}:
	case <-n.stopCh:
		return 0, ErrStopped
	}
	select {
	case res := <-respC:
		return res.index, res.err
	case <-n.stopCh:
		return 0, ErrStopped
	}
}

// ApplyConfChange applies a committed configuration change to the Raft state machine.
func (n *Node) ApplyConfChange(cc storage.ConfChange) (storage.ConfState, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	cs, err := n.raft.ApplyConfChange(cc)
	n.publishSnapshotLocked()
	return cs, err
}

// ConfState returns the current cluster membership configuration.
func (n *Node) ConfState() storage.ConfState {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.raft.ConfState()
}

// ConfRev returns the monotonic configuration change revision counter (lock-free).
func (n *Node) ConfRev() uint64 {
	return n.snap.Load().confRev
}

// IsLearnerCaughtUp checks whether a learner is ready for promotion to voter.
func (n *Node) IsLearnerCaughtUp(id int) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.raft.IsLearnerCaughtUp(id)
}
