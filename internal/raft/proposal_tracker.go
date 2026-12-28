package raft

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/state"
)

type proposalResult struct {
	item       state.Item
	batchItems []state.Item
	txnResult  *state.TxnResult
	err        error
}

type proposalState struct {
	ch         chan proposalResult
	submitTime time.Time
}

type clientPropKey struct {
	clientID string
	seqNum   uint64
}

type readIndexResponse struct {
	readIndex uint64
	err       error
}

type readWaitReq struct {
	readIndex uint64
	key       string
	ch        chan readResult
}

type readResult struct {
	item state.Item
	err  error
}

type appliedNotif struct {
	anonSeq    uint64
	clientKey  clientPropKey
	confIdx    uint64
	isClient   bool
	isConf     bool
	item       state.Item
	batchItems []state.Item
	txnResult  *state.TxnResult
	err        error
}

// proposalTracker owns all in-flight proposal, configuration change, and ReadIndex waiters
// along with commit latency metrics, isolated from RPC transport and topology locks.
type proposalTracker struct {
	mu              sync.Mutex
	anonProposals   map[uint64]*proposalState
	clientProposals map[clientPropKey][]*proposalState
	confProposals   map[uint64]*proposalState
	pendingReads    map[uint64]chan readIndexResponse
	waitingReads    []*readWaitReq

	reqSeq  atomic.Uint64
	readSeq atomic.Uint64

	totalCommits    atomic.Uint64
	commitLatencyNs atomic.Uint64
	maxCommitNs     atomic.Uint64
}

func newProposalTracker() *proposalTracker {
	return &proposalTracker{
		anonProposals:   make(map[uint64]*proposalState),
		clientProposals: make(map[clientPropKey][]*proposalState),
		confProposals:   make(map[uint64]*proposalState),
		pendingReads:    make(map[uint64]chan readIndexResponse),
	}
}

func (t *proposalTracker) registerAnon() (uint64, chan proposalResult) {
	seq := t.reqSeq.Add(1)
	ch := make(chan proposalResult, 1)
	t.mu.Lock()
	t.anonProposals[seq] = &proposalState{ch: ch, submitTime: time.Now()}
	t.mu.Unlock()
	return seq, ch
}

func (t *proposalTracker) cancelAnon(seq uint64) {
	t.mu.Lock()
	delete(t.anonProposals, seq)
	t.mu.Unlock()
}

func (t *proposalTracker) registerClient(key clientPropKey) chan proposalResult {
	ch := make(chan proposalResult, 1)
	t.mu.Lock()
	t.clientProposals[key] = append(t.clientProposals[key], &proposalState{ch: ch, submitTime: time.Now()})
	t.mu.Unlock()
	return ch
}

func (t *proposalTracker) cancelClient(key clientPropKey, ch chan proposalResult) {
	t.mu.Lock()
	if waiters, ok := t.clientProposals[key]; ok {
		kept := waiters[:0]
		for _, w := range waiters {
			if w.ch != ch {
				kept = append(kept, w)
			}
		}
		if len(kept) == 0 {
			delete(t.clientProposals, key)
		} else {
			t.clientProposals[key] = kept
		}
	}
	t.mu.Unlock()
}

func (t *proposalTracker) registerConf(index uint64, ch chan proposalResult) {
	t.mu.Lock()
	t.confProposals[index] = &proposalState{ch: ch, submitTime: time.Now()}
	t.mu.Unlock()
}

func (t *proposalTracker) cancelConf(index uint64) {
	t.mu.Lock()
	delete(t.confProposals, index)
	t.mu.Unlock()
}

// claimConf atomically detaches the waiter for a committed ConfChange before ApplyConfChange runs,
// so a leader self-removal SoftState step-down cannot race and fail the committed waiter with ErrNotLeader.
func (t *proposalTracker) claimConf(index uint64) *proposalState {
	t.mu.Lock()
	prop, ok := t.confProposals[index]
	if ok {
		delete(t.confProposals, index)
	}
	t.mu.Unlock()
	return prop
}

func (t *proposalTracker) complete(prop *proposalState, item state.Item, err error) {
	if prop == nil {
		return
	}
	if !prop.submitTime.IsZero() {
		commitNs := uint64(time.Since(prop.submitTime).Nanoseconds())
		t.commitLatencyNs.Add(commitNs)
		t.totalCommits.Add(1)
		for {
			cur := t.maxCommitNs.Load()
			if commitNs <= cur || t.maxCommitNs.CompareAndSwap(cur, commitNs) {
				break
			}
		}
	}
	prop.ch <- proposalResult{item: item, err: err}
}

func (t *proposalTracker) resolveApplied(notifs []appliedNotif) {
	if len(notifs) == 0 {
		return
	}
	t.mu.Lock()
	for _, notif := range notifs {
		if notif.isClient {
			if waiters, ok := t.clientProposals[notif.clientKey]; ok {
				delete(t.clientProposals, notif.clientKey)
				for _, prop := range waiters {
					if !prop.submitTime.IsZero() {
						commitNs := uint64(time.Since(prop.submitTime).Nanoseconds())
						t.commitLatencyNs.Add(commitNs)
						t.totalCommits.Add(1)
						for {
							cur := t.maxCommitNs.Load()
							if commitNs <= cur || t.maxCommitNs.CompareAndSwap(cur, commitNs) {
								break
							}
						}
					}
					prop.ch <- proposalResult{item: notif.item, batchItems: notif.batchItems, txnResult: notif.txnResult, err: notif.err}
				}
			}
			continue
		}
		var prop *proposalState
		if notif.isConf {
			if p, ok := t.confProposals[notif.confIdx]; ok {
				delete(t.confProposals, notif.confIdx)
				prop = p
			}
		} else if notif.anonSeq != 0 {
			if p, ok := t.anonProposals[notif.anonSeq]; ok {
				delete(t.anonProposals, notif.anonSeq)
				prop = p
			}
		}
		if prop != nil {
			if !prop.submitTime.IsZero() {
				commitNs := uint64(time.Since(prop.submitTime).Nanoseconds())
				t.commitLatencyNs.Add(commitNs)
				t.totalCommits.Add(1)
				for {
					cur := t.maxCommitNs.Load()
					if commitNs <= cur || t.maxCommitNs.CompareAndSwap(cur, commitNs) {
						break
					}
				}
			}
			prop.ch <- proposalResult{item: notif.item, batchItems: notif.batchItems, txnResult: notif.txnResult, err: notif.err}
		}
	}
	t.mu.Unlock()
}

func (t *proposalTracker) registerReadIndex() (uint64, chan readIndexResponse) {
	id := t.readSeq.Add(1)
	ch := make(chan readIndexResponse, 1)
	t.mu.Lock()
	t.pendingReads[id] = ch
	t.mu.Unlock()
	return id, ch
}

func (t *proposalTracker) cancelReadIndex(id uint64) {
	t.mu.Lock()
	delete(t.pendingReads, id)
	t.mu.Unlock()
}

func (t *proposalTracker) deliverReadStates(states []ReadState) {
	if len(states) == 0 {
		return
	}
	t.mu.Lock()
	for _, rs := range states {
		if len(rs.RequestCtx) == 8 {
			reqID := decodeUint64(rs.RequestCtx)
			if ch, ok := t.pendingReads[reqID]; ok {
				delete(t.pendingReads, reqID)
				ch <- readIndexResponse{readIndex: rs.Index}
			}
		}
	}
	t.mu.Unlock()
}

// enqueueWaitingRead registers a read waiting for lastApplied >= readIndex.
// Returns (ch, false) if queued, or (nil, true) if lastApplied already reached readIndex.
func (t *proposalTracker) enqueueWaitingRead(readIndex uint64, key string, lastApplied *atomic.Uint64) (chan readResult, bool) {
	ch := make(chan readResult, 1)
	t.mu.Lock()
	if lastApplied.Load() >= readIndex {
		t.mu.Unlock()
		return nil, true
	}
	t.waitingReads = append(t.waitingReads, &readWaitReq{
		readIndex: readIndex,
		key:       key,
		ch:        ch,
	})
	t.mu.Unlock()
	return ch, false
}

func (t *proposalTracker) unblockReads(curApplied uint64, kv *state.KVStore) {
	t.mu.Lock()
	if len(t.waitingReads) > 0 {
		remaining := t.waitingReads[:0]
		for _, req := range t.waitingReads {
			if req.readIndex <= curApplied {
				if req.key == "" {
					req.ch <- readResult{}
				} else {
					item, err := kv.Get(req.key)
					req.ch <- readResult{item: item, err: err}
				}
			} else {
				remaining = append(remaining, req)
			}
		}
		t.waitingReads = remaining
	}
	t.mu.Unlock()
}

// failAll wakes every in-flight proposal, conf change, and read waiter with err.
func (t *proposalTracker) failAll(err error) {
	t.mu.Lock()
	for k, prop := range t.anonProposals {
		delete(t.anonProposals, k)
		prop.ch <- proposalResult{err: err}
	}
	for k, waiters := range t.clientProposals {
		delete(t.clientProposals, k)
		for _, prop := range waiters {
			prop.ch <- proposalResult{err: err}
		}
	}
	for k, prop := range t.confProposals {
		delete(t.confProposals, k)
		prop.ch <- proposalResult{err: err}
	}
	for k, ch := range t.pendingReads {
		delete(t.pendingReads, k)
		ch <- readIndexResponse{err: err}
	}
	for _, req := range t.waitingReads {
		req.ch <- readResult{err: err}
	}
	t.waitingReads = nil
	t.mu.Unlock()
}

func (t *proposalTracker) commitMetrics() (avg, max time.Duration, total uint64) {
	total = t.totalCommits.Load()
	if total > 0 {
		avg = time.Duration(t.commitLatencyNs.Load() / total)
	}
	max = time.Duration(t.maxCommitNs.Load())
	return avg, max, total
}
