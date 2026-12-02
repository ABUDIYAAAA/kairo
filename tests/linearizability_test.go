package tests

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
)

// ---------------------------------------------------------------------------
// Formal Linearizability History Checker (Wing & Gong / Porcupine algorithm)
// ---------------------------------------------------------------------------

type HistoryOpKind int

const (
	HistPut HistoryOpKind = iota
	HistGet
	HistDelete
	HistCAS
)

func (k HistoryOpKind) String() string {
	switch k {
	case HistPut:
		return "PUT"
	case HistGet:
		return "GET"
	case HistDelete:
		return "DELETE"
	case HistCAS:
		return "CAS"
	default:
		return "UNKNOWN"
	}
}

// HistoryOp represents a single client operation invocation and completion interval.
// For indeterminate writes (e.g. timeout/partition mid-RPC where the write may or
// may not have committed), set UnknownOutcome = true and ReturnTime = math.MaxInt64.
type HistoryOp struct {
	ID              int
	Key             string
	Kind            HistoryOpKind
	Value           string
	ExpectedVersion uint64

	// Observed outputs (valid when UnknownOutcome == false)
	OutFound   bool
	OutOK      bool
	OutValue   string
	OutVersion uint64

	InvokeTime     int64 // Monotonic nanoseconds
	ReturnTime     int64 // Monotonic nanoseconds (math.MaxInt64 if UnknownOutcome)
	UnknownOutcome bool
}

type kvRegState struct {
	exists  bool
	value   string
	version uint64
}

// stepKV applies a completed operation to the single-key register model.
// Returns (nextState, true) if the observed outputs are consistent with the model.
func stepKV(cur kvRegState, op HistoryOp) (kvRegState, bool) {
	switch op.Kind {
	case HistPut:
		nextVer := uint64(1)
		if cur.exists {
			nextVer = cur.version + 1
		}
		if !op.UnknownOutcome && op.OutVersion != nextVer {
			return cur, false
		}
		return kvRegState{exists: true, value: op.Value, version: nextVer}, true

	case HistGet:
		if op.UnknownOutcome {
			return cur, true
		}
		if op.OutFound != cur.exists {
			return cur, false
		}
		if cur.exists && (op.OutValue != cur.value || op.OutVersion != cur.version) {
			return cur, false
		}
		return cur, true

	case HistDelete:
		if !cur.exists {
			if !op.UnknownOutcome && op.OutFound {
				return cur, false
			}
			return cur, true
		}
		if !op.UnknownOutcome && (!op.OutFound || op.OutVersion != cur.version+1) {
			return cur, false
		}
		return kvRegState{exists: false, value: "", version: 0}, true

	case HistCAS:
		matches := (op.ExpectedVersion == 0 && !cur.exists) ||
			(op.ExpectedVersion > 0 && cur.exists && cur.version == op.ExpectedVersion)
		if !matches {
			if !op.UnknownOutcome && op.OutOK {
				return cur, false
			}
			return cur, true
		}
		nextVer := uint64(1)
		if cur.exists {
			nextVer = cur.version + 1
		}
		if !op.UnknownOutcome && (!op.OutOK || op.OutVersion != nextVer) {
			return cur, false
		}
		return kvRegState{exists: true, value: op.Value, version: nextVer}, true

	default:
		return cur, false
	}
}

// CheckKVLinearizability verifies that a concurrent KV history is strictly
// linearizable by partitioning per key (Herlihy & Wing locality property) and
// running memoized Wing-Gong DFS with support for indeterminate writes.
func CheckKVLinearizability(history []HistoryOp) (bool, string) {
	byKey := make(map[string][]HistoryOp)
	for _, op := range history {
		byKey[op.Key] = append(byKey[op.Key], op)
	}

	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, key := range keys {
		ops := byKey[key]
		if ok, reason := checkSingleKeyLinearizable(key, ops); !ok {
			return false, reason
		}
	}
	return true, ""
}

func checkSingleKeyLinearizable(key string, ops []HistoryOp) (bool, string) {
	// Separate completed operations (must all be linearized) from indeterminate
	// write operations (may or may not have taken effect at any time >= InvokeTime).
	var completed []HistoryOp
	var indeterminate []HistoryOp
	for _, op := range ops {
		if op.UnknownOutcome {
			// Indeterminate reads have no state effect and can be ignored.
			if op.Kind != HistGet {
				indeterminate = append(indeterminate, op)
			}
		} else {
			completed = append(completed, op)
		}
	}

	if len(completed) == 0 {
		return true, ""
	}

	// Sort completed ops by ReturnTime ascending so finding the minimal remaining
	// return time is a fast linear scan from the front.
	sort.Slice(completed, func(i, j int) bool {
		if completed[i].ReturnTime != completed[j].ReturnTime {
			return completed[i].ReturnTime < completed[j].ReturnTime
		}
		return completed[i].InvokeTime < completed[j].InvokeTime
	})

	sort.Slice(indeterminate, func(i, j int) bool {
		return indeterminate[i].InvokeTime < indeterminate[j].InvokeTime
	})

	usedCompleted := make([]bool, len(completed))
	usedIndet := make([]bool, len(indeterminate))

	// Memoization table of failed search states to avoid exponential blowup.
	type memoKey struct {
		bits  string
		state kvRegState
	}
	failed := make(map[memoKey]struct{})

	encodeUsed := func() string {
		buf := make([]byte, len(usedCompleted)+1+len(usedIndet))
		for i, u := range usedCompleted {
			if u {
				buf[i] = '1'
			} else {
				buf[i] = '0'
			}
		}
		buf[len(usedCompleted)] = '|'
		offset := len(usedCompleted) + 1
		for i, u := range usedIndet {
			if u {
				buf[offset+i] = '1'
			} else {
				buf[offset+i] = '0'
			}
		}
		return string(buf)
	}

	const maxSteps = 250_000
	steps := 0

	var dfs func(remaining int, cur kvRegState) bool
	dfs = func(remaining int, cur kvRegState) bool {
		if remaining == 0 {
			return true
		}
		steps++
		if steps > maxSteps {
			return false
		}

		mk := memoKey{bits: encodeUsed(), state: cur}
		if _, seen := failed[mk]; seen {
			return false
		}

		// Find minimal ReturnTime among remaining completed operations.
		// Any operation linearized next MUST have InvokeTime <= minReturnTime.
		var minReturn int64 = math.MaxInt64
		for i, op := range completed {
			if !usedCompleted[i] {
				minReturn = op.ReturnTime
				break // completed is sorted by ReturnTime ascending
			}
		}

		// 1. Try linearizing any eligible completed operation first.
		for i, op := range completed {
			if usedCompleted[i] {
				continue
			}
			if op.InvokeTime > minReturn {
				continue
			}
			next, ok := stepKV(cur, op)
			if !ok {
				continue
			}
			usedCompleted[i] = true
			if dfs(remaining-1, next) {
				return true
			}
			usedCompleted[i] = false
		}

		// 2. Try linearizing an eligible indeterminate write if it actually changes state.
		for i, op := range indeterminate {
			if usedIndet[i] {
				continue
			}
			if op.InvokeTime > minReturn {
				break // indeterminate is sorted by InvokeTime ascending
			}
			next, ok := stepKV(cur, op)
			if !ok || next == cur {
				continue
			}
			usedIndet[i] = true
			if dfs(remaining, next) {
				return true
			}
			usedIndet[i] = false
		}

		failed[mk] = struct{}{}
		return false
	}

	if dfs(len(completed), kvRegState{}) {
		return true, ""
	}
	if steps > maxSteps {
		return false, fmt.Sprintf("key %q: linearizability search exceeded step budget (%d steps, %d completed, %d indeterminate)",
			key, maxSteps, len(completed), len(indeterminate))
	}
	return false, fmt.Sprintf("key %q: history is NOT linearizable (%d completed ops, %d indeterminate ops)",
		key, len(completed), len(indeterminate))
}

// ---------------------------------------------------------------------------
// Self-tests proving the checker detects real linearizability violations
// ---------------------------------------------------------------------------

func TestLinearizabilityCheckerDetectsViolation(t *testing.T) {
	// 1. Valid concurrent overlapping history:
	//    Put("a") [0..20] overlaps with Get() [5..15] returning not-found,
	//    followed by Get() [25..30] returning "a" (v1).
	valid := []HistoryOp{
		{ID: 1, Key: "k", Kind: HistPut, Value: "a", OutVersion: 1, InvokeTime: 0, ReturnTime: 20},
		{ID: 2, Key: "k", Kind: HistGet, OutFound: false, InvokeTime: 5, ReturnTime: 15},
		{ID: 3, Key: "k", Kind: HistGet, OutFound: true, OutValue: "a", OutVersion: 1, InvokeTime: 25, ReturnTime: 30},
	}
	if ok, reason := CheckKVLinearizability(valid); !ok {
		t.Fatalf("expected valid overlapping history to pass, got: %s", reason)
	}

	// 2. Stale read violation:
	//    Put("v1") [0..10], Put("v2") [15..25], then Get() [30..40] returns stale "v1"!
	staleRead := []HistoryOp{
		{ID: 1, Key: "k", Kind: HistPut, Value: "v1", OutVersion: 1, InvokeTime: 0, ReturnTime: 10},
		{ID: 2, Key: "k", Kind: HistPut, Value: "v2", OutVersion: 2, InvokeTime: 15, ReturnTime: 25},
		{ID: 3, Key: "k", Kind: HistGet, OutFound: true, OutValue: "v1", OutVersion: 1, InvokeTime: 30, ReturnTime: 40},
	}
	if ok, _ := CheckKVLinearizability(staleRead); ok {
		t.Fatalf("expected stale-read history to be REJECTED as non-linearizable, but it passed")
	}

	// 3. Indeterminate write that actually committed:
	//    Put("v1") [0..∞) timed out, then Get() [10..20] sees "v1" (v1) -> linearizable!
	indetCommitted := []HistoryOp{
		{ID: 1, Key: "k", Kind: HistPut, Value: "v1", InvokeTime: 0, ReturnTime: math.MaxInt64, UnknownOutcome: true},
		{ID: 2, Key: "k", Kind: HistGet, OutFound: true, OutValue: "v1", OutVersion: 1, InvokeTime: 10, ReturnTime: 20},
	}
	if ok, reason := CheckKVLinearizability(indetCommitted); !ok {
		t.Fatalf("expected indeterminate-committed history to pass, got: %s", reason)
	}
}

// ---------------------------------------------------------------------------
// End-to-End Linearizability Test Under Concurrent Ops + Random Faults
// ---------------------------------------------------------------------------

func TestLinearizabilityConcurrentOpsUnderRandomFaults(t *testing.T) {
	// 5-node cluster with simulated network supporting partitions, delays, packet drops, and node disconnects
	h, err := NewClusterHarness(5)
	if err != nil {
		t.Fatalf("failed to start 5-node cluster harness: %v", err)
	}
	defer h.StopAll()

	h.WaitSingleLeader(t, 5*time.Second)

	keys := []string{"lin-k1", "lin-k2", "lin-k3"}
	startTime := time.Now()

	var histMu sync.Mutex
	var history []HistoryOp
	nextOpID := 0

	record := func(op HistoryOp) {
		histMu.Lock()
		nextOpID++
		op.ID = nextOpID
		history = append(history, op)
		histMu.Unlock()
	}

	stopCh := make(chan struct{})
	var faultWg sync.WaitGroup

	// Fault injector goroutine: randomly injects delays, packet drops, leader partitions,
	// and node disconnects/reconnects while keeping the cluster recoverable.
	faultWg.Add(1)
	go func() {
		defer faultWg.Done()
		rng := rand.New(rand.NewSource(42))

		for round := 0; round < 6; round++ {
			select {
			case <-stopCh:
				return
			default:
			}

			switch round % 4 {
			case 0:
				// Inject network jitter + 10% packet loss
				h.net.SetDelay(2*time.Millisecond, 12*time.Millisecond)
				h.net.SetLossRate(0.10)
				time.Sleep(250 * time.Millisecond)
				h.net.SetLossRate(0)
				h.net.SetDelay(0, 0)

			case 1:
				// Partition current leader + 1 follower away from the 3-node majority
				leaders := h.CheckLeaders(t)
				if len(leaders) > 0 {
					curLeader := leaders[0]
					minority := []int{curLeader}
					majority := make([]int, 0, 4)
					for id := 1; id <= 5; id++ {
						if id == curLeader {
							continue
						}
						if len(minority) < 2 {
							minority = append(minority, id)
						} else {
							majority = append(majority, id)
						}
					}
					h.net.Partition(minority, majority)
					time.Sleep(600 * time.Millisecond)
					h.net.Heal()
				}

			case 2:
				// Disconnect 2 random nodes (bare quorum 3/5 remains available)
				n1 := 1 + rng.Intn(5)
				n2 := 1 + (n1 % 5)
				h.net.Disconnect(n1)
				h.net.Disconnect(n2)
				time.Sleep(350 * time.Millisecond)
				h.net.Reconnect(n1)
				h.net.Reconnect(n2)

			case 3:
				// Brief calm window so cluster heals & commits cleanly
				time.Sleep(250 * time.Millisecond)
			}
		}
	}()

	// Concurrent client workers issuing overlapping Put, LinearizableGet, CAS, and Delete
	// operations to random nodes (both leaders and followers).
	const numWorkers = 6
	const opsPerWorker = 20

	var workerWg sync.WaitGroup
	for w := 0; w < numWorkers; w++ {
		workerWg.Add(1)
		go func(workerID int) {
			defer workerWg.Done()
			rng := rand.New(rand.NewSource(int64(1000 + workerID)))
			lastKnownVer := make(map[string]uint64)

			for i := 0; i < opsPerWorker; i++ {
				key := keys[rng.Intn(len(keys))]
				targetID := 1 + rng.Intn(5)
				node := h.nodes[targetID]

				choice := rng.Intn(10)
				invoke := time.Since(startTime).Nanoseconds()

				switch {
				case choice < 4: // 40% Linearizable GET (leader or follower ReadIndex)
					item, err := node.ExecuteOrForwardLinearizableGet(key)
					ret := time.Since(startTime).Nanoseconds()
					if err == nil {
						lastKnownVer[key] = item.Version
						record(HistoryOp{
							Key:        key,
							Kind:       HistGet,
							OutFound:   true,
							OutValue:   item.Value,
							OutVersion: item.Version,
							InvokeTime: invoke,
							ReturnTime: ret,
						})
					} else if errors.Is(err, state.ErrKeyNotFound) {
						lastKnownVer[key] = 0
						record(HistoryOp{
							Key:        key,
							Kind:       HistGet,
							OutFound:   false,
							InvokeTime: invoke,
							ReturnTime: ret,
						})
					}
					// Failed reads (timeout/not-leader during partition) have no state effect

				case choice < 7: // 30% PUT
					val := fmt.Sprintf("w%d-op%d", workerID, i)
					item, err := node.ExecuteOrForwardPut(key, val, nil)
					ret := time.Since(startTime).Nanoseconds()
					if err == nil {
						lastKnownVer[key] = item.Version
						record(HistoryOp{
							Key:        key,
							Kind:       HistPut,
							Value:      val,
							OutVersion: item.Version,
							InvokeTime: invoke,
							ReturnTime: ret,
						})
					} else if !errors.Is(err, raft.ErrNotLeader) {
						// Timeout or transport error: write may have committed on the leader!
						record(HistoryOp{
							Key:            key,
							Kind:           HistPut,
							Value:          val,
							InvokeTime:     invoke,
							ReturnTime:     math.MaxInt64,
							UnknownOutcome: true,
						})
					} else {
						// ErrNotLeader from an isolated/follower node could still have been forwarded
						// right before leadership changed; treat conservatively as indeterminate.
						record(HistoryOp{
							Key:            key,
							Kind:           HistPut,
							Value:          val,
							InvokeTime:     invoke,
							ReturnTime:     math.MaxInt64,
							UnknownOutcome: true,
						})
					}

				case choice < 9: // 20% Compare-And-Swap
					expVer := lastKnownVer[key]
					val := fmt.Sprintf("cas-w%d-%d", workerID, i)
					item, err := node.ExecuteOrForwardPut(key, val, &expVer)
					ret := time.Since(startTime).Nanoseconds()
					if err == nil {
						lastKnownVer[key] = item.Version
						record(HistoryOp{
							Key:             key,
							Kind:            HistCAS,
							Value:           val,
							ExpectedVersion: expVer,
							OutOK:           true,
							OutVersion:      item.Version,
							InvokeTime:      invoke,
							ReturnTime:      ret,
						})
					} else if errors.Is(err, state.ErrVersionMismatch) {
						record(HistoryOp{
							Key:             key,
							Kind:            HistCAS,
							Value:           val,
							ExpectedVersion: expVer,
							OutOK:           false,
							InvokeTime:      invoke,
							ReturnTime:      ret,
						})
					} else {
						record(HistoryOp{
							Key:             key,
							Kind:            HistCAS,
							Value:           val,
							ExpectedVersion: expVer,
							InvokeTime:      invoke,
							ReturnTime:      math.MaxInt64,
							UnknownOutcome:  true,
						})
					}

				default: // 10% DELETE
					item, err := node.ExecuteOrForwardDelete(key)
					ret := time.Since(startTime).Nanoseconds()
					if err == nil {
						lastKnownVer[key] = 0
						record(HistoryOp{
							Key:        key,
							Kind:       HistDelete,
							OutFound:   true,
							OutVersion: item.Version,
							InvokeTime: invoke,
							ReturnTime: ret,
						})
					} else if errors.Is(err, state.ErrKeyNotFound) {
						lastKnownVer[key] = 0
						record(HistoryOp{
							Key:        key,
							Kind:       HistDelete,
							OutFound:   false,
							InvokeTime: invoke,
							ReturnTime: ret,
						})
					} else {
						record(HistoryOp{
							Key:            key,
							Kind:           HistDelete,
							InvokeTime:     invoke,
							ReturnTime:     math.MaxInt64,
							UnknownOutcome: true,
						})
					}
				}

				time.Sleep(time.Duration(5+rng.Intn(15)) * time.Millisecond)
			}
		}(w)
	}

	workerWg.Wait()
	close(stopCh)
	faultWg.Wait()

	// Heal network and verify we recorded a meaningful number of completed operations
	h.net.Heal()
	h.net.SetLossRate(0)
	h.net.SetDelay(0, 0)
	for id := 1; id <= 5; id++ {
		h.net.Reconnect(id)
	}

	completedCount := 0
	indetCount := 0
	for _, op := range history {
		if op.UnknownOutcome {
			indetCount++
		} else {
			completedCount++
		}
	}

	t.Logf("Recorded %d total operations (%d completed, %d indeterminate) across %d keys under random faults",
		len(history), completedCount, indetCount, len(keys))

	if completedCount < 25 {
		t.Fatalf("expected at least 25 completed operations to validate linearizability, got %d", completedCount)
	}

	ok, reason := CheckKVLinearizability(history)
	if !ok {
		t.Fatalf("LINEARIZABILITY VIOLATION DETECTED: %s", reason)
	}
	t.Logf("PASS: Formal Wing-Gong history checker confirmed strict linearizability across all %d operations!", len(history))
}
