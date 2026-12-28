package multiraft

import (
	"errors"
	"fmt"
	"sort"
	"sync"
)

var (
	// ErrRangeNotFound indicates no RangeDescriptor covers the requested key or range ID.
	ErrRangeNotFound = errors.New("multiraft: range not found")

	// ErrInvalidSplitKey indicates splitKey does not lie strictly inside the target range's [StartKey, EndKey).
	ErrInvalidSplitKey = errors.New("multiraft: split key outside range bounds")
)

// RangeDescriptor describes a contiguous half-open keyspace shard [StartKey, EndKey)
// replicated by an independent Raft consensus group. Empty EndKey means unbounded (+∞).
type RangeDescriptor struct {
	RangeID  uint64 `json:"range_id"`
	StartKey string `json:"start_key"`
	EndKey   string `json:"end_key"` // Exclusive upper bound; "" means unbounded.
	Epoch    uint64 `json:"epoch"`   // Monotonically incremented on every split or membership change.
	Replicas []int  `json:"replicas"`
}

// Contains returns true if key lies within half-open [StartKey, EndKey).
func (d RangeDescriptor) Contains(key string) bool {
	if key < d.StartKey {
		return false
	}
	if d.EndKey != "" && key >= d.EndKey {
		return false
	}
	return true
}

// Overlaps returns true if [StartKey, EndKey) overlaps half-open [start, end).
func (d RangeDescriptor) Overlaps(start, end string) bool {
	if end != "" && d.StartKey >= end {
		return false
	}
	if d.EndKey != "" && start >= d.EndKey {
		return false
	}
	return true
}

// RangeRouter maintains a sorted, lock-protected keyspace routing table mapping keys and
// key ranges to their owning Raft groups in O(log R) time.
type RangeRouter struct {
	mu     sync.RWMutex
	ranges []RangeDescriptor // sorted by StartKey ASC, non-overlapping, contiguous
}

// NewRangeRouter initializes a RangeRouter with a single global range [ "", "" ).
func NewRangeRouter(initial RangeDescriptor) *RangeRouter {
	if initial.Epoch == 0 {
		initial.Epoch = 1
	}
	return &RangeRouter{
		ranges: []RangeDescriptor{initial},
	}
}

// Ranges returns a snapshot copy of all active RangeDescriptors in sorted StartKey order.
func (rr *RangeRouter) Ranges() []RangeDescriptor {
	rr.mu.RLock()
	defer rr.mu.RUnlock()
	out := make([]RangeDescriptor, len(rr.ranges))
	copy(out, rr.ranges)
	return out
}

// FindRange locates the single RangeDescriptor owning key in O(log R) time.
func (rr *RangeRouter) FindRange(key string) (RangeDescriptor, error) {
	rr.mu.RLock()
	defer rr.mu.RUnlock()

	idx := sort.Search(len(rr.ranges), func(i int) bool {
		return rr.ranges[i].StartKey > key
	}) - 1
	if idx < 0 || idx >= len(rr.ranges) {
		return RangeDescriptor{}, ErrRangeNotFound
	}
	d := rr.ranges[idx]
	if !d.Contains(key) {
		return RangeDescriptor{}, ErrRangeNotFound
	}
	return d, nil
}

// FindRanges returns all RangeDescriptors overlapping half-open [startKey, endKey) in sorted order.
func (rr *RangeRouter) FindRanges(startKey, endKey string) []RangeDescriptor {
	rr.mu.RLock()
	defer rr.mu.RUnlock()

	startIdx := 0
	if startKey != "" {
		idx := sort.Search(len(rr.ranges), func(i int) bool {
			return rr.ranges[i].StartKey > startKey
		}) - 1
		if idx > 0 {
			startIdx = idx
		}
	}

	var out []RangeDescriptor
	for i := startIdx; i < len(rr.ranges); i++ {
		d := rr.ranges[i]
		if endKey != "" && d.StartKey >= endKey {
			break
		}
		if d.Overlaps(startKey, endKey) {
			out = append(out, d)
		}
	}
	return out
}

// Split atomically splits rangeID at splitKey into:
//   - left:  [old.StartKey, splitKey) with RangeID = rangeID, Epoch = old.Epoch + 1
//   - right: [splitKey, old.EndKey)   with RangeID = newRangeID, Epoch = 1
func (rr *RangeRouter) Split(rangeID uint64, splitKey string, newRangeID uint64) (left, right RangeDescriptor, err error) {
	if splitKey == "" {
		return RangeDescriptor{}, RangeDescriptor{}, fmt.Errorf("%w: empty split key", ErrInvalidSplitKey)
	}
	rr.mu.Lock()
	defer rr.mu.Unlock()

	idx := -1
	for i, d := range rr.ranges {
		if d.RangeID == rangeID {
			idx = i
			break
		}
	}
	if idx < 0 {
		return RangeDescriptor{}, RangeDescriptor{}, ErrRangeNotFound
	}
	orig := rr.ranges[idx]
	if splitKey <= orig.StartKey || (orig.EndKey != "" && splitKey >= orig.EndKey) {
		return RangeDescriptor{}, RangeDescriptor{}, fmt.Errorf("%w: %q not strictly inside [%q, %q)", ErrInvalidSplitKey, splitKey, orig.StartKey, orig.EndKey)
	}

	left = RangeDescriptor{
		RangeID:  orig.RangeID,
		StartKey: orig.StartKey,
		EndKey:   splitKey,
		Epoch:    orig.Epoch + 1,
		Replicas: append([]int(nil), orig.Replicas...),
	}
	right = RangeDescriptor{
		RangeID:  newRangeID,
		StartKey: splitKey,
		EndKey:   orig.EndKey,
		Epoch:    1,
		Replicas: append([]int(nil), orig.Replicas...),
	}

	next := make([]RangeDescriptor, 0, len(rr.ranges)+1)
	next = append(next, rr.ranges[:idx]...)
	next = append(next, left, right)
	next = append(next, rr.ranges[idx+1:]...)
	rr.ranges = next
	return left, right, nil
}
