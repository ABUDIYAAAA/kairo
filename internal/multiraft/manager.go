package multiraft

import (
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
)

// NodeConfig configures a Multi-Raft node hosting multiple independent Raft range groups.
type NodeConfig struct {
	NodeID        int
	DataDir       string // Optional root directory; empty uses MemoryStorage per range
	StorageEngine string // "memory" (default) or "lsm"
}

// MultiRaftNode multiplexes multiple independent contiguous key-range Raft groups on a single
// physical node, routing KV operations and cross-range scans via RangeRouter and supporting
// live zero-downtime keyspace splitting (SplitRange).
type MultiRaftNode struct {
	cfg         NodeConfig
	router      *RangeRouter
	mu          sync.RWMutex
	groups      map[uint64]*raft.RaftServer
	nextRangeID atomic.Uint64
}

// NewMultiRaftNode boots a MultiRaftNode with initial Range 1 covering the full keyspace ["", "").
func NewMultiRaftNode(cfg NodeConfig) (*MultiRaftNode, error) {
	if cfg.NodeID <= 0 {
		cfg.NodeID = 1
	}
	m := &MultiRaftNode{
		cfg: cfg,
		router: NewRangeRouter(RangeDescriptor{
			RangeID:  1,
			StartKey: "",
			EndKey:   "",
			Epoch:    1,
			Replicas: []int{cfg.NodeID},
		}),
		groups: make(map[uint64]*raft.RaftServer),
	}
	m.nextRangeID.Store(1)

	srv, err := m.startRangeGroup(1)
	if err != nil {
		return nil, err
	}
	m.groups[1] = srv
	return m, nil
}

func (m *MultiRaftNode) startRangeGroup(rangeID uint64) (*raft.RaftServer, error) {
	var st storage.Storage
	var lsmDir string
	if m.cfg.DataDir != "" {
		rangeDir := filepath.Join(m.cfg.DataDir, fmt.Sprintf("range-%06d", rangeID))
		fs, err := storage.OpenFileStorage(rangeDir)
		if err != nil {
			return nil, err
		}
		st = fs
		if m.cfg.StorageEngine == "lsm" {
			lsmDir = filepath.Join(rangeDir, "lsm")
		}
	} else {
		st = storage.NewMemoryStorage()
	}

	srv, err := raft.NewRaftServer(raft.ServerConfig{
		ID:            m.cfg.NodeID,
		Addr:          "127.0.0.1:0",
		ClientAddr:    "127.0.0.1:0",
		Storage:       st,
		StorageEngine: m.cfg.StorageEngine,
		LSMDir:        lsmDir,
	})
	if err != nil {
		return nil, err
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && srv.Role() != state.Leader {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.Role() != state.Leader {
		srv.Stop()
		return nil, fmt.Errorf("multiraft: range %d failed to elect leader", rangeID)
	}
	return srv, nil
}

// Router returns the active RangeRouter for inspecting shard topology.
func (m *MultiRaftNode) Router() *RangeRouter {
	return m.router
}

func (m *MultiRaftNode) groupForKey(key string) (*raft.RaftServer, RangeDescriptor, error) {
	desc, err := m.router.FindRange(key)
	if err != nil {
		return nil, RangeDescriptor{}, err
	}
	m.mu.RLock()
	srv, ok := m.groups[desc.RangeID]
	m.mu.RUnlock()
	if !ok {
		return nil, RangeDescriptor{}, fmt.Errorf("multiraft: group %d not loaded", desc.RangeID)
	}
	return srv, desc, nil
}

// Put routes a write to the Raft group owning key.
func (m *MultiRaftNode) Put(key, value string) (state.Item, error) {
	srv, _, err := m.groupForKey(key)
	if err != nil {
		return state.Item{}, err
	}
	return srv.Put(key, value)
}

// Get routes a linearizable read to the Raft group owning key.
func (m *MultiRaftNode) Get(key string) (state.Item, error) {
	srv, _, err := m.groupForKey(key)
	if err != nil {
		return state.Item{}, err
	}
	return srv.ExecuteOrForwardLinearizableGet(key)
}

// Delete routes a delete to the Raft group owning key.
func (m *MultiRaftNode) Delete(key string) (state.Item, error) {
	srv, _, err := m.groupForKey(key)
	if err != nil {
		return state.Item{}, err
	}
	return srv.Delete(key)
}

// Range fans out a sorted half-open [StartKey, EndKey) scan across all overlapping Raft range
// groups in ascending keyspace order, respecting Cursor, Limit, KeysOnly, and Filter.
func (m *MultiRaftNode) Range(opts state.RangeOptions) (state.RangeResult, error) {
	start := opts.StartKey
	if opts.Cursor != "" && (start == "" || opts.Cursor >= start) {
		start = opts.Cursor
	}
	descs := m.router.FindRanges(start, opts.EndKey)
	var all []state.RangeEntry
	var maxRev uint64
	more := false

	for _, d := range descs {
		m.mu.RLock()
		srv, ok := m.groups[d.RangeID]
		m.mu.RUnlock()
		if !ok {
			continue
		}

		subStart := opts.StartKey
		if subStart < d.StartKey {
			subStart = d.StartKey
		}
		subEnd := opts.EndKey
		if d.EndKey != "" && (subEnd == "" || d.EndKey < subEnd) {
			subEnd = d.EndKey
		}

		remLimit := 0
		if opts.Limit > 0 {
			remLimit = opts.Limit - len(all)
			if remLimit <= 0 {
				// Probe 1 key to determine if more keys exist in subsequent ranges.
				probe := srv.Range(state.RangeOptions{
					StartKey: subStart,
					EndKey:   subEnd,
					Cursor:   opts.Cursor,
					Limit:    1,
					KeysOnly: true,
					Filter:   opts.Filter,
				})
				if len(probe.Entries) > 0 {
					more = true
					break
				}
				continue
			}
		}

		res := srv.Range(state.RangeOptions{
			StartKey: subStart,
			EndKey:   subEnd,
			Cursor:   opts.Cursor,
			Limit:    remLimit,
			KeysOnly: opts.KeysOnly,
			Filter:   opts.Filter,
		})
		if res.Revision > maxRev {
			maxRev = res.Revision
		}
		all = append(all, res.Entries...)
		if res.More {
			more = true
			break
		}
	}

	var nextCursor string
	if more && len(all) > 0 {
		nextCursor = all[len(all)-1].Key
	}
	return state.RangeResult{
		Entries:    all,
		Revision:   maxRev,
		More:       more,
		NextCursor: nextCursor,
	}, nil
}

// SplitRange performs a live keyspace split of rangeID at splitKey:
//  1. Boots a new independent Raft group for [splitKey, oldEnd).
//  2. Migrates all keys >= splitKey from rangeID into the new group.
//  3. Atomically updates RangeRouter so future reads/writes route to the split groups.
//  4. Cleans up migrated keys from the left group.
func (m *MultiRaftNode) SplitRange(rangeID uint64, splitKey string) (left, right RangeDescriptor, err error) {
	m.mu.RLock()
	leftSrv, ok := m.groups[rangeID]
	m.mu.RUnlock()
	if !ok {
		return RangeDescriptor{}, RangeDescriptor{}, ErrRangeNotFound
	}

	// Validate split bounds before spawning new group.
	var orig RangeDescriptor
	found := false
	for _, d := range m.router.Ranges() {
		if d.RangeID == rangeID {
			orig = d
			found = true
			break
		}
	}
	if !found {
		return RangeDescriptor{}, RangeDescriptor{}, ErrRangeNotFound
	}
	if splitKey == "" || splitKey <= orig.StartKey || (orig.EndKey != "" && splitKey >= orig.EndKey) {
		return RangeDescriptor{}, RangeDescriptor{}, ErrInvalidSplitKey
	}

	newID := m.nextRangeID.Add(1)
	rightSrv, err := m.startRangeGroup(newID)
	if err != nil {
		return RangeDescriptor{}, RangeDescriptor{}, err
	}

	// Copy all keys in [splitKey, orig.EndKey) to the new right Raft group.
	toMove := leftSrv.Range(state.RangeOptions{
		StartKey: splitKey,
		EndKey:   orig.EndKey,
	})
	for _, e := range toMove.Entries {
		if _, err := rightSrv.Put(e.Key, e.Item.Value); err != nil {
			rightSrv.Stop()
			return RangeDescriptor{}, RangeDescriptor{}, fmt.Errorf("multiraft: split migrate key %q failed: %w", e.Key, err)
		}
	}

	// Register right group and atomically update RangeRouter.
	m.mu.Lock()
	m.groups[newID] = rightSrv
	m.mu.Unlock()

	left, right, err = m.router.Split(rangeID, splitKey, newID)
	if err != nil {
		m.mu.Lock()
		delete(m.groups, newID)
		m.mu.Unlock()
		rightSrv.Stop()
		return RangeDescriptor{}, RangeDescriptor{}, err
	}

	// Clean up migrated keys from the left group (no longer routed there).
	for _, e := range toMove.Entries {
		_, _ = leftSrv.Delete(e.Key)
	}

	return left, right, nil
}

// Stop gracefully shuts down all hosted Raft range groups.
func (m *MultiRaftNode) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, srv := range m.groups {
		srv.Stop()
		delete(m.groups, id)
	}
}
