package multiraft

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
)

const rangeCatalogFile = "ranges.json"

type persistedCatalog struct {
	Version     int               `json:"version"`
	NextRangeID uint64            `json:"next_range_id"`
	Ranges      []RangeDescriptor `json:"ranges"`
}

// NodeConfig configures a Multi-Raft node hosting multiple independent Raft range groups.
type NodeConfig struct {
	NodeID        int
	DataDir       string // Optional root directory; empty uses MemoryStorage per range
	StorageEngine string // "memory" (default) or "lsm"
}

// MultiRaftNode multiplexes multiple independent contiguous key-range Raft groups on a single
// physical node, routing KV operations and linearizable cross-range scans via RangeRouter,
// persisting shard topology to ranges.json, and supporting lossless live SplitRange.
type MultiRaftNode struct {
	cfg         NodeConfig
	router      *RangeRouter
	splitMu     sync.RWMutex // RLock for normal ops; Lock during SplitRange to prevent lost concurrent writes
	mu          sync.RWMutex
	groups      map[uint64]*raft.RaftServer
	nextRangeID atomic.Uint64
}

func saveCatalog(dir string, nextID uint64, ranges []RangeDescriptor) error {
	if dir == "" {
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(persistedCatalog{
		Version:     1,
		NextRangeID: nextID,
		Ranges:      ranges,
	}, "", "  ")
	if err != nil {
		return err
	}
	finalPath := filepath.Join(dir, rangeCatalogFile)
	tmpPath := finalPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if d, derr := os.Open(dir); derr == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func loadCatalog(dir string) (persistedCatalog, bool, error) {
	if dir == "" {
		return persistedCatalog{}, false, nil
	}
	raw, err := os.ReadFile(filepath.Join(dir, rangeCatalogFile))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return persistedCatalog{}, false, nil
		}
		return persistedCatalog{}, false, err
	}
	var cat persistedCatalog
	if err := json.Unmarshal(raw, &cat); err != nil {
		return persistedCatalog{}, false, err
	}
	if len(cat.Ranges) == 0 {
		return persistedCatalog{}, false, errors.New("multiraft: empty ranges.json catalog")
	}
	return cat, true, nil
}

// NewMultiRaftNode boots a MultiRaftNode, reloading all persisted range groups from ranges.json
// when present or initializing Range 1 covering ["", "").
func NewMultiRaftNode(cfg NodeConfig) (*MultiRaftNode, error) {
	if cfg.NodeID <= 0 {
		cfg.NodeID = 1
	}

	cat, hasCat, err := loadCatalog(cfg.DataDir)
	if err != nil {
		return nil, err
	}

	var initialRanges []RangeDescriptor
	var nextID uint64 = 1
	if hasCat {
		initialRanges = cat.Ranges
		nextID = cat.NextRangeID
		for _, r := range initialRanges {
			if r.RangeID > nextID {
				nextID = r.RangeID
			}
		}
	} else {
		initialRanges = []RangeDescriptor{{
			RangeID:  1,
			StartKey: "",
			EndKey:   "",
			Epoch:    1,
			Replicas: []int{cfg.NodeID},
		}}
	}

	router := &RangeRouter{ranges: initialRanges}
	m := &MultiRaftNode{
		cfg:    cfg,
		router: router,
		groups: make(map[uint64]*raft.RaftServer, len(initialRanges)),
	}
	m.nextRangeID.Store(nextID)

	for _, desc := range initialRanges {
		srv, err := m.startRangeGroup(desc.RangeID)
		if err != nil {
			m.Stop()
			return nil, err
		}
		m.groups[desc.RangeID] = srv
	}

	if !hasCat && cfg.DataDir != "" {
		if err := saveCatalog(cfg.DataDir, nextID, initialRanges); err != nil {
			m.Stop()
			return nil, err
		}
	}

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
	m.splitMu.RLock()
	defer m.splitMu.RUnlock()

	srv, _, err := m.groupForKey(key)
	if err != nil {
		return state.Item{}, err
	}
	return srv.Put(key, value)
}

// PutWithTTL routes a TTL write to the Raft group owning key.
func (m *MultiRaftNode) PutWithTTL(key, value string, ttlMs int64) (state.Item, error) {
	m.splitMu.RLock()
	defer m.splitMu.RUnlock()

	srv, _, err := m.groupForKey(key)
	if err != nil {
		return state.Item{}, err
	}
	return srv.PutFull("", 0, key, value, nil, ttlMs, 0)
}

// Get routes a linearizable read to the Raft group owning key.
func (m *MultiRaftNode) Get(key string) (state.Item, error) {
	m.splitMu.RLock()
	defer m.splitMu.RUnlock()

	srv, _, err := m.groupForKey(key)
	if err != nil {
		return state.Item{}, err
	}
	return srv.ExecuteOrForwardLinearizableGet(key)
}

// Delete routes a delete to the Raft group owning key.
func (m *MultiRaftNode) Delete(key string) (state.Item, error) {
	m.splitMu.RLock()
	defer m.splitMu.RUnlock()

	srv, _, err := m.groupForKey(key)
	if err != nil {
		return state.Item{}, err
	}
	return srv.Delete(key)
}

// Range fans out a linearizable, sorted half-open [StartKey, EndKey) scan across all overlapping
// Raft range groups in ascending keyspace order, respecting Cursor, Limit, KeysOnly, and Filter.
func (m *MultiRaftNode) Range(opts state.RangeOptions) (state.RangeResult, error) {
	m.splitMu.RLock()
	defer m.splitMu.RUnlock()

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
				probe, err := srv.ExecuteOrForwardLinearizableRange(state.RangeOptions{
					StartKey: subStart,
					EndKey:   subEnd,
					Cursor:   opts.Cursor,
					Limit:    1,
					KeysOnly: true,
					Filter:   opts.Filter,
				})
				if err != nil {
					return state.RangeResult{}, err
				}
				if len(probe.Entries) > 0 {
					more = true
					break
				}
				continue
			}
		}

		res, err := srv.ExecuteOrForwardLinearizableRange(state.RangeOptions{
			StartKey: subStart,
			EndKey:   subEnd,
			Cursor:   opts.Cursor,
			Limit:    remLimit,
			KeysOnly: opts.KeysOnly,
			Filter:   opts.Filter,
		})
		if err != nil {
			return state.RangeResult{}, err
		}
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

// SplitRange performs a lossless, write-serialized live keyspace split of rangeID at splitKey:
//  1. Acquires splitMu.Lock() so zero concurrent writes to [splitKey, oldEnd) can be lost.
//  2. Exports a lossless v2 snapshot of [splitKey, oldEnd) preserving Version, ModRevision,
//     ExpiresAt, LeaseID, and active leases.
//  3. Boots a new Raft group for [splitKey, oldEnd), imports & snapshots the exported state.
//  4. Atomically updates RangeRouter and persists ranges.json before cleaning up migrated keys
//     from the left group.
func (m *MultiRaftNode) SplitRange(rangeID uint64, splitKey string) (left, right RangeDescriptor, err error) {
	m.splitMu.Lock()
	defer m.splitMu.Unlock()

	m.mu.RLock()
	leftSrv, ok := m.groups[rangeID]
	m.mu.RUnlock()
	if !ok {
		return RangeDescriptor{}, RangeDescriptor{}, ErrRangeNotFound
	}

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

	// Export lossless snapshot of [splitKey, orig.EndKey) preserving Version/ModRevision/ExpiresAt/LeaseID.
	snapBytes := leftSrv.ExportRangeSnapshot(splitKey, orig.EndKey)
	toDelete := leftSrv.Range(state.RangeOptions{
		StartKey: splitKey,
		EndKey:   orig.EndKey,
		KeysOnly: true,
	})
	if err := rightSrv.ImportRangeSnapshot(snapBytes); err != nil {
		rightSrv.Stop()
		return RangeDescriptor{}, RangeDescriptor{}, fmt.Errorf("multiraft: split import snapshot failed: %w", err)
	}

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

	// Persist updated range catalog to ranges.json BEFORE removing migrated keys from leftSrv.
	if err := saveCatalog(m.cfg.DataDir, m.nextRangeID.Load(), m.router.Ranges()); err != nil {
		return RangeDescriptor{}, RangeDescriptor{}, fmt.Errorf("multiraft: failed to persist ranges.json: %w", err)
	}

	for _, e := range toDelete.Entries {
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
