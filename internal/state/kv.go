package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/lsm"
)

var (
	bootWallMs = time.Now().UnixMilli()
	bootMono   = time.Now()
)

// MonotonicNowMs returns the current Unix timestamp in milliseconds derived from the OS
// monotonic clock anchored at process start, preventing NTP wall-clock jumps from causing
// premature mass-expiration or immortal TTL keys.
func MonotonicNowMs() int64 {
	return bootWallMs + time.Since(bootMono).Milliseconds()
}

var (
	// ErrKeyNotFound indicates the requested key does not exist in the store.
	ErrKeyNotFound = errors.New("key not found")

	// ErrInvalidCommand indicates the command payload could not be parsed.
	ErrInvalidCommand = errors.New("invalid command format")

	// ErrVersionMismatch indicates that a conditional mutation was rejected because
	// the key's current version does not match the expected version.
	ErrVersionMismatch = errors.New("version mismatch")

	// ErrMemoryLimitExceeded indicates that a write mutation was rejected because
	// the key-value store reached its configured memory capacity limit.
	ErrMemoryLimitExceeded = errors.New("memory limit exceeded")

	// ErrUnsupportedSnapshotFormat indicates a snapshot payload does not match the v2 binary format.
	ErrUnsupportedSnapshotFormat = errors.New("unsupported or legacy snapshot format")

	// ErrLeaseNotFound indicates the referenced distributed lease does not exist or has expired.
	ErrLeaseNotFound = errors.New("lease not found")

	// ErrLeaseForbidden indicates the caller does not own the referenced distributed lease.
	ErrLeaseForbidden = errors.New("lease owned by another user")
)

const (
	numShards         = 64
	maxClientSessions = 10000
)

// EvictionPolicy defines how the state machine behaves when maxMemoryBytes is reached.
type EvictionPolicy string

const (
	// EvictionPolicyReject rejects mutations when the memory limit is reached (returns ErrMemoryLimitExceeded).
	EvictionPolicyReject EvictionPolicy = "reject"

	// EvictionPolicyLRU evicts the key with the lowest ModRevision (oldest modified) to free space.
	EvictionPolicyLRU EvictionPolicy = "lru"
)

// ItemOverheadBytes represents estimated metadata and map entry overhead per key-value record.
const ItemOverheadBytes int64 = 64

// itemSize calculates the tracked in-memory footprint of a key-value record.
func itemSize(key, val string) int64 {
	return int64(len(key)+len(val)) + ItemOverheadBytes
}

// ParseBytes parses human-readable byte sizes (e.g. "512MB", "1GB", "64KB", "1048576").
func ParseBytes(s string) (int64, error) {
	s = strings.TrimSpace(strings.ToUpper(s))
	if s == "" || s == "0" {
		return 0, nil
	}

	units := []struct {
		suffix string
		mult   int64
	}{
		{"GB", 1024 * 1024 * 1024},
		{"G", 1024 * 1024 * 1024},
		{"MB", 1024 * 1024},
		{"M", 1024 * 1024},
		{"KB", 1024},
		{"K", 1024},
		{"B", 1},
	}

	var multiplier int64 = 1
	numStr := s
	for _, u := range units {
		if strings.HasSuffix(s, u.suffix) {
			multiplier = u.mult
			numStr = strings.TrimSuffix(s, u.suffix)
			break
		}
	}

	intVal, err := strconv.ParseInt(strings.TrimSpace(numStr), 10, 64)
	if err != nil || intVal < 0 {
		return 0, fmt.Errorf("invalid byte size %q", s)
	}
	return intVal * multiplier, nil
}

// Item represents a stored value with versioning and optional TTL/Lease metadata.
type Item struct {
	Value       string `json:"value"`
	Version     uint64 `json:"version"`              // Per-key mutation count (1 on creation, increments on each Put)
	ModRevision uint64 `json:"mod_revision"`         // Global monotonic state machine revision at mutation time
	ExpiresAt   int64  `json:"expires_at,omitempty"` // Optional Unix ms expiration timestamp (0 = never expires)
	LeaseID     uint64 `json:"lease_id,omitempty"`   // Optional attached distributed lease ID (0 = none)
}

// LeaseInfo describes an active distributed lease.
type LeaseInfo struct {
	ID        uint64 `json:"lease_id"`
	TTLMs     int64  `json:"ttl_ms"`
	ExpiresAt int64  `json:"expires_at"`
	Owner     string `json:"owner,omitempty"`
}

type leaseRecord struct {
	info LeaseInfo
	keys map[string]struct{}
}

// ClientResult stores the result of the last command executed by a client,
// enforcing Raft §8 linearizability deduplication against retried RPCs.
type ClientResult struct {
	SequenceNum uint64     `json:"sequence_num"`
	Item        Item       `json:"item"`
	TxnResult   *TxnResult `json:"txn_result,omitempty"`
}

// OpType represents the operation type of a state machine command.
type OpType string

const (
	OpPut            OpType = "PUT"
	OpGet            OpType = "GET"
	OpDelete         OpType = "DELETE"
	OpBatch          OpType = "BATCH"
	OpTxn            OpType = "TXN"
	OpLeaseGrant     OpType = "LEASE_GRANT"
	OpLeaseKeepAlive OpType = "LEASE_KEEPALIVE"
	OpLeaseRevoke    OpType = "LEASE_REVOKE"
	OpExpireKeys         OpType = "EXPIRE_KEYS"
	OpAuthSync           OpType = "AUTH_SYNC"
	OpAuthUpsertUser     OpType = "AUTH_UPSERT_USER"
	OpAuthDeleteUser     OpType = "AUTH_DELETE_USER"
	OpAuthRotatePassword OpType = "AUTH_ROTATE_PASSWORD"
)

// Command represents a state machine operation encoded into Raft log entries.
type Command struct {
	Op              OpType      `json:"op"`
	Key             string      `json:"key,omitempty"`
	Value           string      `json:"value,omitempty"`
	ClientID        string      `json:"client_id,omitempty"`
	SequenceNum     uint64      `json:"sequence_num,omitempty"`
	ExpectedVersion *uint64     `json:"expected_version,omitempty"`
	ExpiresAt       int64       `json:"expires_at,omitempty"`
	LeaseID         uint64      `json:"lease_id,omitempty"`
	TTLMs           int64       `json:"ttl_ms,omitempty"`
	BatchOps        []Command   `json:"batch_ops,omitempty"`
	Txn             *TxnCommand `json:"txn,omitempty"`
	ExpireKeys      []string    `json:"expire_keys,omitempty"`
}

// SnapshotKVEntry stores a single key-value entry in deterministic LRU order.
type SnapshotKVEntry struct {
	Key  string
	Item Item
}

// SnapshotSessionEntry stores a single Raft §8 client session in deterministic LRU order.
type SnapshotSessionEntry struct {
	ClientID string
	Result   ClientResult
}

// SnapshotState captures the full point-in-time state for log compaction,
// preserving exact LRU eviction order, client session order, and active leases.
type SnapshotState struct {
	Entries      []SnapshotKVEntry
	Revision     uint64
	SessionOrder []SnapshotSessionEntry
	Leases       []LeaseInfo
	NextLeaseID  uint64
	AuthData     []byte
}

type kvShard struct {
	mu   sync.RWMutex
	data map[string]Item
	_    [40]byte // cache-line padding to prevent false sharing
}

type lruNode struct {
	key  string
	prev *lruNode
	next *lruNode
}

type sessionEntry struct {
	clientID string
	result   ClientResult
	prev     *sessionEntry
	next     *sessionEntry
}

// KVStore is a 64-shard, thread-safe, linearizable in-memory key-value state machine
// with O(1) LRU eviction and bounded Raft §8 client session deduplication.
type KVStore struct {
	shards [numShards]kvShard

	// writeMu serializes state mutations (Lock) while allowing concurrent point-in-time ScanPrefix (RLock)
	// without blocking concurrent single-key Get() reads on shards.
	writeMu sync.RWMutex

	// Global revision: increments monotonically on every write mutation
	revision atomic.Uint64

	// Bounded Raft §8 deduplication table: ClientID -> last executed ClientResult (max 10k LRU)
	clientSessions map[string]*sessionEntry
	sessHead       *sessionEntry // oldest
	sessTail       *sessionEntry // newest

	// O(1) intrusive doubly-linked list for deterministic ModRevision-order LRU eviction
	lruMap  map[string]*lruNode
	lruHead *lruNode // oldest modified
	lruTail *lruNode // newest modified

	// Compressed radix tree key index for O(len(prefix) + K) ScanPrefix
	indexMu  sync.RWMutex
	keyIndex *radixTree[struct{}]

	// Distributed leases and standalone per-key TTL tracking (guarded by writeMu)
	leases      map[uint64]*leaseRecord
	ttlKeys     map[string]int64 // key -> ExpiresAt (Unix ms)
	nextLeaseID uint64           // Raft-applied monotonic lease ID counter (persisted in snapshots)

	// Replicated auth state (stored outside user KV shards so password hashes never leak via KV APIs)
	authUsers       map[string]AuthUserRecord
	authPrimaryUser string
	authData        []byte
	onAuthSync      func([]byte)

	// MVCC revision history (either disk-backed zero-dependency LSM or in-memory log)
	lsmDB        *lsm.DB
	mvccMem      map[string][]lsm.Record
	compactedRev uint64

	// Real-time key/prefix subscription dispatcher
	hubMu sync.RWMutex
	hub   *WatcherHub

	// Memory limits and eviction policy (all atomic for lock-free MemoryStats)
	maxMemoryBytes  atomic.Int64
	usedMemoryBytes atomic.Int64
	evictionPolicy  atomic.Int32 // 0 = EvictionPolicyReject, 1 = EvictionPolicyLRU
}

const (
	evictPolicyCodeReject int32 = 0
	evictPolicyCodeLRU    int32 = 1
)

func (s *KVStore) getEvictionPolicy() EvictionPolicy {
	if s.evictionPolicy.Load() == evictPolicyCodeLRU {
		return EvictionPolicyLRU
	}
	return EvictionPolicyReject
}

func shardIndex(key string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return h & (numShards - 1)
}

// NewKVStore creates an initialized 64-shard in-memory KV store state machine.
func NewKVStore() *KVStore {
	s := &KVStore{
		clientSessions: make(map[string]*sessionEntry),
		lruMap:         make(map[string]*lruNode),
		keyIndex:       newRadixTree[struct{}](),
		leases:         make(map[uint64]*leaseRecord),
		ttlKeys:        make(map[string]int64),
		hub:            NewWatcherHub(DefaultWatcherHistoryCapacity),
	}
	s.evictionPolicy.Store(evictPolicyCodeReject)
	for i := range s.shards {
		s.shards[i].data = make(map[string]Item)
	}
	return s
}

// Close shuts down background resources owned by the KVStore (WatcherHub and optional LSM DB).
func (s *KVStore) Close() {
	if hub := s.getHub(); hub != nil {
		hub.Close()
	}
	s.writeMu.Lock()
	db := s.lsmDB
	s.lsmDB = nil
	s.writeMu.Unlock()
	if db != nil {
		_ = db.Close()
	}
}

// SetMemoryLimit configures the maximum memory allowance in bytes and the eviction policy.
// If maxBytes is 0, memory capacity is unlimited.
func (s *KVStore) SetMemoryLimit(maxBytes int64, policy EvictionPolicy) {
	s.maxMemoryBytes.Store(maxBytes)
	if policy == EvictionPolicyLRU {
		s.evictionPolicy.Store(evictPolicyCodeLRU)
	} else {
		s.evictionPolicy.Store(evictPolicyCodeReject)
	}
}

// MemoryStats returns the current tracked memory footprint, configured maximum, and eviction policy
// completely lock-free (never contends with writeMu).
func (s *KVStore) MemoryStats() (usedBytes int64, maxBytes int64, policy EvictionPolicy) {
	return s.usedMemoryBytes.Load(), s.maxMemoryBytes.Load(), s.getEvictionPolicy()
}

// SetWatcherHub configures a custom WatcherHub, closing any previously attached hub.
func (s *KVStore) SetWatcherHub(hub *WatcherHub) {
	s.hubMu.Lock()
	old := s.hub
	s.hub = hub
	s.hubMu.Unlock()
	if old != nil && old != hub {
		old.Close()
	}
	if hub != nil {
		if rev := s.revision.Load(); rev > 0 {
			hub.SetCurrentRevision(rev)
		}
	}
}

// WatcherHub returns the active WatcherHub attached to the state machine.
func (s *KVStore) WatcherHub() *WatcherHub {
	s.hubMu.RLock()
	h := s.hub
	s.hubMu.RUnlock()
	return h
}

func (s *KVStore) getHub() *WatcherHub {
	s.hubMu.RLock()
	h := s.hub
	s.hubMu.RUnlock()
	return h
}

// Get retrieves the current value and version metadata for a key (shard-local RLock only).
// Keys whose ExpiresAt has already passed are filtered out immediately on read.
func (s *KVStore) Get(key string) (Item, error) {
	sh := &s.shards[shardIndex(key)]
	sh.mu.RLock()
	item, exists := sh.data[key]
	sh.mu.RUnlock()
	if !exists {
		return Item{}, ErrKeyNotFound
	}
	if item.ExpiresAt > 0 && item.ExpiresAt <= MonotonicNowMs() {
		return Item{}, ErrKeyNotFound
	}
	return item, nil
}

// RangeEntry represents a single key-value pair returned by an ordered Range scan.
type RangeEntry struct {
	Key  string
	Item Item
}

// RangeOptions configures a sorted, half-open [StartKey, EndKey) range query.
type RangeOptions struct {
	StartKey string
	EndKey   string            // Exclusive upper bound; empty string means unbounded.
	Cursor   string            // Optional exclusive resume key (returns keys strictly > Cursor).
	Limit    int               // Max entries to return (<= 0 means unlimited).
	KeysOnly bool              // When true, omits Item.Value from returned entries.
	Filter   func(string) bool // Optional ACL predicate evaluated before limit/more/next_cursor.
	Rev      uint64            // Optional pinned MVCC revision (0 = latest live state).
}

// RangeResult holds the ordered entries and pagination metadata for a Range query.
type RangeResult struct {
	Entries    []RangeEntry
	Revision   uint64
	More       bool
	NextCursor string
}

// PrefixEnd returns the exclusive upper bound key for scanning all keys with prefix
// using half-open [prefix, PrefixEnd(prefix)) range semantics.
// Returns "" if prefix is empty or consists solely of 0xFF bytes (unbounded).
func PrefixEnd(prefix string) string {
	if prefix == "" {
		return ""
	}
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xFF {
			b[i]++
			return string(b[:i+1])
		}
	}
	return ""
}

// Range returns an atomic, point-in-time, lexicographically sorted slice of entries in
// [StartKey, EndKey) with optional Cursor pagination, Limit, and KeysOnly.
func (s *KVStore) Range(opts RangeOptions) RangeResult {
	s.writeMu.RLock()
	defer s.writeMu.RUnlock()

	rev := s.revision.Load()
	start := opts.StartKey
	if opts.Cursor != "" && (start == "" || opts.Cursor >= start) {
		start = opts.Cursor
	}
	if opts.EndKey != "" && start >= opts.EndKey {
		return RangeResult{Revision: rev}
	}

	var entries []RangeEntry
	if opts.Limit > 0 {
		entries = make([]RangeEntry, 0, min(opts.Limit, 256))
	}
	more := false

	nowMs := MonotonicNowMs()
	s.indexMu.RLock()
	s.keyIndex.WalkRange(start, opts.EndKey, func(k string, _ struct{}) bool {
		if opts.Cursor != "" && k <= opts.Cursor {
			return true
		}
		if opts.Filter != nil && !opts.Filter(k) {
			return true
		}
		sh := &s.shards[shardIndex(k)]
		sh.mu.RLock()
		item, ok := sh.data[k]
		sh.mu.RUnlock()
		if !ok || (item.ExpiresAt > 0 && item.ExpiresAt <= nowMs) {
			return true
		}
		if opts.Limit > 0 && len(entries) >= opts.Limit {
			more = true
			return false
		}
		if opts.KeysOnly {
			item.Value = ""
		}
		entries = append(entries, RangeEntry{Key: k, Item: item})
		return true
	})
	s.indexMu.RUnlock()

	var nextCursor string
	if more && len(entries) > 0 {
		nextCursor = entries[len(entries)-1].Key
	}

	return RangeResult{
		Entries:    entries,
		Revision:   rev,
		More:       more,
		NextCursor: nextCursor,
	}
}

// ScanPrefix returns an atomic, point-in-time snapshot of all items whose key starts with prefix
// in O(len(prefix) + K) time using writeMu.RLock() and the compressed radix tree index.
func (s *KVStore) ScanPrefix(prefix string) map[string]Item {
	items, _ := s.ScanPrefixWithRevision(prefix)
	return items
}

// ScanPrefixWithRevision returns an atomic, point-in-time (items, revision) snapshot for prefix.
func (s *KVStore) ScanPrefixWithRevision(prefix string) (map[string]Item, uint64) {
	s.writeMu.RLock()
	defer s.writeMu.RUnlock()

	rev := s.revision.Load()
	nowMs := MonotonicNowMs()
	results := make(map[string]Item)
	s.indexMu.RLock()
	s.keyIndex.WalkPrefix(prefix, func(k string, _ struct{}) bool {
		sh := &s.shards[shardIndex(k)]
		sh.mu.RLock()
		if item, ok := sh.data[k]; ok && (item.ExpiresAt == 0 || item.ExpiresAt > nowMs) {
			results[k] = item
		}
		sh.mu.RUnlock()
		return true
	})
	s.indexMu.RUnlock()
	return results, rev
}

func (s *KVStore) lruTouchLocked(key string) {
	if node, ok := s.lruMap[key]; ok {
		if node == s.lruTail {
			return
		}
		s.lruRemoveNodeLocked(node)
		s.lruAppendTailLocked(node)
		return
	}
	node := &lruNode{key: key}
	s.lruMap[key] = node
	s.lruAppendTailLocked(node)
}

func (s *KVStore) lruDeleteLocked(key string) {
	if node, ok := s.lruMap[key]; ok {
		s.lruRemoveNodeLocked(node)
		delete(s.lruMap, key)
	}
}

func (s *KVStore) lruRemoveNodeLocked(node *lruNode) {
	if node.prev != nil {
		node.prev.next = node.next
	} else {
		s.lruHead = node.next
	}
	if node.next != nil {
		node.next.prev = node.prev
	} else {
		s.lruTail = node.prev
	}
	node.prev = nil
	node.next = nil
}

func (s *KVStore) lruAppendTailLocked(node *lruNode) {
	node.prev = s.lruTail
	node.next = nil
	if s.lruTail != nil {
		s.lruTail.next = node
	} else {
		s.lruHead = node
	}
	s.lruTail = node
}

func (s *KVStore) recordSessionLocked(clientID string, res ClientResult) {
	if entry, ok := s.clientSessions[clientID]; ok {
		entry.result = res
		if entry != s.sessTail {
			s.removeSessionNodeLocked(entry)
			s.appendSessionTailLocked(entry)
		}
		return
	}

	if len(s.clientSessions) >= maxClientSessions && s.sessHead != nil {
		oldest := s.sessHead
		s.removeSessionNodeLocked(oldest)
		delete(s.clientSessions, oldest.clientID)
	}

	entry := &sessionEntry{clientID: clientID, result: res}
	s.clientSessions[clientID] = entry
	s.appendSessionTailLocked(entry)
}

func (s *KVStore) removeSessionNodeLocked(e *sessionEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		s.sessHead = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		s.sessTail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (s *KVStore) appendSessionTailLocked(e *sessionEntry) {
	e.prev = s.sessTail
	e.next = nil
	if s.sessTail != nil {
		s.sessTail.next = e
	} else {
		s.sessHead = e
	}
	s.sessTail = e
}

// Put updates or creates a key-value pair, incrementing its per-key version
// and the global state machine revision.
func (s *KVStore) Put(key, value string) Item {
	s.writeMu.Lock()
	item, _ := s.putLocked(key, value)
	s.writeMu.Unlock()
	return item
}

func (s *KVStore) putLocked(key, value string) (Item, error) {
	return s.putWithExpiryLocked(key, value, 0, 0)
}

func (s *KVStore) putWithExpiryLocked(key, value string, expiresAt int64, leaseID uint64) (Item, error) {
	if leaseID != 0 {
		if _, ok := s.leases[leaseID]; !ok {
			return Item{}, ErrLeaseNotFound
		}
	}

	sh := &s.shards[shardIndex(key)]
	sh.mu.RLock()
	existing, exists := sh.data[key]
	sh.mu.RUnlock()

	var oldSize int64
	if exists {
		oldSize = itemSize(key, existing.Value)
	}
	newSize := itemSize(key, value)
	delta := newSize - oldSize

	maxMem := s.maxMemoryBytes.Load()
	hub := s.getHub()

	if maxMem > 0 && s.usedMemoryBytes.Load()+delta > maxMem {
		pol := s.getEvictionPolicy()
		if pol == EvictionPolicyReject || pol == "" {
			return Item{}, ErrMemoryLimitExceeded
		}

		if pol == EvictionPolicyLRU {
			// O(1) eviction from intrusive doubly-linked list head (lowest ModRevision)
			for s.usedMemoryBytes.Load()+delta > maxMem {
				victim := s.lruHead
				for victim != nil && victim.key == key {
					victim = victim.next
				}
				if victim == nil {
					return Item{}, ErrMemoryLimitExceeded
				}
				victimKey := victim.key
				s.lruRemoveNodeLocked(victim)
				delete(s.lruMap, victimKey)

				vShard := &s.shards[shardIndex(victimKey)]
				vShard.mu.Lock()
				evicted := vShard.data[victimKey]
				delete(vShard.data, victimKey)
				vShard.mu.Unlock()

				s.indexMu.Lock()
				s.keyIndex.Delete(victimKey)
				s.indexMu.Unlock()

				delete(s.ttlKeys, victimKey)
				if evicted.LeaseID != 0 {
					if lr, ok := s.leases[evicted.LeaseID]; ok {
						delete(lr.keys, victimKey)
					}
				}

				s.usedMemoryBytes.Add(-itemSize(victimKey, evicted.Value))
				evictRev := s.revision.Add(1)
				_ = s.recordMVCCLocked(lsm.Record{
					Key:         victimKey,
					Version:     evicted.Version + 1,
					ModRevision: evictRev,
					Tombstone:   true,
				})

				if hub != nil {
					hub.Publish(WatchEvent{
						Type:        EventDelete,
						Key:         victimKey,
						Version:     evicted.Version + 1,
						ModRevision: evictRev,
						PrevValue:   evicted.Value,
					})
				}
			}
		}
	}

	newRev := s.revision.Add(1)
	s.usedMemoryBytes.Add(delta)

	var newVersion uint64 = 1
	var prevVal string
	if exists {
		newVersion = existing.Version + 1
		prevVal = existing.Value
	}

	item := Item{
		Value:       value,
		Version:     newVersion,
		ModRevision: newRev,
		ExpiresAt:   expiresAt,
		LeaseID:     leaseID,
	}

	// Detach from any previous lease if overwriting
	if exists && existing.LeaseID != 0 && existing.LeaseID != leaseID {
		if oldLease, ok := s.leases[existing.LeaseID]; ok {
			delete(oldLease.keys, key)
		}
	}
	if leaseID != 0 {
		if lr, ok := s.leases[leaseID]; ok {
			lr.keys[key] = struct{}{}
		}
	}
	if expiresAt > 0 {
		s.ttlKeys[key] = expiresAt
	} else {
		delete(s.ttlKeys, key)
	}

	sh.mu.Lock()
	sh.data[key] = item
	sh.mu.Unlock()

	if !exists {
		s.indexMu.Lock()
		s.keyIndex.Insert(key, struct{}{})
		s.indexMu.Unlock()
	}

	// Only maintain LRU list nodes if memory limit / LRU eviction could be used, or always in O(1)
	s.lruTouchLocked(key)
	s.recordMVCCLocked(lsm.Record{
		Key:         key,
		Value:       value,
		Version:     newVersion,
		ModRevision: newRev,
		ExpiresAt:   expiresAt,
		LeaseID:     leaseID,
	})

	if hub != nil {
		hub.Publish(WatchEvent{
			Type:        EventPut,
			Key:         key,
			Value:       value,
			Version:     newVersion,
			ModRevision: newRev,
			PrevValue:   prevVal,
		})
	}

	return item, nil
}

// PutWithClient executes a Put with Raft §8 client deduplication.
func (s *KVStore) PutWithClient(clientID string, seqNum uint64, key, value string) Item {
	item, _ := s.PutWithClientAndVersion(clientID, seqNum, key, value, nil)
	return item
}

// PutWithClientAndVersion executes a Put with Raft §8 client deduplication and optional atomic CAS.
func (s *KVStore) PutWithClientAndVersion(clientID string, seqNum uint64, key, value string, expectedVersion *uint64) (Item, error) {
	return s.PutFull(clientID, seqNum, key, value, expectedVersion, 0, 0)
}

// PutFull executes a Put with optional client deduplication, CAS, standalone TTL (expiresAt), and distributed leaseID.
func (s *KVStore) PutFull(clientID string, seqNum uint64, key, value string, expectedVersion *uint64, expiresAt int64, leaseID uint64) (Item, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if clientID != "" {
		if session, ok := s.clientSessions[clientID]; ok && session.result.SequenceNum >= seqNum {
			return session.result.Item, nil
		}
	}

	if expectedVersion != nil {
		sh := &s.shards[shardIndex(key)]
		sh.mu.RLock()
		existing, exists := sh.data[key]
		sh.mu.RUnlock()
		if *expectedVersion == 0 {
			if exists {
				return Item{}, ErrVersionMismatch
			}
		} else {
			if !exists || existing.Version != *expectedVersion {
				return Item{}, ErrVersionMismatch
			}
		}
	}

	item, err := s.putWithExpiryLocked(key, value, expiresAt, leaseID)
	if err != nil {
		return Item{}, err
	}

	if clientID != "" {
		s.recordSessionLocked(clientID, ClientResult{
			SequenceNum: seqNum,
			Item:        item,
		})
	}

	return item, nil
}

// GrantLease deterministically registers a distributed lease in the state machine.
// When id == 0, allocates the next Raft-replicated monotonic lease ID from s.nextLeaseID.
func (s *KVStore) GrantLease(id uint64, ttlMs, expiresAt int64, owner ...string) (LeaseInfo, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if id == 0 {
		s.nextLeaseID++
		id = s.nextLeaseID
	} else if id > s.nextLeaseID {
		s.nextLeaseID = id
	}

	var ownerName string
	if len(owner) > 0 {
		ownerName = owner[0]
	}

	info := LeaseInfo{ID: id, TTLMs: ttlMs, ExpiresAt: expiresAt, Owner: ownerName}
	s.leases[id] = &leaseRecord{
		info: info,
		keys: make(map[string]struct{}),
	}
	return info, nil
}

// KeepAliveLease refreshes an active lease's expiration timestamp.
// If callerOwner is non-empty, verifies the caller owns the lease (returns ErrLeaseForbidden otherwise).
func (s *KVStore) KeepAliveLease(id uint64, newExpiresAt int64, callerOwner ...string) (LeaseInfo, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	lr, ok := s.leases[id]
	if !ok {
		return LeaseInfo{}, ErrLeaseNotFound
	}
	if len(callerOwner) > 0 && callerOwner[0] != "" && lr.info.Owner != callerOwner[0] {
		return LeaseInfo{}, ErrLeaseForbidden
	}
	lr.info.ExpiresAt = newExpiresAt
	return lr.info, nil
}

// RevokeLease removes a lease and deterministically deletes all attached keys in sorted order.
// If callerOwner is non-empty, verifies the caller owns the lease (returns ErrLeaseForbidden otherwise).
func (s *KVStore) RevokeLease(id uint64, callerOwner ...string) (int, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	lr, ok := s.leases[id]
	if !ok {
		return 0, ErrLeaseNotFound
	}
	if len(callerOwner) > 0 && callerOwner[0] != "" && lr.info.Owner != callerOwner[0] {
		return 0, ErrLeaseForbidden
	}
	delete(s.leases, id)

	keys := make([]string, 0, len(lr.keys))
	for k := range lr.keys {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	deleted := 0
	for _, k := range keys {
		if _, err := s.deleteLocked(k); err == nil {
			deleted++
		}
	}
	return deleted, nil
}

// LeaseTTL returns the LeaseInfo for leaseID if active.
func (s *KVStore) LeaseTTL(id uint64) (LeaseInfo, bool) {
	s.writeMu.RLock()
	defer s.writeMu.RUnlock()
	lr, ok := s.leases[id]
	if !ok {
		return LeaseInfo{}, false
	}
	return lr.info, true
}

// SetAuthSyncHook registers a callback invoked whenever Raft applies OpAuthSync or restores a snapshot with AuthData.
func (s *KVStore) SetAuthSyncHook(fn func([]byte)) {
	s.writeMu.Lock()
	s.onAuthSync = fn
	existing := append([]byte(nil), s.authData...)
	s.writeMu.Unlock()
	if fn != nil && len(existing) > 0 {
		fn(existing)
	}
}

// ApplyAuthSync stores Raft-replicated auth state outside user KV shards and notifies the auth hook.
func (s *KVStore) ApplyAuthSync(data []byte) {
	cp := append([]byte(nil), data...)
	s.writeMu.Lock()
	s.authData = cp
	s.loadAuthDataLocked(cp)
	hook := s.onAuthSync
	s.writeMu.Unlock()
	if hook != nil && len(cp) > 0 {
		hook(cp)
	}
}

// ExpireKeys atomically deletes only those keys in keys whose current ExpiresAt > 0 and <= nowMs.
// Already-deleted keys and keys whose TTL was refreshed (> nowMs) or cleared (== 0) are safely ignored.
func (s *KVStore) ExpireKeys(keys []string, nowMs int64) int {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	deleted := 0
	for _, k := range keys {
		sh := &s.shards[shardIndex(k)]
		sh.mu.RLock()
		item, exists := sh.data[k]
		sh.mu.RUnlock()
		if !exists || item.ExpiresAt <= 0 || item.ExpiresAt > nowMs {
			continue
		}
		if _, err := s.deleteLocked(k); err == nil {
			deleted++
		}
	}
	return deleted
}

// ExpiredKeysAndLeases returns standalone TTL keys and leases whose ExpiresAt <= nowMs.
// Called periodically by the Raft leader to propose deterministic expiration commands.
func (s *KVStore) ExpiredKeysAndLeases(nowMs int64) (expiredKeys []string, expiredLeases []uint64) {
	s.writeMu.RLock()
	defer s.writeMu.RUnlock()

	for k, exp := range s.ttlKeys {
		if exp > 0 && exp <= nowMs {
			expiredKeys = append(expiredKeys, k)
		}
	}
	for id, lr := range s.leases {
		if lr.info.ExpiresAt > 0 && lr.info.ExpiresAt <= nowMs {
			expiredLeases = append(expiredLeases, id)
		}
	}
	sort.Strings(expiredKeys)
	sort.Slice(expiredLeases, func(i, j int) bool { return expiredLeases[i] < expiredLeases[j] })
	return expiredKeys, expiredLeases
}

// Revision returns the current global revision of the store (lock-free).
func (s *KVStore) Revision() uint64 {
	return s.revision.Load()
}

// Delete removes a key-value pair from the store and returns the deleted Item.
func (s *KVStore) Delete(key string) (Item, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.deleteLocked(key)
}

func (s *KVStore) deleteLocked(key string) (Item, error) {
	sh := &s.shards[shardIndex(key)]
	sh.mu.Lock()
	existing, exists := sh.data[key]
	if !exists {
		sh.mu.Unlock()
		return Item{}, ErrKeyNotFound
	}
	delete(sh.data, key)
	sh.mu.Unlock()

	s.indexMu.Lock()
	s.keyIndex.Delete(key)
	s.indexMu.Unlock()

	delete(s.ttlKeys, key)
	if existing.LeaseID != 0 {
		if lr, ok := s.leases[existing.LeaseID]; ok {
			delete(lr.keys, key)
		}
	}

	s.lruDeleteLocked(key)

	newRev := s.revision.Add(1)
	s.recordMVCCLocked(lsm.Record{
		Key:         key,
		Version:     existing.Version + 1,
		ModRevision: newRev,
		Tombstone:   true,
	})
	deletedItem := Item{
		Value:       existing.Value,
		Version:     existing.Version + 1,
		ModRevision: newRev,
	}

	newUsed := s.usedMemoryBytes.Add(-itemSize(key, existing.Value))
	if newUsed < 0 {
		s.usedMemoryBytes.Store(0)
	}

	if hub := s.getHub(); hub != nil {
		hub.Publish(WatchEvent{
			Type:        EventDelete,
			Key:         key,
			Version:     deletedItem.Version,
			ModRevision: newRev,
			PrevValue:   existing.Value,
		})
	}

	return deletedItem, nil
}

// DeleteWithClient executes a Delete with Raft §8 client deduplication.
func (s *KVStore) DeleteWithClient(clientID string, seqNum uint64, key string) (Item, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if clientID != "" {
		if session, ok := s.clientSessions[clientID]; ok && session.result.SequenceNum >= seqNum {
			return session.result.Item, nil
		}
	}

	item, err := s.deleteLocked(key)
	if err != nil {
		return Item{}, err
	}

	if clientID != "" {
		s.recordSessionLocked(clientID, ClientResult{
			SequenceNum: seqNum,
			Item:        item,
		})
	}

	return item, nil
}

// ApplyBatch executes a slice of write sub-commands (OpPut / OpDelete) atomically (all-or-nothing)
// under a single writeMu.Lock(). All CAS ExpectedVersion checks, Delete existence checks, and
// EvictionPolicyReject memory bounds are pre-validated in a dry-run pass before any key is mutated.
func (s *KVStore) ApplyBatch(ops []Command) ([]Item, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if len(ops) == 0 {
		return nil, nil
	}

	// Phase 1: Dry-run validation pass (mutates zero state).
	type simKeyState struct {
		exists  bool
		version uint64
		size    int64
	}
	sim := make(map[string]simKeyState, len(ops))
	getSim := func(k string) simKeyState {
		if st, ok := sim[k]; ok {
			return st
		}
		sh := &s.shards[shardIndex(k)]
		sh.mu.RLock()
		it, exists := sh.data[k]
		sh.mu.RUnlock()
		var sz int64
		if exists {
			sz = itemSize(k, it.Value)
		}
		st := simKeyState{exists: exists, version: it.Version, size: sz}
		sim[k] = st
		return st
	}

	var netDelta int64
	maxMem := s.maxMemoryBytes.Load()
	rejectOnMem := maxMem > 0 && s.getEvictionPolicy() == EvictionPolicyReject

	for _, op := range ops {
		switch op.Op {
		case OpPut:
			st := getSim(op.Key)
			if op.ExpectedVersion != nil {
				if *op.ExpectedVersion == 0 {
					if st.exists {
						return nil, ErrVersionMismatch
					}
				} else {
					if !st.exists || st.version != *op.ExpectedVersion {
						return nil, ErrVersionMismatch
					}
				}
			}
			newSz := itemSize(op.Key, op.Value)
			if maxMem > 0 && newSz > maxMem {
				return nil, ErrMemoryLimitExceeded
			}
			netDelta += newSz - st.size
			nextVer := uint64(1)
			if st.exists {
				nextVer = st.version + 1
			}
			sim[op.Key] = simKeyState{exists: true, version: nextVer, size: newSz}

		case OpDelete:
			st := getSim(op.Key)
			if !st.exists {
				return nil, ErrKeyNotFound
			}
			netDelta -= st.size
			sim[op.Key] = simKeyState{exists: false, version: st.version + 1, size: 0}

		default:
			return nil, fmt.Errorf("unsupported op %q in atomic batch", op.Op)
		}
	}

	if rejectOnMem && s.usedMemoryBytes.Load()+netDelta > maxMem {
		return nil, ErrMemoryLimitExceeded
	}

	// Phase 2: All validations passed; apply every sub-op atomically under writeMu.
	results := make([]Item, len(ops))
	for i, op := range ops {
		switch op.Op {
		case OpPut:
			if op.ClientID != "" && op.SequenceNum > 0 {
				if session, ok := s.clientSessions[op.ClientID]; ok && session.result.SequenceNum >= op.SequenceNum {
					results[i] = session.result.Item
					continue
				}
			}
			it, err := s.putLocked(op.Key, op.Value)
			if err != nil {
				return nil, err
			}
			if op.ClientID != "" && op.SequenceNum > 0 {
				s.recordSessionLocked(op.ClientID, ClientResult{SequenceNum: op.SequenceNum, Item: it})
			}
			results[i] = it

		case OpDelete:
			if op.ClientID != "" && op.SequenceNum > 0 {
				if session, ok := s.clientSessions[op.ClientID]; ok && session.result.SequenceNum >= op.SequenceNum {
					results[i] = session.result.Item
					continue
				}
			}
			it, err := s.deleteLocked(op.Key)
			if err != nil {
				return nil, err
			}
			if op.ClientID != "" && op.SequenceNum > 0 {
				s.recordSessionLocked(op.ClientID, ClientResult{SequenceNum: op.SequenceNum, Item: it})
			}
			results[i] = it
		}
	}

	return results, nil
}

// Apply executes a serialized command (binary or JSON) against the state machine.
func (s *KVStore) Apply(cmdBytes []byte) (Item, error) {
	item, _, _, err := s.ApplyWithMeta(cmdBytes)
	return item, err
}

// ApplyWithMeta executes a serialized command and returns the decoded ClientID and SequenceNum
// so callers do not need to decode cmdBytes a second time.
func (s *KVStore) ApplyWithMeta(cmdBytes []byte) (Item, string, uint64, error) {
	item, _, cid, seq, err := s.ApplyWithMetaAndBatch(cmdBytes)
	return item, cid, seq, err
}

// ApplyWithMetaAndBatch executes a single or atomic OpBatch command, returning batch items when Op == OpBatch.
func (s *KVStore) ApplyWithMetaAndBatch(cmdBytes []byte) (Item, []Item, string, uint64, error) {
	item, batchItems, _, cid, seq, err := s.ApplyFull(cmdBytes)
	return item, batchItems, cid, seq, err
}

// ApplyFull executes any serialized state machine command (including OpBatch and OpTxn).
func (s *KVStore) ApplyFull(cmdBytes []byte) (Item, []Item, *TxnResult, string, uint64, error) {
	var cmd Command
	if err := DecodeCommand(cmdBytes, &cmd); err != nil {
		return Item{}, nil, nil, "", 0, err
	}

	switch cmd.Op {
	case OpPut:
		item, err := s.PutFull(cmd.ClientID, cmd.SequenceNum, cmd.Key, cmd.Value, cmd.ExpectedVersion, cmd.ExpiresAt, cmd.LeaseID)
		return item, nil, nil, cmd.ClientID, cmd.SequenceNum, err

	case OpGet:
		item, err := s.Get(cmd.Key)
		return item, nil, nil, cmd.ClientID, cmd.SequenceNum, err

	case OpDelete:
		item, err := s.DeleteWithClient(cmd.ClientID, cmd.SequenceNum, cmd.Key)
		return item, nil, nil, cmd.ClientID, cmd.SequenceNum, err

	case OpBatch:
		items, err := s.ApplyBatch(cmd.BatchOps)
		return Item{}, items, nil, cmd.ClientID, cmd.SequenceNum, err

	case OpTxn:
		res, err := s.ApplyTxn(cmd.ClientID, cmd.SequenceNum, cmd.Txn)
		if err != nil {
			return Item{}, nil, nil, cmd.ClientID, cmd.SequenceNum, err
		}
		return Item{}, nil, &res, cmd.ClientID, cmd.SequenceNum, nil

	case OpLeaseGrant:
		info, err := s.GrantLease(cmd.LeaseID, cmd.TTLMs, cmd.ExpiresAt, cmd.Key)
		return Item{LeaseID: info.ID, ExpiresAt: info.ExpiresAt, ModRevision: s.revision.Load()}, nil, nil, cmd.ClientID, cmd.SequenceNum, err

	case OpLeaseKeepAlive:
		info, err := s.KeepAliveLease(cmd.LeaseID, cmd.ExpiresAt, cmd.Key)
		return Item{LeaseID: info.ID, ExpiresAt: info.ExpiresAt, ModRevision: s.revision.Load()}, nil, nil, cmd.ClientID, cmd.SequenceNum, err

	case OpLeaseRevoke:
		_, err := s.RevokeLease(cmd.LeaseID, cmd.Key)
		return Item{LeaseID: cmd.LeaseID, ModRevision: s.revision.Load()}, nil, nil, cmd.ClientID, cmd.SequenceNum, err

	case OpExpireKeys:
		s.ExpireKeys(cmd.ExpireKeys, cmd.ExpiresAt)
		return Item{ModRevision: s.revision.Load()}, nil, nil, cmd.ClientID, cmd.SequenceNum, nil

	case OpAuthSync:
		s.ApplyAuthSync([]byte(cmd.Value))
		return Item{ModRevision: s.revision.Load()}, nil, nil, cmd.ClientID, cmd.SequenceNum, nil

	case OpAuthUpsertUser:
		var rec AuthUserRecord
		if err := json.Unmarshal([]byte(cmd.Value), &rec); err != nil {
			return Item{}, nil, nil, cmd.ClientID, cmd.SequenceNum, fmt.Errorf("%w: invalid auth upsert payload: %v", ErrInvalidCommand, err)
		}
		err := s.ApplyAuthUpsertUser(rec)
		return Item{ModRevision: s.revision.Load()}, nil, nil, cmd.ClientID, cmd.SequenceNum, err

	case OpAuthDeleteUser:
		err := s.ApplyAuthDeleteUser(cmd.Key)
		return Item{ModRevision: s.revision.Load()}, nil, nil, cmd.ClientID, cmd.SequenceNum, err

	case OpAuthRotatePassword:
		err := s.ApplyAuthRotatePassword(cmd.Key, cmd.Value)
		return Item{ModRevision: s.revision.Load()}, nil, nil, cmd.ClientID, cmd.SequenceNum, err

	default:
		return Item{}, nil, nil, cmd.ClientID, cmd.SequenceNum, fmt.Errorf("unknown operation type: %s", cmd.Op)
	}
}

// CaptureRangeSnapshotState captures a point-in-time SnapshotState restricted to keys in
// half-open [startKey, endKey), preserving exact Version, ModRevision, ExpiresAt, LeaseID,
// and active leases for lossless Multi-Raft range splits.
func (s *KVStore) CaptureRangeSnapshotState(startKey, endKey string) *SnapshotState {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	entries := make([]SnapshotKVEntry, 0)
	for node := s.lruHead; node != nil; node = node.next {
		if node.key < startKey || (endKey != "" && node.key >= endKey) {
			continue
		}
		sh := &s.shards[shardIndex(node.key)]
		sh.mu.RLock()
		item, ok := sh.data[node.key]
		sh.mu.RUnlock()
		if ok {
			entries = append(entries, SnapshotKVEntry{Key: node.key, Item: item})
		}
	}

	leases := make([]LeaseInfo, 0, len(s.leases))
	for _, lr := range s.leases {
		leases = append(leases, lr.info)
	}
	sort.Slice(leases, func(i, j int) bool { return leases[i].ID < leases[j].ID })

	return &SnapshotState{
		Entries:     entries,
		Revision:    s.revision.Load(),
		Leases:      leases,
		NextLeaseID: s.nextLeaseID,
		AuthData:    append([]byte(nil), s.authData...),
	}
}

// CaptureSnapshotState captures an immutable point-in-time SnapshotState under a brief writeMu lock
// (copying Go string headers without serializing bytes) so EncodeSnapshot can run off the apply path.
func (s *KVStore) CaptureSnapshotState() *SnapshotState {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	entries := make([]SnapshotKVEntry, 0, len(s.lruMap))
	for node := s.lruHead; node != nil; node = node.next {
		sh := &s.shards[shardIndex(node.key)]
		sh.mu.RLock()
		item, ok := sh.data[node.key]
		sh.mu.RUnlock()
		if ok {
			entries = append(entries, SnapshotKVEntry{Key: node.key, Item: item})
		}
	}

	sessions := make([]SnapshotSessionEntry, 0, len(s.clientSessions))
	for entry := s.sessHead; entry != nil; entry = entry.next {
		sessions = append(sessions, SnapshotSessionEntry{
			ClientID: entry.clientID,
			Result:   entry.result,
		})
	}

	leases := make([]LeaseInfo, 0, len(s.leases))
	for _, lr := range s.leases {
		leases = append(leases, lr.info)
	}
	sort.Slice(leases, func(i, j int) bool { return leases[i].ID < leases[j].ID })

	return &SnapshotState{
		Entries:      entries,
		Revision:     s.revision.Load(),
		SessionOrder: sessions,
		Leases:       leases,
		NextLeaseID:  s.nextLeaseID,
		AuthData:     append([]byte(nil), s.authData...),
	}
}

// Snapshot serializes the complete state for Raft snapshotting / log compaction in v2 binary format,
// preserving exact LRU eviction order (oldest to newest) and client session order.
func (s *KVStore) Snapshot() ([]byte, error) {
	return EncodeSnapshot(s.CaptureSnapshotState()), nil
}

// Restore restores the state machine from a v2 binary snapshot payload,
// reconstructing the exact LRU, radix key index, and client session doubly-linked list order.
func (s *KVStore) Restore(data []byte) error {
	snap, err := DecodeSnapshot(data)
	if err != nil {
		return err
	}

	s.writeMu.Lock()

	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		sh.data = make(map[string]Item)
		sh.mu.Unlock()
	}

	s.indexMu.Lock()
	s.keyIndex.Clear()
	s.indexMu.Unlock()

	s.lruMap = make(map[string]*lruNode, len(snap.Entries))
	s.lruHead = nil
	s.lruTail = nil

	s.leases = make(map[uint64]*leaseRecord, len(snap.Leases))
	maxLeaseID := snap.NextLeaseID
	for _, li := range snap.Leases {
		s.leases[li.ID] = &leaseRecord{
			info: li,
			keys: make(map[string]struct{}),
		}
		if li.ID > maxLeaseID {
			maxLeaseID = li.ID
		}
	}
	s.ttlKeys = make(map[string]int64)

	// Reset MVCC history (both in-memory and attached LSM) so restored snapshot never
	// split-brains with stale pre-snapshot MVCC history.
	s.mvccMem = make(map[string][]lsm.Record, len(snap.Entries))
	s.compactedRev = snap.Revision
	if s.lsmDB != nil {
		_ = s.lsmDB.Reset(snap.Revision)
	}

	var used int64
	s.indexMu.Lock()
	for _, entry := range snap.Entries {
		sh := &s.shards[shardIndex(entry.Key)]
		sh.mu.Lock()
		sh.data[entry.Key] = entry.Item
		sh.mu.Unlock()
		s.keyIndex.Insert(entry.Key, struct{}{})
		s.lruTouchLocked(entry.Key)
		_ = s.recordMVCCLocked(lsm.Record{
			Key:         entry.Key,
			Value:       entry.Item.Value,
			Version:     entry.Item.Version,
			ModRevision: entry.Item.ModRevision,
			ExpiresAt:   entry.Item.ExpiresAt,
			LeaseID:     entry.Item.LeaseID,
		})
		if entry.Item.ExpiresAt > 0 {
			s.ttlKeys[entry.Key] = entry.Item.ExpiresAt
		}
		if entry.Item.LeaseID != 0 {
			if entry.Item.LeaseID > maxLeaseID {
				maxLeaseID = entry.Item.LeaseID
			}
			if lr, ok := s.leases[entry.Item.LeaseID]; ok {
				lr.keys[entry.Key] = struct{}{}
			}
		}
		used += itemSize(entry.Key, entry.Item.Value)
	}
	s.indexMu.Unlock()
	s.nextLeaseID = maxLeaseID
	s.authData = append([]byte(nil), snap.AuthData...)
	s.authUsers = nil
	s.authPrimaryUser = ""
	if len(s.authData) > 0 {
		s.loadAuthDataLocked(s.authData)
	}
	authHook := s.onAuthSync
	authCopy := append([]byte(nil), s.authData...)
	s.usedMemoryBytes.Store(used)
	s.revision.Store(snap.Revision)

	s.clientSessions = make(map[string]*sessionEntry, len(snap.SessionOrder))
	s.sessHead = nil
	s.sessTail = nil
	for _, sess := range snap.SessionOrder {
		s.recordSessionLocked(sess.ClientID, sess.Result)
	}

	if hub := s.getHub(); hub != nil {
		hub.Reset(snap.Revision)
	}

	s.writeMu.Unlock()

	if authHook != nil && len(authCopy) > 0 {
		authHook(authCopy)
	}

	return nil
}
