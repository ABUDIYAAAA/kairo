package lsm

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const defaultMemtableMaxBytes = 4 << 20 // 4 MiB per memtable flush

// DB is Kairo's zero-dependency disk-backed LSM + MVCC storage engine.
// Records are ordered by (Key ASC, ModRevision DESC) across an active MemTable
// and immutable CRC32C-verified, Bloom-filtered SSTables on disk.
type DB struct {
	mu           sync.RWMutex
	dir          string
	memLimit     int64
	mem          []Record
	memBytes     int64
	memSorted    bool
	tables       []*SSTable // newest first
	nextTableID  uint64
	compactedRev uint64
	closed       bool
}

// Open opens or creates an LSM DB in dir, loading any existing immutable *.sst files.
func Open(dir string, memtableMaxBytes int64) (*DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("lsm: failed to create dir %s: %w", dir, err)
	}
	if memtableMaxBytes <= 0 {
		memtableMaxBytes = defaultMemtableMaxBytes
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var ids []uint64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if strings.HasSuffix(name, ".tmp") {
			_ = os.Remove(filepath.Join(dir, name))
			continue
		}
		if !strings.HasSuffix(name, sstFileExtension) {
			continue
		}
		idStr := strings.TrimSuffix(name, sstFileExtension)
		if id, err := strconv.ParseUint(idStr, 10, 64); err == nil {
			ids = append(ids, id)
		}
	}
	// Sort descending so tables[0] is newest.
	sort.Slice(ids, func(i, j int) bool { return ids[i] > ids[j] })

	var tables []*SSTable
	var maxID uint64
	for _, id := range ids {
		if id > maxID {
			maxID = id
		}
		sst, err := OpenSSTable(filepath.Join(dir, sstFileName(id)), id)
		if err != nil {
			for _, t := range tables {
				_ = t.Close()
			}
			return nil, err
		}
		tables = append(tables, sst)
	}

	return &DB{
		dir:         dir,
		memLimit:    memtableMaxBytes,
		tables:      tables,
		nextTableID: maxID + 1,
	}, nil
}

func sortRecords(recs []Record) {
	sort.Slice(recs, func(i, j int) bool {
		if recs[i].Key != recs[j].Key {
			return recs[i].Key < recs[j].Key
		}
		return recs[i].ModRevision > recs[j].ModRevision
	})
}

// Put appends an MVCC record (or tombstone) to the active MemTable, flushing to a new SSTable
// when the MemTable exceeds memLimit.
func (db *DB) Put(rec Record) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return os.ErrClosed
	}
	db.mem = append(db.mem, rec)
	db.memBytes += int64(len(rec.Key)+len(rec.Value)) + 48
	db.memSorted = false
	if db.memBytes >= db.memLimit {
		return db.flushLocked()
	}
	return nil
}

// Flush forces the active MemTable to disk as a new immutable SSTable.
func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return os.ErrClosed
	}
	return db.flushLocked()
}

func (db *DB) flushLocked() error {
	if len(db.mem) == 0 {
		return nil
	}
	if !db.memSorted {
		sortRecords(db.mem)
		db.memSorted = true
	}
	sst, err := WriteSSTable(db.dir, db.nextTableID, db.mem)
	if err != nil {
		return err
	}
	db.nextTableID++
	// Prepend so tables[0] is always the newest SSTable.
	db.tables = append([]*SSTable{sst}, db.tables...)
	db.mem = nil
	db.memBytes = 0
	db.memSorted = true
	return nil
}

// CompactedRevision returns the highest MVCC revision below which historical versions have been compacted.
func (db *DB) CompactedRevision() uint64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.compactedRev
}

// GetAt retrieves the newest MVCC version of key with ModRevision <= rev (or latest if rev == 0).
// Returns (rec, true, nil) if a live record exists at rev, or (Record{}, false, nil) if missing/deleted.
func (db *DB) GetAt(key string, rev uint64) (Record, bool, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return Record{}, false, os.ErrClosed
	}

	var best Record
	found := false

	// Check active MemTable (scan newest-added first or all matching records).
	for i := len(db.mem) - 1; i >= 0; i-- {
		r := db.mem[i]
		if r.Key != key {
			continue
		}
		if rev != 0 && r.ModRevision > rev {
			continue
		}
		if !found || r.ModRevision > best.ModRevision {
			best = r
			found = true
		}
	}

	// Check immutable SSTables newest-to-oldest (Bloom-filtered).
	for _, sst := range db.tables {
		r, ok, err := sst.GetAt(key, rev)
		if err != nil {
			return Record{}, false, err
		}
		if ok && (!found || r.ModRevision > best.ModRevision) {
			best = r
			found = true
		}
	}

	if !found || best.Tombstone {
		return Record{}, false, nil
	}
	return best, true, nil
}

// RangeAt returns a strictly consistent, lexicographically sorted MVCC page for [startKey, endKey)
// pinned at revision rev (0 = latest), skipping tombstones and expired keys (ExpiresAt <= nowMs).
func (db *DB) RangeAt(
	startKey, endKey, cursor string,
	rev uint64,
	limit int,
	filter func(string) bool,
	nowMs int64,
) (entries []Record, more bool, nextCursor string, err error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, false, "", os.ErrClosed
	}

	effectiveStart := startKey
	if cursor != "" && (effectiveStart == "" || cursor >= effectiveStart) {
		effectiveStart = cursor
	}
	if endKey != "" && effectiveStart >= endKey {
		return nil, false, "", nil
	}

	// Collect newest version <= rev per key across MemTable and all SSTables.
	bestByKey := make(map[string]Record)
	consider := func(r Record) {
		if effectiveStart != "" && r.Key < effectiveStart {
			return
		}
		if cursor != "" && r.Key <= cursor {
			return
		}
		if endKey != "" && r.Key >= endKey {
			return
		}
		if rev != 0 && r.ModRevision > rev {
			return
		}
		if filter != nil && !filter(r.Key) {
			return
		}
		if prev, ok := bestByKey[r.Key]; !ok || r.ModRevision > prev.ModRevision {
			bestByKey[r.Key] = r
		}
	}

	for _, r := range db.mem {
		consider(r)
	}
	for _, sst := range db.tables {
		if err := sst.ScanRange(effectiveStart, endKey, func(r Record) bool {
			consider(r)
			return true
		}); err != nil {
			return nil, false, "", err
		}
	}

	keys := make([]string, 0, len(bestByKey))
	for k, r := range bestByKey {
		if r.Tombstone {
			continue
		}
		if nowMs > 0 && r.ExpiresAt > 0 && r.ExpiresAt <= nowMs {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)

	if limit > 0 && len(keys) > limit {
		more = true
		keys = keys[:limit]
	}
	entries = make([]Record, len(keys))
	for i, k := range keys {
		entries[i] = bestByKey[k]
	}
	if more && len(entries) > 0 {
		nextCursor = entries[len(entries)-1].Key
	}
	return entries, more, nextCursor, nil
}

// Compact merges all SSTables and the active MemTable into a single compacted SSTable,
// dropping superseded historical versions with ModRevision < beforeRev (while always preserving
// the latest live version of every key) and reclaiming tombstones < beforeRev.
func (db *DB) Compact(beforeRev uint64) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return 0, os.ErrClosed
	}

	all := make([]Record, 0, len(db.mem)+len(db.tables)*64)
	all = append(all, db.mem...)
	for _, sst := range db.tables {
		if err := sst.ScanRange("", "", func(r Record) bool {
			all = append(all, r)
			return true
		}); err != nil {
			return 0, err
		}
	}
	if len(all) == 0 {
		if beforeRev > db.compactedRev {
			db.compactedRev = beforeRev
		}
		return 0, nil
	}

	sortRecords(all)

	kept := make([]Record, 0, len(all))
	dropped := 0
	for i := 0; i < len(all); {
		j := i + 1
		for j < len(all) && all[j].Key == all[i].Key {
			j++
		}
		// Group all[i:j] has the same Key, ordered newest ModRevision first.
		newest := all[i]
		if newest.Tombstone && newest.ModRevision < beforeRev {
			// Entire key was deleted before beforeRev: drop all versions including tombstone.
			dropped += j - i
			i = j
			continue
		}
		// Always keep the newest live version (or tombstone >= beforeRev).
		kept = append(kept, newest)
		for k := i + 1; k < j; k++ {
			if all[k].ModRevision >= beforeRev {
				kept = append(kept, all[k])
			} else {
				dropped++
			}
		}
		i = j
	}

	oldTables := db.tables
	var newTables []*SSTable
	if len(kept) > 0 {
		sst, err := WriteSSTable(db.dir, db.nextTableID, kept)
		if err != nil {
			return 0, err
		}
		db.nextTableID++
		newTables = []*SSTable{sst}
	}

	db.tables = newTables
	db.mem = nil
	db.memBytes = 0
	db.memSorted = true
	if beforeRev > db.compactedRev {
		db.compactedRev = beforeRev
	}

	for _, old := range oldTables {
		_ = old.Close()
		_ = os.Remove(old.path)
	}
	return dropped, nil
}

// Close flushes the active MemTable to disk and closes all open SSTable file descriptors.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	flushErr := db.flushLocked()
	db.closed = true
	for _, sst := range db.tables {
		_ = sst.Close()
	}
	db.tables = nil
	return flushErr
}
