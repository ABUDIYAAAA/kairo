package lsm

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

const (
	defaultMemtableMaxBytes = 4 << 20 // 4 MiB per memtable flush
	maxL0Tables             = 8       // automatic compaction threshold to bound open FDs
)

// DB is Kairo's zero-dependency disk-backed LSM + MVCC storage engine.
// It features:
//   - Atomic CRC32C-verified MANIFEST (prevents resurrection on crash during compaction)
//   - Append-only CRC32C LSM WAL protecting the active MemTable across crashes
//   - O(1) per-key indexed MemTable
//   - Immutable Bloom-filtered, sparse-indexed, dataCRC-verified SSTables
//   - Streaming O(limit) k-way merge RangeAt and non-blocking streaming Compact()
//   - Automatic background compaction when SSTable count reaches maxL0Tables
type DB struct {
	mu           sync.RWMutex
	compactMu    sync.Mutex // serializes compactions without blocking reads/writes during merge I/O
	dir          string
	memLimit     int64
	memByKey     map[string][]Record // per-key records ordered by ascending ModRevision
	memBytes     int64
	wal          *lsmWAL
	tables       []*SSTable // ordered newest-first
	nextTableID  uint64
	compactedRev uint64
	closed       bool
}

// Open opens or creates an LSM DB in dir.
// Only SSTables listed in the CRC32C-verified MANIFEST are loaded; orphaned .sst/.tmp files
// left by a crash during compaction are cleaned up automatically.
func Open(dir string, memtableMaxBytes int64) (*DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("lsm: failed to create dir %s: %w", dir, err)
	}
	if memtableMaxBytes <= 0 {
		memtableMaxBytes = defaultMemtableMaxBytes
	}

	manifest, hasManifest, err := readManifest(dir)
	if err != nil {
		return nil, err
	}

	activeIDs := make(map[uint64]struct{}, len(manifest.Tables))
	var tables []*SSTable
	nextID := manifest.NextTableID
	if nextID == 0 {
		nextID = 1
	}

	if hasManifest {
		for _, id := range manifest.Tables {
			activeIDs[id] = struct{}{}
			if id >= nextID {
				nextID = id + 1
			}
			sst, openErr := OpenSSTable(filepath.Join(dir, sstFileName(id)), id)
			if openErr != nil {
				for _, t := range tables {
					_ = t.Close()
				}
				return nil, openErr
			}
			tables = append(tables, sst)
		}
	}

	// Clean up any orphaned .sst or .tmp files not referenced by MANIFEST.
	if dirEntries, derr := os.ReadDir(dir); derr == nil {
		for _, e := range dirEntries {
			if e.IsDir() {
				continue
			}
			name := e.Name()
			if strings.HasSuffix(name, ".tmp") {
				_ = os.Remove(filepath.Join(dir, name))
				continue
			}
			if strings.HasSuffix(name, sstFileExtension) {
				var id uint64
				if _, scanErr := fmt.Sscanf(strings.TrimSuffix(name, sstFileExtension), "%d", &id); scanErr == nil {
					if _, keep := activeIDs[id]; !keep {
						_ = os.Remove(filepath.Join(dir, name))
					}
				}
			}
		}
	}

	wal, replayed, err := openLSMWAL(dir)
	if err != nil {
		for _, t := range tables {
			_ = t.Close()
		}
		return nil, err
	}

	memByKey := make(map[string][]Record, len(replayed))
	var memBytes int64
	for _, r := range replayed {
		memByKey[r.Key] = append(memByKey[r.Key], r)
		memBytes += int64(len(r.Key)+len(r.Value)) + 48
	}

	db := &DB{
		dir:          dir,
		memLimit:     memtableMaxBytes,
		memByKey:     memByKey,
		memBytes:     memBytes,
		wal:          wal,
		tables:       tables,
		nextTableID:  nextID,
		compactedRev: manifest.CompactedRev,
	}

	if !hasManifest {
		if err := db.writeManifestLocked(); err != nil {
			_ = db.Close()
			return nil, err
		}
	}

	return db, nil
}

func (db *DB) writeManifestLocked() error {
	ids := make([]uint64, len(db.tables))
	for i, t := range db.tables {
		ids[i] = t.id
	}
	return writeManifest(db.dir, manifestState{
		NextTableID:  db.nextTableID,
		CompactedRev: db.compactedRev,
		Tables:       ids,
	})
}

func (db *DB) sortedMemRecordsLocked(startKey, endKey string) []Record {
	if len(db.memByKey) == 0 {
		return nil
	}
	keys := make([]string, 0, len(db.memByKey))
	for k := range db.memByKey {
		if startKey != "" && k < startKey {
			continue
		}
		if endKey != "" && k >= endKey {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var out []Record
	for _, k := range keys {
		hist := db.memByKey[k]
		// Append newest ModRevision first to match SSTable order (Key ASC, ModRevision DESC).
		for i := len(hist) - 1; i >= 0; i-- {
			out = append(out, hist[i])
		}
	}
	return out
}

// Put appends an MVCC record (or tombstone) to lsm.wal and the O(1) indexed MemTable,
// flushing to a new SSTable when memBytes >= memLimit and triggering background compaction
// when SSTable count reaches maxL0Tables.
func (db *DB) Put(rec Record) error {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return os.ErrClosed
	}
	if err := db.wal.Append(rec); err != nil {
		db.mu.Unlock()
		return err
	}
	db.memByKey[rec.Key] = append(db.memByKey[rec.Key], rec)
	db.memBytes += int64(len(rec.Key)+len(rec.Value)) + 48

	shouldCompact := false
	if db.memBytes >= db.memLimit {
		if err := db.flushLocked(); err != nil {
			db.mu.Unlock()
			return err
		}
		shouldCompact = len(db.tables) >= maxL0Tables
	}
	db.mu.Unlock()

	if shouldCompact {
		go func() {
			_, _ = db.Compact(db.CompactedRevision())
		}()
	}
	return nil
}

// Flush forces the active MemTable to disk as a new immutable SSTable and updates MANIFEST.
func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return os.ErrClosed
	}
	return db.flushLocked()
}

func (db *DB) flushLocked() error {
	if len(db.memByKey) == 0 {
		return nil
	}
	recs := db.sortedMemRecordsLocked("", "")
	sst, err := WriteSSTable(db.dir, db.nextTableID, recs)
	if err != nil {
		return err
	}
	db.nextTableID++
	db.tables = append([]*SSTable{sst}, db.tables...)
	if err := db.writeManifestLocked(); err != nil {
		return err
	}
	if err := db.wal.Reset(); err != nil {
		return err
	}
	db.memByKey = make(map[string][]Record)
	db.memBytes = 0
	return nil
}

// CompactedRevision returns the persisted MVCC compaction watermark.
func (db *DB) CompactedRevision() uint64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.compactedRev
}

// TableCount returns the current number of active immutable SSTables.
func (db *DB) TableCount() int {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return len(db.tables)
}

// GetAt retrieves the newest MVCC version of key with ModRevision <= rev (or latest if rev == 0)
// in O(1) MemTable lookup + Bloom-filtered SSTable sparse-index pread.
func (db *DB) GetAt(key string, rev uint64) (Record, bool, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return Record{}, false, os.ErrClosed
	}

	var best Record
	found := false

	// O(1) MemTable lookup via per-key slice (ordered ascending by ModRevision).
	if hist := db.memByKey[key]; len(hist) > 0 {
		for i := len(hist) - 1; i >= 0; i-- {
			r := hist[i]
			if rev == 0 || r.ModRevision <= rev {
				best = r
				found = true
				break
			}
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

// RangeAt performs a streaming O(limit) k-way merge across the MemTable and all SSTables,
// stopping immediately once limit entries (+1 probe for more) have been emitted.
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

	iters := make([]recordIter, 0, len(db.tables)+1)
	if memRecs := db.sortedMemRecordsLocked(effectiveStart, endKey); len(memRecs) > 0 {
		iters = append(iters, newSliceIter(memRecs))
	}
	for _, sst := range db.tables {
		iters = append(iters, sst.NewIterator(effectiveStart, endKey))
	}

	m := newMergeIter(iters...)
	var (
		hasKey     bool
		curKey     string
		resolved   bool
	)

	for {
		rec, ok, nextErr := m.Next()
		if nextErr != nil {
			return nil, false, "", nextErr
		}
		if !ok {
			break
		}
		if cursor != "" && rec.Key <= cursor {
			continue
		}
		if !hasKey || rec.Key != curKey {
			hasKey = true
			curKey = rec.Key
			resolved = false
		}
		if resolved {
			continue // Already selected the newest ModRevision <= rev for curKey.
		}
		if rev != 0 && rec.ModRevision > rev {
			continue
		}
		// This is the newest version <= rev for curKey.
		resolved = true
		if rec.Tombstone {
			continue
		}
		if nowMs > 0 && rec.ExpiresAt > 0 && rec.ExpiresAt <= nowMs {
			continue
		}
		if filter != nil && !filter(rec.Key) {
			continue
		}
		if limit > 0 && len(entries) >= limit {
			more = true
			break
		}
		entries = append(entries, rec)
	}

	if more && len(entries) > 0 {
		nextCursor = entries[len(entries)-1].Key
	}
	return entries, more, nextCursor, nil
}

// Compact performs a streaming, non-blocking k-way merge compaction:
//  1. Briefly acquires db.mu to flush MemTable and snapshot input SSTables + allocate output table ID.
//  2. Releases db.mu and streams records through mergeIter directly into WriteSSTableStream (O(K) RAM).
//  3. Briefly re-acquires db.mu to atomically write MANIFEST, swap tables, and unlink obsolete .sst files.
func (db *DB) Compact(beforeRev uint64) (int, error) {
	db.compactMu.Lock()
	defer db.compactMu.Unlock()

	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return 0, os.ErrClosed
	}
	if err := db.flushLocked(); err != nil {
		db.mu.Unlock()
		return 0, err
	}
	inputTables := append([]*SSTable(nil), db.tables...)
	if len(inputTables) == 0 {
		if beforeRev > db.compactedRev {
			db.compactedRev = beforeRev
			_ = db.writeManifestLocked()
		}
		db.mu.Unlock()
		return 0, nil
	}
	outID := db.nextTableID
	db.nextTableID++
	effectiveBefore := beforeRev
	if db.compactedRev > effectiveBefore {
		effectiveBefore = db.compactedRev
	}
	db.mu.Unlock()

	// Stream k-way merge WITHOUT holding db.mu!
	iters := make([]recordIter, len(inputTables))
	for i, sst := range inputTables {
		iters[i] = sst.NewIterator("", "")
	}
	m := newMergeIter(iters...)

	var (
		hasKey   bool
		curKey   string
		dropped  int
		dropRest bool
	)

	newSST, err := WriteSSTableStream(db.dir, outID, func() (Record, bool, error) {
		for {
			rec, ok, nextErr := m.Next()
			if nextErr != nil {
				return Record{}, false, nextErr
			}
			if !ok {
				return Record{}, false, nil
			}
			if !hasKey || rec.Key != curKey {
				hasKey = true
				curKey = rec.Key
				if rec.Tombstone && rec.ModRevision < effectiveBefore {
					// Key was deleted before effectiveBefore: drop tombstone and all older versions.
					dropRest = true
					dropped++
					continue
				}
				dropRest = false
				return rec, true, nil
			}
			// Older version of curKey.
			if dropRest || rec.ModRevision < effectiveBefore {
				dropped++
				continue
			}
			return rec, true, nil
		}
	})
	if err != nil {
		return 0, err
	}

	// Atomically commit new table list + compactedRev to MANIFEST before unlinking old tables.
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		if newSST != nil {
			_ = newSST.Close()
			_ = os.Remove(newSST.path)
		}
		return 0, os.ErrClosed
	}

	replacedSet := make(map[uint64]struct{}, len(inputTables))
	for _, t := range inputTables {
		replacedSet[t.id] = struct{}{}
	}
	// Preserve any newer SSTables flushed while compaction was streaming off-lock.
	nextTables := make([]*SSTable, 0, len(db.tables)+1)
	for _, t := range db.tables {
		if _, replaced := replacedSet[t.id]; !replaced {
			nextTables = append(nextTables, t)
		}
	}
	if newSST != nil {
		nextTables = append(nextTables, newSST)
	}
	db.tables = nextTables
	if effectiveBefore > db.compactedRev {
		db.compactedRev = effectiveBefore
	}
	if err := db.writeManifestLocked(); err != nil {
		db.mu.Unlock()
		return 0, err
	}
	db.mu.Unlock()

	// Safe to close and unlink obsolete tables now that MANIFEST is durably committed on disk.
	for _, old := range inputTables {
		_ = old.Close()
		_ = os.Remove(old.path)
	}
	return dropped, nil
}

// Reset atomically clears the MemTable, WAL, and all SSTables and commits a fresh MANIFEST
// with CompactedRev = compactedRev (used by KVStore.Restore on Raft InstallSnapshot so lsmDB
// never retains stale pre-snapshot history).
func (db *DB) Reset(compactedRev uint64) error {
	db.compactMu.Lock()
	defer db.compactMu.Unlock()

	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return os.ErrClosed
	}
	oldTables := db.tables
	db.tables = nil
	db.memByKey = make(map[string][]Record)
	db.memBytes = 0
	db.compactedRev = compactedRev
	if err := db.writeManifestLocked(); err != nil {
		db.mu.Unlock()
		return err
	}
	if err := db.wal.Reset(); err != nil {
		db.mu.Unlock()
		return err
	}
	db.mu.Unlock()

	for _, old := range oldTables {
		_ = old.Close()
		_ = os.Remove(old.path)
	}
	return nil
}

// Close flushes the active MemTable, persists MANIFEST, and closes the WAL and all SSTables.
func (db *DB) Close() error {
	db.compactMu.Lock()
	defer db.compactMu.Unlock()

	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	flushErr := db.flushLocked()
	db.closed = true
	if db.wal != nil {
		_ = db.wal.Close()
	}
	for _, sst := range db.tables {
		_ = sst.Close()
	}
	db.tables = nil
	return flushErr
}
