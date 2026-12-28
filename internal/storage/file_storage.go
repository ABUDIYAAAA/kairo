package storage

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/metrics"
)

const (
	stateFileName        = "state.bin"
	snapshotMetaFileName = "snapshot.meta"
	snapshotDataFileName = "snapshot.dat"
	defaultEntryCacheCap = 8192
)

type entryMeta struct {
	index  uint64
	term   uint64
	segID  uint64
	offset int64
	recLen uint32
}

type cachedEntryNode struct {
	entry LogEntry
	prev  *cachedEntryNode
	next  *cachedEntryNode
}

// entryLRUCache bounds in-memory WAL LogEntry payloads to cap entries.
type entryLRUCache struct {
	mu    sync.Mutex
	cap   int
	items map[uint64]*cachedEntryNode
	head  *cachedEntryNode // oldest
	tail  *cachedEntryNode // newest
}

func newEntryLRUCache(capacity int) *entryLRUCache {
	if capacity <= 0 {
		capacity = defaultEntryCacheCap
	}
	return &entryLRUCache{
		cap:   capacity,
		items: make(map[uint64]*cachedEntryNode, min(capacity, 1024)),
	}
}

func (c *entryLRUCache) get(index uint64) (LogEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	node, ok := c.items[index]
	if !ok {
		return LogEntry{}, false
	}
	c.moveToTailLocked(node)
	return node.entry, true
}

func (c *entryLRUCache) put(entry LogEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if node, ok := c.items[entry.Index]; ok {
		node.entry = entry
		c.moveToTailLocked(node)
		return
	}
	node := &cachedEntryNode{entry: entry}
	c.items[entry.Index] = node
	c.appendTailLocked(node)
	for len(c.items) > c.cap && c.head != nil {
		oldest := c.head
		c.removeLocked(oldest)
		delete(c.items, oldest.entry.Index)
	}
}

func (c *entryLRUCache) deleteFrom(fromIndex uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for idx, node := range c.items {
		if idx >= fromIndex {
			c.removeLocked(node)
			delete(c.items, idx)
		}
	}
}

func (c *entryLRUCache) deleteUpTo(maxIndex uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for idx, node := range c.items {
		if idx <= maxIndex {
			c.removeLocked(node)
			delete(c.items, idx)
		}
	}
}

func (c *entryLRUCache) len() int {
	c.mu.Lock()
	n := len(c.items)
	c.mu.Unlock()
	return n
}

func (c *entryLRUCache) moveToTailLocked(node *cachedEntryNode) {
	if node == c.tail {
		return
	}
	c.removeLocked(node)
	c.appendTailLocked(node)
}

func (c *entryLRUCache) appendTailLocked(node *cachedEntryNode) {
	node.prev = c.tail
	node.next = nil
	if c.tail != nil {
		c.tail.next = node
	} else {
		c.head = node
	}
	c.tail = node
}

func (c *entryLRUCache) removeLocked(node *cachedEntryNode) {
	if node.prev != nil {
		node.prev.next = node.next
	} else {
		c.head = node.next
	}
	if node.next != nil {
		node.next.prev = node.prev
	} else {
		c.tail = node.prev
	}
	node.prev = nil
	node.next = nil
}

// FileStorageOptions configures WAL segment sizing, bounded LRU cache capacity, and fsync policy.
type FileStorageOptions struct {
	MaxSegmentBytes int64
	EntryCacheCap   int
	SyncPolicy      string // "always" (default, crash-durable) or "none" (skip fsync on Append)
}

// FileStorage is a disk-backed, crash-recoverable, synchronous segmented WAL implementation of Storage.
// All writes to the log, snapshot, and state files are flushed to physical disk via fsync
// before returning (unless SyncPolicy == "none"). Only compact entry metadata (index, term, segment offset)
// and a bounded LRU cache of recent LogEntry payloads are kept in RAM; cold entries are read via pread.
type FileStorage struct {
	mu sync.RWMutex

	dir             string
	maxSegmentBytes int64
	disableSync     bool

	segments  []*walSegment
	segByID   map[uint64]*walSegment
	activeSeg *walSegment

	// meta stores compact per-entry metadata (no payload bytes).
	// meta[0] is the sentinel / snapshot baseline entry (index: baseIndex, term: baseTerm).
	meta []entryMeta

	// Bounded LRU cache of hot LogEntry payloads to avoid holding the entire uncompacted WAL in RAM.
	cache *entryLRUCache

	// Reusable scratch buffer for single-Write batched WAL encoding (zero allocs per Append).
	writeBuf []byte

	// state tracks persistent Raft state (currentTerm, votedFor).
	state HardState

	// snapshot metadata
	snapshotMeta *SnapshotMeta
}

// OpenFileStorage creates or opens a segmented WAL FileStorage in the specified directory.
func OpenFileStorage(dir string) (*FileStorage, error) {
	return OpenFileStorageWithConfig(dir, FileStorageOptions{})
}

// OpenFileStorageWithOptions opens a segmented WAL FileStorage with custom segment size and entry cache capacity.
func OpenFileStorageWithOptions(dir string, maxSegmentBytes int64, entryCacheCap int) (*FileStorage, error) {
	return OpenFileStorageWithConfig(dir, FileStorageOptions{
		MaxSegmentBytes: maxSegmentBytes,
		EntryCacheCap:   entryCacheCap,
	})
}

// OpenFileStorageWithConfig opens a segmented WAL FileStorage with full configuration options.
func OpenFileStorageWithConfig(dir string, opts FileStorageOptions) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create storage directory %s: %w", dir, err)
	}
	maxSegmentBytes := opts.MaxSegmentBytes
	if maxSegmentBytes <= 0 {
		maxSegmentBytes = defaultSegmentBytes
	}

	fs := &FileStorage{
		dir:             dir,
		maxSegmentBytes: maxSegmentBytes,
		disableSync:     opts.SyncPolicy == "none",
		segByID:         make(map[uint64]*walSegment),
		meta:            []entryMeta{{index: 0, term: 0}},
		cache:           newEntryLRUCache(opts.EntryCacheCap),
		writeBuf:        make([]byte, 0, 64*1024),
		state:           HardState{CurrentTerm: 0, VotedFor: NoVote},
	}

	// 1. Recover HardState (currentTerm, votedFor)
	if err := fs.recoverState(); err != nil {
		return nil, fmt.Errorf("failed to recover state: %w", err)
	}

	// 2. Recover Snapshot metadata if present
	if err := fs.recoverSnapshotMeta(); err != nil {
		return nil, fmt.Errorf("failed to recover snapshot meta: %w", err)
	}

	// 3. Recover all WAL segments in order
	if err := fs.recoverSegments(); err != nil {
		fs.closeSegmentsLocked()
		return nil, fmt.Errorf("failed to recover WAL segments: %w", err)
	}

	return fs, nil
}

func (fs *FileStorage) closeSegmentsLocked() {
	for _, seg := range fs.segments {
		if seg.file != nil {
			if seg == fs.activeSeg {
				_ = seg.sealAndClose()
			} else {
				_ = seg.file.Close()
				seg.file = nil
			}
		}
	}
	fs.segments = nil
	clear(fs.segByID)
	fs.activeSeg = nil
}

func (fs *FileStorage) recoverState() error {
	statePath := filepath.Join(fs.dir, stateFileName)
	data, err := os.ReadFile(statePath)
	if os.IsNotExist(err) {
		return fs.persistState(0, NoVote)
	}
	if err != nil {
		return err
	}
	if len(data) != 20 {
		return fmt.Errorf("corrupt state file length: %d", len(data))
	}
	storedCRC := binary.LittleEndian.Uint32(data[0:4])
	if crc32.Checksum(data[4:], crc32cTable) != storedCRC {
		return fmt.Errorf("corrupt state file checksum")
	}
	term := binary.LittleEndian.Uint64(data[4:12])
	votedFor := int(int64(binary.LittleEndian.Uint64(data[12:20])))
	fs.state = HardState{CurrentTerm: term, VotedFor: votedFor}
	return nil
}

func (fs *FileStorage) recoverSnapshotMeta() error {
	metaPath := filepath.Join(fs.dir, snapshotMetaFileName)
	raw, err := os.ReadFile(metaPath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}

	payload, err := decodeChecksummedFile(snapshotMetaMagic, raw)
	if err != nil {
		return fmt.Errorf("corrupt or legacy snapshot metadata: %w", err)
	}

	var meta SnapshotMeta
	if err := json.Unmarshal(payload, &meta); err != nil {
		return fmt.Errorf("failed to unmarshal snapshot metadata: %w", err)
	}

	fs.snapshotMeta = &meta
	fs.meta[0] = entryMeta{
		index: meta.LastIncludedIndex,
		term:  meta.LastIncludedTerm,
	}
	return nil
}

func (fs *FileStorage) recoverSegments() error {
	ids, err := listSegmentIDs(fs.dir)
	if err != nil {
		return err
	}

	if len(ids) == 0 {
		seg, err := openWALSegment(fs.dir, 1, fs.maxSegmentBytes)
		if err != nil {
			return err
		}
		fs.segments = []*walSegment{seg}
		fs.segByID[seg.id] = seg
		fs.activeSeg = seg
		return nil
	}

	baseIndex := fs.meta[0].index
	lenBuf := make([]byte, 4)

	for segIdx, id := range ids {
		seg, err := openWALSegment(fs.dir, id, 0)
		if err != nil {
			return err
		}
		if _, err := seg.file.Seek(0, io.SeekStart); err != nil {
			_ = seg.file.Close()
			return err
		}

		var validOffset int64 = 0
		torn := false

		for {
			_, err := io.ReadFull(seg.file, lenBuf)
			if err == io.EOF {
				break
			}
			if err != nil {
				torn = true
				break
			}

			payloadLen := binary.LittleEndian.Uint32(lenBuf)
			// Zero-filled tail from pre-allocated WAL segment marks clean logical EOF
			if payloadLen == 0 {
				break
			}
			if payloadLen < walHeaderOverhead {
				torn = true
				break
			}

			payload := make([]byte, payloadLen)
			if _, err := io.ReadFull(seg.file, payload); err != nil {
				torn = true
				break
			}

			storedCRC := binary.LittleEndian.Uint32(payload[0:4])
			if crc32.Checksum(payload[4:], crc32cTable) != storedCRC {
				torn = true
				break
			}

			index := binary.LittleEndian.Uint64(payload[4:12])
			term := binary.LittleEndian.Uint64(payload[12:20])
			entryType := EntryType(payload[20])
			dataLen := binary.LittleEndian.Uint32(payload[21:25])

			if uint32(len(payload[25:])) != dataLen {
				torn = true
				break
			}

			if seg.firstIndex == 0 {
				seg.firstIndex = index
			}
			seg.lastIndex = index

			if index > baseIndex {
				expectedIndex := fs.meta[len(fs.meta)-1].index + 1
				if index != expectedIndex {
					torn = true
					break
				}
				recLen := 4 + payloadLen
				fs.meta = append(fs.meta, entryMeta{
					index:  index,
					term:   term,
					segID:  id,
					offset: validOffset,
					recLen: recLen,
				})
				var data []byte
				if dataLen > 0 {
					data = make([]byte, dataLen)
					copy(data, payload[25:25+dataLen])
				}
				// Bounded LRU cache automatically retains only the hottest tail entries.
				fs.cache.put(LogEntry{
					Index: index,
					Term:  term,
					Type:  entryType,
					Data:  data,
				})
			}

			validOffset += 4 + int64(payloadLen)
		}

		if torn {
			if err := seg.truncateTo(validOffset, fs.maxSegmentBytes); err != nil {
				_ = seg.file.Close()
				return err
			}
			// Drop any subsequent segments after a torn segment
			for j := segIdx + 1; j < len(ids); j++ {
				_ = os.Remove(filepath.Join(fs.dir, segmentFileName(ids[j])))
			}
			seg.size = validOffset
			fs.segments = append(fs.segments, seg)
			fs.segByID[seg.id] = seg
			fs.activeSeg = seg
			return nil
		}

		if segIdx == len(ids)-1 && seg.allocated < fs.maxSegmentBytes {
			if err := seg.truncateTo(validOffset, fs.maxSegmentBytes); err != nil {
				_ = seg.file.Close()
				return err
			}
		} else {
			if _, err := seg.file.Seek(validOffset, io.SeekStart); err != nil {
				_ = seg.file.Close()
				return err
			}
			seg.size = validOffset
		}
		fs.segments = append(fs.segments, seg)
		fs.segByID[seg.id] = seg
		fs.activeSeg = seg
	}

	return nil
}

func (fs *FileStorage) rotateSegmentLocked() error {
	if fs.activeSeg != nil {
		if err := fs.activeSeg.seal(); err != nil {
			return err
		}
	}

	nextID := uint64(1)
	if len(fs.segments) > 0 {
		nextID = fs.segments[len(fs.segments)-1].id + 1
	}
	seg, err := openWALSegment(fs.dir, nextID, fs.maxSegmentBytes)
	if err != nil {
		return err
	}
	fs.segments = append(fs.segments, seg)
	fs.segByID[seg.id] = seg
	fs.activeSeg = seg
	return nil
}

// Append synchronously writes one or more log entries to disk in a single batched Write + Sync.
func (fs *FileStorage) Append(entries ...LogEntry) error {
	if len(entries) == 0 {
		return nil
	}

	fs.mu.Lock()
	defer fs.mu.Unlock()

	baseIndex := fs.meta[0].index

	// Check if the first entry conflicts with existing entries and requires truncation
	if entries[0].Index <= fs.meta[len(fs.meta)-1].index {
		if entries[0].Index <= baseIndex {
			return fmt.Errorf("%w: cannot overwrite compacted index %d", ErrIndexOutOfBounds, entries[0].Index)
		}
		if err := fs.truncateLocked(entries[0].Index); err != nil {
			return err
		}
	}

	// Validate contiguity and check for internal conflicts
	expected := fs.meta[len(fs.meta)-1].index + 1
	for _, e := range entries {
		if e.Index != expected {
			return fmt.Errorf("%w: expected index %d, got %d", ErrIndexGap, expected, e.Index)
		}
		expected++
	}

	// Rotate segment if active segment has exceeded maxSegmentBytes
	if fs.activeSeg.size >= fs.maxSegmentBytes {
		if err := fs.rotateSegmentLocked(); err != nil {
			return fmt.Errorf("failed to rotate WAL segment: %w", err)
		}
	}

	seg := fs.activeSeg
	baseOffset := seg.size
	fs.writeBuf = fs.writeBuf[:0]
	pendingMeta := make([]entryMeta, len(entries))

	for i, entry := range entries {
		beforeLen := len(fs.writeBuf)
		recOffset := baseOffset + int64(beforeLen)
		fs.writeBuf = appendEncodedEntry(fs.writeBuf, entry)
		pendingMeta[i] = entryMeta{
			index:  entry.Index,
			term:   entry.Term,
			segID:  seg.id,
			offset: recOffset,
			recLen: uint32(len(fs.writeBuf) - beforeLen),
		}
	}

	if _, err := seg.file.WriteAt(fs.writeBuf, baseOffset); err != nil {
		return fmt.Errorf("failed to write WAL batch: %w", err)
	}
	metrics.WALAppendsTotal.Add(1)
	if !fs.disableSync {
		tSync := time.Now()
		if err := seg.file.Sync(); err != nil {
			return fmt.Errorf("failed to fsync WAL batch: %w", err)
		}
		metrics.WALFsyncCountTotal.Add(1)
		metrics.WALFsyncDurationNs.Add(uint64(time.Since(tSync).Nanoseconds()))
	}

	// Only mutate in-memory metadata index and LRU cache after disk write and fsync succeed.
	fs.meta = append(fs.meta, pendingMeta...)
	for _, entry := range entries {
		fs.cache.put(entry)
	}

	seg.size = baseOffset + int64(len(fs.writeBuf))
	if seg.size > seg.allocated {
		seg.allocated = seg.size
	}
	if seg.firstIndex == 0 {
		seg.firstIndex = entries[0].Index
	}
	seg.lastIndex = entries[len(entries)-1].Index

	return nil
}

// Truncate deletes all log entries from fromIndex onwards (inclusive) synchronously.
func (fs *FileStorage) Truncate(fromIndex uint64) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.truncateLocked(fromIndex)
}

func (fs *FileStorage) truncateLocked(fromIndex uint64) error {
	baseIndex := fs.meta[0].index
	if fromIndex <= baseIndex {
		return fmt.Errorf("%w: cannot truncate at or before baseline index %d", ErrIndexOutOfBounds, baseIndex)
	}

	lastIdx := fs.meta[len(fs.meta)-1].index
	if fromIndex > lastIdx {
		return nil
	}

	sliceIdx := fromIndex - baseIndex
	m := fs.meta[sliceIdx]

	// Find target segment
	targetPos := -1
	for i, seg := range fs.segments {
		if seg.id == m.segID {
			targetPos = i
			break
		}
	}
	if targetPos < 0 {
		return fmt.Errorf("segment %d not found for index %d", m.segID, fromIndex)
	}

	// Remove all segments strictly after targetPos
	for i := len(fs.segments) - 1; i > targetPos; i-- {
		seg := fs.segments[i]
		if seg.file != nil {
			_ = seg.file.Close()
			seg.file = nil
		}
		delete(fs.segByID, seg.id)
		_ = os.Remove(seg.path)
	}
	fs.segments = fs.segments[:targetPos+1]

	// Ensure target segment is open for writing and truncate to m.offset
	targetSeg := fs.segments[targetPos]
	if targetSeg.file == nil {
		f, err := os.OpenFile(targetSeg.path, os.O_RDWR, 0644)
		if err != nil {
			return fmt.Errorf("failed to reopen segment for truncate: %w", err)
		}
		targetSeg.file = f
	}
	if err := targetSeg.truncateTo(m.offset, fs.maxSegmentBytes); err != nil {
		return fmt.Errorf("failed to truncate segment at offset %d: %w", m.offset, err)
	}

	fs.activeSeg = targetSeg
	fs.meta = fs.meta[:sliceIdx]
	fs.cache.deleteFrom(fromIndex)

	if len(fs.meta) > 1 {
		targetSeg.lastIndex = fs.meta[len(fs.meta)-1].index
		if targetSeg.lastIndex < targetSeg.firstIndex {
			targetSeg.firstIndex = 0
			targetSeg.lastIndex = 0
		}
	} else {
		targetSeg.firstIndex = 0
		targetSeg.lastIndex = 0
	}

	return nil
}

func (fs *FileStorage) readEntryLocked(m entryMeta) (LogEntry, error) {
	if entry, ok := fs.cache.get(m.index); ok {
		return entry, nil
	}
	seg, ok := fs.segByID[m.segID]
	if !ok {
		return LogEntry{}, fmt.Errorf("%w: segment %d missing for index %d", ErrEntryNotFound, m.segID, m.index)
	}
	entry, err := seg.readEntryAt(m.offset, m.recLen)
	if err != nil {
		return LogEntry{}, err
	}
	fs.cache.put(entry)
	return entry, nil
}

// GetEntry retrieves the log entry at the given 1-based index (from LRU cache or pread from WAL).
func (fs *FileStorage) GetEntry(index uint64) (*LogEntry, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	baseIndex := fs.meta[0].index
	if index <= baseIndex || index >= baseIndex+uint64(len(fs.meta)) {
		return nil, ErrEntryNotFound
	}
	entry, err := fs.readEntryLocked(fs.meta[index-baseIndex])
	if err != nil {
		return nil, err
	}
	return &entry, nil
}

// GetEntries returns entries in the half-open range [fromIndex, toIndex).
func (fs *FileStorage) GetEntries(fromIndex, toIndex uint64) ([]LogEntry, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	baseIndex := fs.meta[0].index
	if fromIndex <= baseIndex || fromIndex > toIndex || toIndex > baseIndex+uint64(len(fs.meta)) {
		return nil, ErrIndexOutOfBounds
	}

	start := fromIndex - baseIndex
	end := toIndex - baseIndex
	res := make([]LogEntry, end-start)
	for i := start; i < end; i++ {
		entry, err := fs.readEntryLocked(fs.meta[i])
		if err != nil {
			return nil, err
		}
		res[i-start] = entry
	}
	return res, nil
}

// LastLog returns the index and term of the last entry in the log.
func (fs *FileStorage) LastLog() (uint64, uint64, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	last := fs.meta[len(fs.meta)-1]
	return last.index, last.term, nil
}

// Term returns the term of the entry at index.
func (fs *FileStorage) Term(index uint64) (uint64, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	baseIndex := fs.meta[0].index
	if index < baseIndex || index >= baseIndex+uint64(len(fs.meta)) {
		return 0, ErrEntryNotFound
	}
	return fs.meta[index-baseIndex].term, nil
}

// FirstIndex returns the first valid index available in the active log.
func (fs *FileStorage) FirstIndex() uint64 {
	fs.mu.RLock()
	defer fs.mu.RUnlock()
	return fs.meta[0].index + 1
}

// LastIndex returns the last valid index in the log.
func (fs *FileStorage) LastIndex() uint64 {
	fs.mu.RLock()
	defer fs.mu.RUnlock()
	return fs.meta[len(fs.meta)-1].index
}

// CachedEntryCount returns the current number of WAL entries held in the bounded LRU cache.
func (fs *FileStorage) CachedEntryCount() int {
	return fs.cache.len()
}

// SaveState persists currentTerm and votedFor to stable storage synchronously.
func (fs *FileStorage) SaveState(currentTerm uint64, votedFor int) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	if err := fs.persistState(currentTerm, votedFor); err != nil {
		return err
	}
	fs.state = HardState{CurrentTerm: currentTerm, VotedFor: votedFor}
	return nil
}

func (fs *FileStorage) persistState(currentTerm uint64, votedFor int) error {
	var buf [20]byte
	binary.LittleEndian.PutUint64(buf[4:12], currentTerm)
	binary.LittleEndian.PutUint64(buf[12:20], uint64(int64(votedFor)))
	binary.LittleEndian.PutUint32(buf[0:4], crc32.Checksum(buf[4:], crc32cTable))

	tmpPath := filepath.Join(fs.dir, stateFileName+".tmp")
	statePath := filepath.Join(fs.dir, stateFileName)
	return writeAndSync(tmpPath, statePath, buf[:])
}

// GetState returns the current persisted term and votedFor.
func (fs *FileStorage) GetState() (uint64, int, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()
	return fs.state.CurrentTerm, fs.state.VotedFor, nil
}

var (
	snapshotDataMagic = [4]byte{'K', 'S', 'N', 'P'}
	snapshotMetaMagic = [4]byte{'K', 'S', 'M', 'T'}
)

const (
	snapshotEnvelopeVersion uint32 = 2
	snapshotEnvelopeHeader  int    = 12 // [4B magic][4B version][4B crc32c]
)

// EncodeSnapshotFile wraps a v2 snapshot payload in the CRC32C-checksummed KSNP envelope.
func EncodeSnapshotFile(payload []byte) []byte {
	return encodeChecksummedFile(snapshotDataMagic, payload)
}

// WriteSnapshotFile streams the 12-byte CRC32C-checksummed KSNP envelope header followed
// by payload directly to w without allocating a duplicate copy of payload.
func WriteSnapshotFile(w io.Writer, payload []byte) error {
	var hdr [snapshotEnvelopeHeader]byte
	copy(hdr[0:4], snapshotDataMagic[:])
	binary.LittleEndian.PutUint32(hdr[4:8], snapshotEnvelopeVersion)
	binary.LittleEndian.PutUint32(hdr[8:12], crc32.Checksum(payload, crc32cTable))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

// DecodeSnapshotFile verifies the KSNP magic, version 2, and CRC32C checksum, returning the inner payload.
func DecodeSnapshotFile(raw []byte) ([]byte, error) {
	return decodeChecksummedFile(snapshotDataMagic, raw)
}

func encodeChecksummedFile(magic [4]byte, payload []byte) []byte {
	buf := make([]byte, snapshotEnvelopeHeader+len(payload))
	copy(buf[0:4], magic[:])
	binary.LittleEndian.PutUint32(buf[4:8], snapshotEnvelopeVersion)
	binary.LittleEndian.PutUint32(buf[8:12], crc32.Checksum(payload, crc32cTable))
	copy(buf[12:], payload)
	return buf
}

func decodeChecksummedFile(magic [4]byte, raw []byte) ([]byte, error) {
	if len(raw) < snapshotEnvelopeHeader {
		return nil, fmt.Errorf("truncated checksummed snapshot envelope (%d bytes)", len(raw))
	}
	if raw[0] != magic[0] || raw[1] != magic[1] || raw[2] != magic[2] || raw[3] != magic[3] {
		return nil, fmt.Errorf("invalid snapshot file magic (legacy unchecksummed snapshot unsupported)")
	}
	ver := binary.LittleEndian.Uint32(raw[4:8])
	if ver != snapshotEnvelopeVersion {
		return nil, fmt.Errorf("unsupported snapshot envelope version %d (expected %d)", ver, snapshotEnvelopeVersion)
	}
	storedCRC := binary.LittleEndian.Uint32(raw[8:12])
	payload := raw[12:]
	if crc32.Checksum(payload, crc32cTable) != storedCRC {
		return nil, fmt.Errorf("snapshot file checksum mismatch")
	}
	return payload, nil
}

// SaveSnapshot persists checksummed snapshot metadata and data bytes to stable storage synchronously
// and triggers O(1) segment-unlink log compaction up to meta.LastIncludedIndex.
func (fs *FileStorage) SaveSnapshot(meta SnapshotMeta, data []byte) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	// 1. Write checksummed snapshot data atomically first so metadata never points to missing data
	tmpData := filepath.Join(fs.dir, snapshotDataFileName+".tmp")
	finalData := filepath.Join(fs.dir, snapshotDataFileName)
	if err := writeAndSync(tmpData, finalData, encodeChecksummedFile(snapshotDataMagic, data)); err != nil {
		return fmt.Errorf("failed to write snapshot data: %w", err)
	}

	// 2. Write checksummed snapshot metadata atomically
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	tmpMeta := filepath.Join(fs.dir, snapshotMetaFileName+".tmp")
	finalMeta := filepath.Join(fs.dir, snapshotMetaFileName)
	if err := writeAndSync(tmpMeta, finalMeta, encodeChecksummedFile(snapshotMetaMagic, metaBytes)); err != nil {
		return fmt.Errorf("failed to write snapshot meta: %w", err)
	}

	fs.snapshotMeta = &meta

	// 3. O(1) log compaction up to meta.LastIncludedIndex
	return fs.compactLocked(meta.LastIncludedIndex, meta.LastIncludedTerm)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func writeAndSync(tmpPath, finalPath string, data []byte) error {
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return err
	}
	return syncDir(filepath.Dir(finalPath))
}

// GetSnapshot returns the latest persisted snapshot metadata and data, verifying its CRC32C checksum.
func (fs *FileStorage) GetSnapshot() (*SnapshotMeta, []byte, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	if fs.snapshotMeta == nil {
		return nil, nil, nil
	}

	dataPath := filepath.Join(fs.dir, snapshotDataFileName)
	raw, err := os.ReadFile(dataPath)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read snapshot data: %w", err)
	}

	payload, err := decodeChecksummedFile(snapshotDataMagic, raw)
	if err != nil {
		return nil, nil, fmt.Errorf("corrupt or legacy snapshot data: %w", err)
	}

	metaCopy := *fs.snapshotMeta
	return &metaCopy, payload, nil
}

// Compact discards all log entries up through compactIndex (inclusive).
func (fs *FileStorage) Compact(compactIndex uint64) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	baseIndex := fs.meta[0].index
	if compactIndex <= baseIndex {
		return nil
	}
	lastIdx := fs.meta[len(fs.meta)-1].index
	if compactIndex > lastIdx {
		return fmt.Errorf("%w: compact index %d exceeds last log index %d", ErrIndexOutOfBounds, compactIndex, lastIdx)
	}

	compactTerm := fs.meta[compactIndex-baseIndex].term
	return fs.compactLocked(compactIndex, compactTerm)
}

// compactLocked trims in-memory metadata and unlinks fully-compacted WAL segments in O(1)
// without rewriting the active segment.
func (fs *FileStorage) compactLocked(compactIndex, compactTerm uint64) error {
	baseIndex := fs.meta[0].index
	if compactIndex <= baseIndex {
		return nil
	}

	lastIdx := fs.meta[len(fs.meta)-1].index
	var retained []entryMeta
	if compactIndex < lastIdx {
		start := compactIndex - baseIndex + 1
		retained = make([]entryMeta, len(fs.meta[start:]))
		copy(retained, fs.meta[start:])
	}

	// Update in-memory metadata: meta[0] becomes the new baseline sentinel
	newMeta := make([]entryMeta, 1+len(retained))
	newMeta[0] = entryMeta{index: compactIndex, term: compactTerm}
	copy(newMeta[1:], retained)

	fs.meta = newMeta
	fs.cache.deleteUpTo(compactIndex)

	// Unlink all closed segments whose lastIndex <= compactIndex
	unlinked := false
	kept := fs.segments[:0]
	for _, seg := range fs.segments {
		if seg != fs.activeSeg && seg.lastIndex > 0 && seg.lastIndex <= compactIndex {
			if seg.file != nil {
				_ = seg.file.Close()
				seg.file = nil
			}
			delete(fs.segByID, seg.id)
			if err := os.Remove(seg.path); err == nil {
				unlinked = true
			}
			continue
		}
		kept = append(kept, seg)
	}
	fs.segments = kept

	// If even the active segment is completely compacted (no retained entries) and non-empty,
	// rotate to a fresh segment and unlink the old one to reclaim disk space immediately.
	if len(retained) == 0 && fs.activeSeg != nil && fs.activeSeg.size > 0 {
		oldSeg := fs.activeSeg
		if err := fs.rotateSegmentLocked(); err != nil {
			return err
		}
		if oldSeg.file != nil {
			_ = oldSeg.file.Close()
			oldSeg.file = nil
		}
		delete(fs.segByID, oldSeg.id)
		if err := os.Remove(oldSeg.path); err == nil {
			unlinked = true
		}
		// Drop oldSeg from fs.segments
		pruned := fs.segments[:0]
		for _, s := range fs.segments {
			if s != oldSeg {
				pruned = append(pruned, s)
			}
		}
		fs.segments = pruned
	}

	if unlinked {
		if err := syncDir(fs.dir); err != nil {
			return fmt.Errorf("failed to sync WAL directory after compaction: %w", err)
		}
	}

	return nil
}

// Close flushes, trims unused pre-allocated tail, and closes all open WAL segment handles.
func (fs *FileStorage) Close() error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	var firstErr error
	for _, seg := range fs.segments {
		if seg.file == nil {
			continue
		}
		if seg == fs.activeSeg {
			if err := seg.sealAndClose(); err != nil && firstErr == nil {
				firstErr = err
			}
		} else {
			if err := seg.file.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			seg.file = nil
		}
	}
	return firstErr
}
