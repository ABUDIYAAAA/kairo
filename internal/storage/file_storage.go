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
)

const (
	stateFileName        = "state.bin"
	snapshotMetaFileName = "snapshot.meta"
	snapshotDataFileName = "snapshot.dat"
)

// FileStorage is a disk-backed, crash-recoverable, synchronous segmented WAL implementation of Storage.
// All writes to the log, snapshot, and state files are flushed to physical disk via fsync
// before returning, ensuring strict adherence to Raft persistence invariants while batching
// into a single Write + Sync syscall per Append call and performing O(1) segment-unlink compaction.
type FileStorage struct {
	mu sync.RWMutex

	dir             string
	maxSegmentBytes int64

	segments  []*walSegment
	activeSeg *walSegment

	// entries stores in-memory cached entries for O(1) reads.
	// entries[0] is the sentinel / snapshot baseline entry (Index: baseIndex, Term: baseTerm).
	entries []LogEntry

	// locs tracks the segment ID and byte offset where each entry begins.
	locs []entryLocation

	// Reusable scratch buffer for single-Write batched WAL encoding (zero allocs per Append).
	writeBuf []byte

	// state tracks persistent Raft state (currentTerm, votedFor).
	state HardState

	// snapshot metadata
	snapshotMeta *SnapshotMeta
}

// OpenFileStorage creates or opens a segmented WAL FileStorage in the specified directory.
func OpenFileStorage(dir string) (*FileStorage, error) {
	return openFileStorageWithSegmentSize(dir, defaultSegmentBytes)
}

func openFileStorageWithSegmentSize(dir string, maxSegmentBytes int64) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create storage directory %s: %w", dir, err)
	}
	if maxSegmentBytes <= 0 {
		maxSegmentBytes = defaultSegmentBytes
	}

	fs := &FileStorage{
		dir:             dir,
		maxSegmentBytes: maxSegmentBytes,
		entries:         []LogEntry{{Index: 0, Term: 0, Data: nil}},
		locs:            []entryLocation{{segID: 0, offset: 0}},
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
			_ = seg.file.Close()
			seg.file = nil
		}
	}
	fs.segments = nil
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
	fs.entries[0] = LogEntry{
		Index: meta.LastIncludedIndex,
		Term:  meta.LastIncludedTerm,
		Data:  nil,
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
		fs.activeSeg = seg
		return nil
	}

	baseIndex := fs.entries[0].Index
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
				expectedIndex := fs.entries[len(fs.entries)-1].Index + 1
				if index != expectedIndex {
					torn = true
					break
				}
				var data []byte
				if dataLen > 0 {
					data = make([]byte, dataLen)
					copy(data, payload[25:25+dataLen])
				}
				fs.locs = append(fs.locs, entryLocation{segID: id, offset: validOffset})
				fs.entries = append(fs.entries, LogEntry{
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
		fs.activeSeg = seg
	}

	// Keep only active segment's file handle open for writes; closed segments are read-only (already in memory)
	for i := 0; i < len(fs.segments)-1; i++ {
		if fs.segments[i].file != nil {
			_ = fs.segments[i].file.Close()
			fs.segments[i].file = nil
		}
	}

	return nil
}

func (fs *FileStorage) rotateSegmentLocked() error {
	if fs.activeSeg != nil {
		if err := fs.activeSeg.sealAndClose(); err != nil {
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

	baseIndex := fs.entries[0].Index

	// Check if the first entry conflicts with existing entries and requires truncation
	if entries[0].Index <= fs.entries[len(fs.entries)-1].Index {
		if entries[0].Index <= baseIndex {
			return fmt.Errorf("%w: cannot overwrite compacted index %d", ErrIndexOutOfBounds, entries[0].Index)
		}
		if err := fs.truncateLocked(entries[0].Index); err != nil {
			return err
		}
	}

	// Validate contiguity and check for internal conflicts
	expected := fs.entries[len(fs.entries)-1].Index + 1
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
	pendingLocs := make([]entryLocation, len(entries))

	for i, entry := range entries {
		recOffset := baseOffset + int64(len(fs.writeBuf))
		fs.writeBuf = appendEncodedEntry(fs.writeBuf, entry)
		pendingLocs[i] = entryLocation{segID: seg.id, offset: recOffset}
	}

	if _, err := seg.file.WriteAt(fs.writeBuf, baseOffset); err != nil {
		return fmt.Errorf("failed to write WAL batch: %w", err)
	}
	if err := seg.file.Sync(); err != nil {
		return fmt.Errorf("failed to fsync WAL batch: %w", err)
	}

	// Only mutate in-memory log index after disk write and fsync succeed.
	fs.locs = append(fs.locs, pendingLocs...)
	fs.entries = append(fs.entries, entries...)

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
	baseIndex := fs.entries[0].Index
	if fromIndex <= baseIndex {
		return fmt.Errorf("%w: cannot truncate at or before baseline index %d", ErrIndexOutOfBounds, baseIndex)
	}

	lastIdx := fs.entries[len(fs.entries)-1].Index
	if fromIndex > lastIdx {
		return nil
	}

	sliceIdx := fromIndex - baseIndex
	loc := fs.locs[sliceIdx]

	// Find target segment
	targetPos := -1
	for i, seg := range fs.segments {
		if seg.id == loc.segID {
			targetPos = i
			break
		}
	}
	if targetPos < 0 {
		return fmt.Errorf("segment %d not found for index %d", loc.segID, fromIndex)
	}

	// Remove all segments strictly after targetPos
	for i := len(fs.segments) - 1; i > targetPos; i-- {
		seg := fs.segments[i]
		if seg.file != nil {
			_ = seg.file.Close()
			seg.file = nil
		}
		_ = os.Remove(seg.path)
	}
	fs.segments = fs.segments[:targetPos+1]

	// Ensure target segment is open for writing and truncate to loc.offset
	targetSeg := fs.segments[targetPos]
	if targetSeg.file == nil {
		f, err := os.OpenFile(targetSeg.path, os.O_RDWR, 0644)
		if err != nil {
			return fmt.Errorf("failed to reopen segment for truncate: %w", err)
		}
		targetSeg.file = f
	}
	if err := targetSeg.truncateTo(loc.offset, fs.maxSegmentBytes); err != nil {
		return fmt.Errorf("failed to truncate segment at offset %d: %w", loc.offset, err)
	}

	fs.activeSeg = targetSeg
	fs.entries = fs.entries[:sliceIdx]
	fs.locs = fs.locs[:sliceIdx]

	if len(fs.entries) > 1 {
		targetSeg.lastIndex = fs.entries[len(fs.entries)-1].Index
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

// GetEntry retrieves the log entry at the given 1-based index.
func (fs *FileStorage) GetEntry(index uint64) (*LogEntry, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	baseIndex := fs.entries[0].Index
	if index <= baseIndex || index >= baseIndex+uint64(len(fs.entries)) {
		return nil, ErrEntryNotFound
	}
	entry := fs.entries[index-baseIndex]
	return &entry, nil
}

// GetEntries returns entries in the half-open range [fromIndex, toIndex).
func (fs *FileStorage) GetEntries(fromIndex, toIndex uint64) ([]LogEntry, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	baseIndex := fs.entries[0].Index
	if fromIndex <= baseIndex || fromIndex > toIndex || toIndex > baseIndex+uint64(len(fs.entries)) {
		return nil, ErrIndexOutOfBounds
	}

	start := fromIndex - baseIndex
	end := toIndex - baseIndex
	res := make([]LogEntry, end-start)
	copy(res, fs.entries[start:end])
	return res, nil
}

// LastLog returns the index and term of the last entry in the log.
func (fs *FileStorage) LastLog() (uint64, uint64, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	last := fs.entries[len(fs.entries)-1]
	return last.Index, last.Term, nil
}

// Term returns the term of the entry at index.
func (fs *FileStorage) Term(index uint64) (uint64, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	baseIndex := fs.entries[0].Index
	if index < baseIndex || index >= baseIndex+uint64(len(fs.entries)) {
		return 0, ErrEntryNotFound
	}
	return fs.entries[index-baseIndex].Term, nil
}

// FirstIndex returns the first valid index available in the active log.
func (fs *FileStorage) FirstIndex() uint64 {
	fs.mu.RLock()
	defer fs.mu.RUnlock()
	return fs.entries[0].Index + 1
}

// LastIndex returns the last valid index in the log.
func (fs *FileStorage) LastIndex() uint64 {
	fs.mu.RLock()
	defer fs.mu.RUnlock()
	return fs.entries[len(fs.entries)-1].Index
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
	snapshotEnvelopeHeader         = 12 // [4B magic][4B version][4B crc32c]
)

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

	baseIndex := fs.entries[0].Index
	if compactIndex <= baseIndex {
		return nil
	}
	lastIdx := fs.entries[len(fs.entries)-1].Index
	if compactIndex > lastIdx {
		return fmt.Errorf("%w: compact index %d exceeds last log index %d", ErrIndexOutOfBounds, compactIndex, lastIdx)
	}

	compactTerm := fs.entries[compactIndex-baseIndex].Term
	return fs.compactLocked(compactIndex, compactTerm)
}

// compactLocked trims in-memory entries and unlinks fully-compacted WAL segments in O(1)
// without rewriting the active segment.
func (fs *FileStorage) compactLocked(compactIndex, compactTerm uint64) error {
	baseIndex := fs.entries[0].Index
	if compactIndex <= baseIndex {
		return nil
	}

	lastIdx := fs.entries[len(fs.entries)-1].Index
	var retained []LogEntry
	var retainedLocs []entryLocation
	if compactIndex < lastIdx {
		start := compactIndex - baseIndex + 1
		retained = make([]LogEntry, len(fs.entries[start:]))
		copy(retained, fs.entries[start:])
		retainedLocs = make([]entryLocation, len(fs.locs[start:]))
		copy(retainedLocs, fs.locs[start:])
	}

	// Update in-memory entries: entries[0] becomes the new baseline sentinel
	newEntries := make([]LogEntry, 1+len(retained))
	newEntries[0] = LogEntry{Index: compactIndex, Term: compactTerm}
	copy(newEntries[1:], retained)

	newLocs := make([]entryLocation, 1+len(retainedLocs))
	copy(newLocs[1:], retainedLocs)

	fs.entries = newEntries
	fs.locs = newLocs

	// Unlink all closed segments whose lastIndex <= compactIndex
	unlinked := false
	kept := fs.segments[:0]
	for _, seg := range fs.segments {
		if seg != fs.activeSeg && seg.lastIndex > 0 && seg.lastIndex <= compactIndex {
			if seg.file != nil {
				_ = seg.file.Close()
				seg.file = nil
			}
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

// Close flushes, trims unused pre-allocated tail, and closes the active WAL segment handle.
func (fs *FileStorage) Close() error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	if fs.activeSeg != nil {
		return fs.activeSeg.sealAndClose()
	}
	return nil
}
