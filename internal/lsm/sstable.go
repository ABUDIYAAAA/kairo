package lsm

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
)

var (
	sstMagic    = [4]byte{'K', 'L', 'S', 'M'}
	crc32cTable = crc32.MakeTable(crc32.Castagnoli)
)

const (
	sstFooterSize    = 32 // [8B indexOff][8B bloomOff][4B recCount][4B dataCRC][4B metaCRC][4B magic]
	sparseIndexStep  = 32
	bloomBitsPerKey  = 10
	sstFileExtension = ".sst"
)

// Record is a single MVCC versioned key-value entry or tombstone stored in the LSM tree.
type Record struct {
	Key         string
	Value       string
	Version     uint64
	ModRevision uint64
	ExpiresAt   int64
	LeaseID     uint64
	Tombstone   bool
}

type indexEntry struct {
	key    string
	offset int64
}

// SSTable is an immutable, CRC32C-verified, Bloom-filtered sorted string table on disk.
type SSTable struct {
	id          uint64
	path        string
	file        *os.File
	dataEnd     int64
	recordCount uint32
	index       []indexEntry
	bloom       []byte
	bloomBits   uint32
	minKey      string
	maxKey      string
}

func sstFileName(id uint64) string {
	return fmt.Sprintf("%016d%s", id, sstFileExtension)
}

func bloomHashes(key string) (uint32, uint32) {
	var h1 uint32 = 2166136261
	var h2 uint32 = 0x9e3779b9
	for i := 0; i < len(key); i++ {
		c := uint32(key[i])
		h1 ^= c
		h1 *= 16777619
		h2 = (h2 << 5) + h2 + c
	}
	if h2 == 0 {
		h2 = 0x27d4eb2d
	}
	return h1, h2
}

func buildBloom(keys []string) ([]byte, uint32) {
	bits := uint32(len(keys) * bloomBitsPerKey)
	if bits < 64 {
		bits = 64
	}
	byteLen := (bits + 7) / 8
	bits = byteLen * 8
	filter := make([]byte, byteLen)
	for _, k := range keys {
		h1, h2 := bloomHashes(k)
		for i := uint32(0); i < 7; i++ {
			pos := (h1 + i*h2) % bits
			filter[pos/8] |= 1 << (pos % 8)
		}
	}
	return filter, bits
}

func (s *SSTable) mayContain(key string) bool {
	if s.bloomBits == 0 || len(s.bloom) == 0 {
		return true
	}
	if key < s.minKey || key > s.maxKey {
		return false
	}
	h1, h2 := bloomHashes(key)
	for i := uint32(0); i < 7; i++ {
		pos := (h1 + i*h2) % s.bloomBits
		if s.bloom[pos/8]&(1<<(pos%8)) == 0 {
			return false
		}
	}
	return true
}

func encodeRecord(buf []byte, r Record) []byte {
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(r.Key)))
	buf = append(buf, r.Key...)
	buf = binary.LittleEndian.AppendUint64(buf, r.ModRevision)
	buf = binary.LittleEndian.AppendUint64(buf, r.Version)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(r.ExpiresAt))
	buf = binary.LittleEndian.AppendUint64(buf, r.LeaseID)
	if r.Tombstone {
		buf = append(buf, 1)
	} else {
		buf = append(buf, 0)
	}
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(r.Value)))
	buf = append(buf, r.Value...)
	return buf
}

func decodeRecord(data []byte, pos int) (Record, int, error) {
	if pos+4 > len(data) {
		return Record{}, pos, io.ErrUnexpectedEOF
	}
	kLen := int(binary.LittleEndian.Uint32(data[pos : pos+4]))
	pos += 4
	if pos+kLen+37 > len(data) {
		return Record{}, pos, io.ErrUnexpectedEOF
	}
	key := string(data[pos : pos+kLen])
	pos += kLen
	modRev := binary.LittleEndian.Uint64(data[pos : pos+8])
	ver := binary.LittleEndian.Uint64(data[pos+8 : pos+16])
	expAt := int64(binary.LittleEndian.Uint64(data[pos+16 : pos+24]))
	leaseID := binary.LittleEndian.Uint64(data[pos+24 : pos+32])
	tomb := data[pos+32] != 0
	vLen := int(binary.LittleEndian.Uint32(data[pos+33 : pos+37]))
	pos += 37
	if pos+vLen > len(data) {
		return Record{}, pos, io.ErrUnexpectedEOF
	}
	val := string(data[pos : pos+vLen])
	pos += vLen
	return Record{
		Key:         key,
		Value:       val,
		Version:     ver,
		ModRevision: modRev,
		ExpiresAt:   expAt,
		LeaseID:     leaseID,
		Tombstone:   tomb,
	}, pos, nil
}

// WriteSSTable atomically writes sorted records (Key ASC, ModRevision DESC) to a new SSTable file.
func WriteSSTable(dir string, id uint64, records []Record) (*SSTable, error) {
	if len(records) == 0 {
		return nil, errors.New("lsm: cannot write empty SSTable")
	}

	finalPath := filepath.Join(dir, sstFileName(id))
	tmpPath := finalPath + ".tmp"

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	bw := bufio.NewWriterSize(f, 128*1024)

	var (
		offset      int64
		dataCRC     uint32
		index       []indexEntry
		uniqueKeys  = make([]string, 0, len(records))
		lastKey     string
		scratch     = make([]byte, 0, 512)
	)

	for i, r := range records {
		if i%sparseIndexStep == 0 {
			index = append(index, indexEntry{key: r.Key, offset: offset})
		}
		if i == 0 || r.Key != lastKey {
			uniqueKeys = append(uniqueKeys, r.Key)
			lastKey = r.Key
		}
		scratch = encodeRecord(scratch[:0], r)
		dataCRC = crc32.Update(dataCRC, crc32cTable, scratch)
		if _, err := bw.Write(scratch); err != nil {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return nil, err
		}
		offset += int64(len(scratch))
	}

	indexOffset := offset
	var metaBuf []byte
	metaBuf = binary.LittleEndian.AppendUint32(metaBuf, uint32(len(index)))
	for _, ie := range index {
		metaBuf = binary.LittleEndian.AppendUint32(metaBuf, uint32(len(ie.key)))
		metaBuf = append(metaBuf, ie.key...)
		metaBuf = binary.LittleEndian.AppendUint64(metaBuf, uint64(ie.offset))
	}
	// Store maxKey in metadata for fast range/point bounds checks.
	maxKey := records[len(records)-1].Key
	metaBuf = binary.LittleEndian.AppendUint32(metaBuf, uint32(len(maxKey)))
	metaBuf = append(metaBuf, maxKey...)

	bloomOffset := indexOffset + int64(len(metaBuf))
	bloom, bloomBits := buildBloom(uniqueKeys)
	metaBuf = binary.LittleEndian.AppendUint32(metaBuf, bloomBits)
	metaBuf = binary.LittleEndian.AppendUint32(metaBuf, uint32(len(bloom)))
	metaBuf = append(metaBuf, bloom...)

	metaCRC := crc32.Checksum(metaBuf, crc32cTable)
	if _, err := bw.Write(metaBuf); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return nil, err
	}

	var footer [sstFooterSize]byte
	binary.LittleEndian.PutUint64(footer[0:8], uint64(indexOffset))
	binary.LittleEndian.PutUint64(footer[8:16], uint64(bloomOffset))
	binary.LittleEndian.PutUint32(footer[16:20], uint32(len(records)))
	binary.LittleEndian.PutUint32(footer[20:24], dataCRC)
	binary.LittleEndian.PutUint32(footer[24:28], metaCRC)
	copy(footer[28:32], sstMagic[:])

	if _, err := bw.Write(footer[:]); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if d, derr := os.Open(dir); derr == nil {
		_ = d.Sync()
		_ = d.Close()
	}

	return OpenSSTable(finalPath, id)
}

// OpenSSTable opens an existing immutable SSTable, verifying its footer magic and metadata CRC32C.
func OpenSSTable(path string, id uint64) (*SSTable, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if st.Size() < sstFooterSize {
		_ = f.Close()
		return nil, fmt.Errorf("lsm: truncated SSTable %s", path)
	}

	var footer [sstFooterSize]byte
	if _, err := f.ReadAt(footer[:], st.Size()-sstFooterSize); err != nil {
		_ = f.Close()
		return nil, err
	}
	if footer[28] != sstMagic[0] || footer[29] != sstMagic[1] || footer[30] != sstMagic[2] || footer[31] != sstMagic[3] {
		_ = f.Close()
		return nil, fmt.Errorf("lsm: invalid SSTable magic in %s", path)
	}

	indexOffset := int64(binary.LittleEndian.Uint64(footer[0:8]))
	recCount := binary.LittleEndian.Uint32(footer[16:20])
	storedMetaCRC := binary.LittleEndian.Uint32(footer[24:28])
	metaLen := st.Size() - sstFooterSize - indexOffset
	if indexOffset < 0 || metaLen < 4 {
		_ = f.Close()
		return nil, fmt.Errorf("lsm: corrupt SSTable offsets in %s", path)
	}

	metaBuf := make([]byte, metaLen)
	if _, err := f.ReadAt(metaBuf, indexOffset); err != nil {
		_ = f.Close()
		return nil, err
	}
	if crc32.Checksum(metaBuf, crc32cTable) != storedMetaCRC {
		_ = f.Close()
		return nil, fmt.Errorf("lsm: SSTable metadata CRC mismatch in %s", path)
	}

	pos := 0
	idxCount := int(binary.LittleEndian.Uint32(metaBuf[pos : pos+4]))
	pos += 4
	index := make([]indexEntry, idxCount)
	for i := 0; i < idxCount; i++ {
		kLen := int(binary.LittleEndian.Uint32(metaBuf[pos : pos+4]))
		pos += 4
		k := string(metaBuf[pos : pos+kLen])
		pos += kLen
		off := int64(binary.LittleEndian.Uint64(metaBuf[pos : pos+8]))
		pos += 8
		index[i] = indexEntry{key: k, offset: off}
	}
	maxKLen := int(binary.LittleEndian.Uint32(metaBuf[pos : pos+4]))
	pos += 4
	maxKey := string(metaBuf[pos : pos+maxKLen])
	pos += maxKLen
	bloomBits := binary.LittleEndian.Uint32(metaBuf[pos : pos+4])
	pos += 4
	bloomLen := int(binary.LittleEndian.Uint32(metaBuf[pos : pos+4]))
	pos += 4
	bloom := append([]byte(nil), metaBuf[pos:pos+bloomLen]...)

	var minKey string
	if len(index) > 0 {
		minKey = index[0].key
	}

	return &SSTable{
		id:          id,
		path:        path,
		file:        f,
		dataEnd:     indexOffset,
		recordCount: recCount,
		index:       index,
		bloom:       bloom,
		bloomBits:   bloomBits,
		minKey:      minKey,
		maxKey:      maxKey,
	}, nil
}

// GetAt searches this SSTable for the newest version of key with ModRevision <= maxRev
// (or any revision if maxRev == 0). Uses the Bloom filter and sparse index for bounded pread.
func (s *SSTable) GetAt(key string, maxRev uint64) (Record, bool, error) {
	if !s.mayContain(key) || len(s.index) == 0 {
		return Record{}, false, nil
	}

	// Find the last index entry with ie.key <= key.
	idx := sort.Search(len(s.index), func(i int) bool {
		return s.index[i].key > key
	}) - 1
	if idx < 0 {
		return Record{}, false, nil
	}

	// Scan from index[idx].offset until we pass key (handles keys with >32 MVCC versions spanning blocks).
	startOff := s.index[idx].offset
	endIdx := idx + 1
	for endIdx < len(s.index) && s.index[endIdx].key <= key {
		endIdx++
	}
	var endOff int64
	if endIdx < len(s.index) {
		endOff = s.index[endIdx].offset
	} else {
		endOff = s.dataEnd
	}

	buf := make([]byte, endOff-startOff)
	if _, err := s.file.ReadAt(buf, startOff); err != nil {
		return Record{}, false, err
	}

	pos := 0
	for pos < len(buf) {
		rec, nextPos, err := decodeRecord(buf, pos)
		if err != nil {
			return Record{}, false, err
		}
		pos = nextPos
		if rec.Key < key {
			continue
		}
		if rec.Key > key {
			break
		}
		if maxRev == 0 || rec.ModRevision <= maxRev {
			return rec, true, nil
		}
	}
	return Record{}, false, nil
}

// ScanRange iterates all records in [startKey, endKey) (empty endKey = unbounded) in sorted order.
func (s *SSTable) ScanRange(startKey, endKey string, fn func(Record) bool) error {
	if len(s.index) == 0 {
		return nil
	}
	if endKey != "" && s.minKey >= endKey {
		return nil
	}
	if startKey != "" && s.maxKey < startKey {
		return nil
	}

	startOff := int64(0)
	if startKey != "" {
		idx := sort.Search(len(s.index), func(i int) bool {
			return s.index[i].key > startKey
		}) - 1
		if idx > 0 {
			startOff = s.index[idx].offset
		}
	}

	buf := make([]byte, s.dataEnd-startOff)
	if _, err := s.file.ReadAt(buf, startOff); err != nil {
		return err
	}
	pos := 0
	for pos < len(buf) {
		rec, nextPos, err := decodeRecord(buf, pos)
		if err != nil {
			return err
		}
		pos = nextPos
		if startKey != "" && rec.Key < startKey {
			continue
		}
		if endKey != "" && rec.Key >= endKey {
			break
		}
		if !fn(rec) {
			break
		}
	}
	return nil
}

// Close closes the underlying SSTable file descriptor.
func (s *SSTable) Close() error {
	if s.file != nil {
		return s.file.Close()
	}
	return nil
}
