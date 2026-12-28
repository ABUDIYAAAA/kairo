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
	maxSSTRecordSize = 64 << 20 // 64 MiB safety cap per record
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
	dataCRC     uint32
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
	if kLen < 0 || pos+kLen+37 > len(data) {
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
	if vLen < 0 || pos+vLen > len(data) {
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

func readStreamRecord(br *bufio.Reader) (Record, error) {
	var kLenBuf [4]byte
	if _, err := io.ReadFull(br, kLenBuf[:]); err != nil {
		return Record{}, err
	}
	kLen := int(binary.LittleEndian.Uint32(kLenBuf[:]))
	if kLen < 0 || kLen > maxSSTRecordSize {
		return Record{}, fmt.Errorf("lsm: corrupt record key length %d", kLen)
	}
	kBuf := make([]byte, kLen)
	if _, err := io.ReadFull(br, kBuf); err != nil {
		return Record{}, err
	}
	var meta [37]byte
	if _, err := io.ReadFull(br, meta[:]); err != nil {
		return Record{}, err
	}
	modRev := binary.LittleEndian.Uint64(meta[0:8])
	ver := binary.LittleEndian.Uint64(meta[8:16])
	expAt := int64(binary.LittleEndian.Uint64(meta[16:24]))
	leaseID := binary.LittleEndian.Uint64(meta[24:32])
	tomb := meta[32] != 0
	vLen := int(binary.LittleEndian.Uint32(meta[33:37]))
	if vLen < 0 || vLen > maxSSTRecordSize {
		return Record{}, fmt.Errorf("lsm: corrupt record value length %d", vLen)
	}
	var val string
	if vLen > 0 {
		vBuf := make([]byte, vLen)
		if _, err := io.ReadFull(br, vBuf); err != nil {
			return Record{}, err
		}
		val = string(vBuf)
	}
	return Record{
		Key:         string(kBuf),
		Value:       val,
		Version:     ver,
		ModRevision: modRev,
		ExpiresAt:   expAt,
		LeaseID:     leaseID,
		Tombstone:   tomb,
	}, nil
}

// WriteSSTable atomically writes sorted records (Key ASC, ModRevision DESC) to a new SSTable file.
func WriteSSTable(dir string, id uint64, records []Record) (*SSTable, error) {
	if len(records) == 0 {
		return nil, errors.New("lsm: cannot write empty SSTable")
	}
	idx := 0
	return WriteSSTableStream(dir, id, func() (Record, bool, error) {
		if idx >= len(records) {
			return Record{}, false, nil
		}
		r := records[idx]
		idx++
		return r, true, nil
	})
}

// WriteSSTableStream atomically streams sorted records from next() directly to disk in O(1)
// record buffer memory (used by streaming k-way merge compaction).
func WriteSSTableStream(dir string, id uint64, next func() (Record, bool, error)) (*SSTable, error) {
	finalPath := filepath.Join(dir, sstFileName(id))
	tmpPath := finalPath + ".tmp"

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	bw := bufio.NewWriterSize(f, 128*1024)

	var (
		offset     int64
		dataCRC    uint32
		index      []indexEntry
		uniqueKeys []string
		lastKey    string
		recCount   uint32
		scratch    = make([]byte, 0, 512)
	)

	for {
		r, ok, err := next()
		if err != nil {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return nil, err
		}
		if !ok {
			break
		}
		if recCount%sparseIndexStep == 0 {
			index = append(index, indexEntry{key: r.Key, offset: offset})
		}
		if recCount == 0 || r.Key != lastKey {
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
		recCount++
	}

	if recCount == 0 {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return nil, nil
	}

	indexOffset := offset
	var metaBuf []byte
	metaBuf = binary.LittleEndian.AppendUint32(metaBuf, uint32(len(index)))
	for _, ie := range index {
		metaBuf = binary.LittleEndian.AppendUint32(metaBuf, uint32(len(ie.key)))
		metaBuf = append(metaBuf, ie.key...)
		metaBuf = binary.LittleEndian.AppendUint64(metaBuf, uint64(ie.offset))
	}
	metaBuf = binary.LittleEndian.AppendUint32(metaBuf, uint32(len(lastKey)))
	metaBuf = append(metaBuf, lastKey...)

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
	binary.LittleEndian.PutUint32(footer[16:20], recCount)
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

// OpenSSTable opens an existing immutable SSTable, verifying its footer magic,
// metadata CRC32C (with strict bounds checks), AND streaming dataCRC verification.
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
	storedDataCRC := binary.LittleEndian.Uint32(footer[20:24])
	storedMetaCRC := binary.LittleEndian.Uint32(footer[24:28])
	metaLen := st.Size() - sstFooterSize - indexOffset
	if indexOffset < 0 || indexOffset > st.Size()-sstFooterSize || metaLen < 4 {
		_ = f.Close()
		return nil, fmt.Errorf("lsm: corrupt SSTable offsets in %s", path)
	}

	// Verify dataCRC in bounded 64 KB chunks so bit rot / torn data blocks are caught on Open.
	h := crc32.New(crc32cTable)
	if _, err := io.CopyBuffer(h, io.NewSectionReader(f, 0, indexOffset), make([]byte, 64*1024)); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("lsm: failed to read SSTable data for CRC check in %s: %w", path, err)
	}
	if h.Sum32() != storedDataCRC {
		_ = f.Close()
		return nil, fmt.Errorf("lsm: SSTable data CRC32C mismatch in %s", path)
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
	if pos+4 > len(metaBuf) {
		_ = f.Close()
		return nil, fmt.Errorf("lsm: truncated SSTable index count in %s", path)
	}
	idxCount := int(binary.LittleEndian.Uint32(metaBuf[pos : pos+4]))
	pos += 4
	if idxCount < 0 || idxCount > len(metaBuf)/12+1 {
		_ = f.Close()
		return nil, fmt.Errorf("lsm: corrupt SSTable index count %d in %s", idxCount, path)
	}
	index := make([]indexEntry, idxCount)
	for i := 0; i < idxCount; i++ {
		if pos+4 > len(metaBuf) {
			_ = f.Close()
			return nil, fmt.Errorf("lsm: truncated SSTable index key length in %s", path)
		}
		kLen := int(binary.LittleEndian.Uint32(metaBuf[pos : pos+4]))
		pos += 4
		if kLen < 0 || pos+kLen+8 > len(metaBuf) {
			_ = f.Close()
			return nil, fmt.Errorf("lsm: truncated SSTable index entry in %s", path)
		}
		k := string(metaBuf[pos : pos+kLen])
		pos += kLen
		off := int64(binary.LittleEndian.Uint64(metaBuf[pos : pos+8]))
		pos += 8
		if off < 0 || off > indexOffset {
			_ = f.Close()
			return nil, fmt.Errorf("lsm: invalid SSTable index offset %d in %s", off, path)
		}
		index[i] = indexEntry{key: k, offset: off}
	}
	if pos+4 > len(metaBuf) {
		_ = f.Close()
		return nil, fmt.Errorf("lsm: truncated SSTable maxKey length in %s", path)
	}
	maxKLen := int(binary.LittleEndian.Uint32(metaBuf[pos : pos+4]))
	pos += 4
	if maxKLen < 0 || pos+maxKLen+8 > len(metaBuf) {
		_ = f.Close()
		return nil, fmt.Errorf("lsm: truncated SSTable maxKey/bloom header in %s", path)
	}
	maxKey := string(metaBuf[pos : pos+maxKLen])
	pos += maxKLen
	bloomBits := binary.LittleEndian.Uint32(metaBuf[pos : pos+4])
	pos += 4
	bloomLen := int(binary.LittleEndian.Uint32(metaBuf[pos : pos+4]))
	pos += 4
	if bloomLen < 0 || pos+bloomLen > len(metaBuf) {
		_ = f.Close()
		return nil, fmt.Errorf("lsm: truncated SSTable bloom filter in %s", path)
	}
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
		dataCRC:     storedDataCRC,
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

	idx := sort.Search(len(s.index), func(i int) bool {
		return s.index[i].key > key
	}) - 1
	if idx < 0 {
		return Record{}, false, nil
	}

	startOff := s.index[idx].offset
	endIdx := idx + 1
	for endIdx < len(s.index) && s.index[endIdx].key <= key {
		endIdx++
	}
	endOff := s.dataEnd
	if endIdx < len(s.index) {
		endOff = s.index[endIdx].offset
	}

	br := bufio.NewReaderSize(io.NewSectionReader(s.file, startOff, endOff-startOff), 32*1024)
	for {
		rec, err := readStreamRecord(br)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return Record{}, false, nil
			}
			return Record{}, false, err
		}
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

// SSTableIterator streams records in [startKey, endKey) using a bounded 64 KB buffer
// (never loading the entire SSTable into RAM).
type SSTableIterator struct {
	br       *bufio.Reader
	startKey string
	endKey   string
	curr     Record
	valid    bool
	err      error
}

// NewIterator opens a bounded streaming iterator positioned at the first record >= startKey.
func (s *SSTable) NewIterator(startKey, endKey string) *SSTableIterator {
	it := &SSTableIterator{startKey: startKey, endKey: endKey}
	if len(s.index) == 0 {
		return it
	}
	if endKey != "" && s.minKey >= endKey {
		return it
	}
	if startKey != "" && s.maxKey < startKey {
		return it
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
	it.br = bufio.NewReaderSize(io.NewSectionReader(s.file, startOff, s.dataEnd-startOff), 64*1024)
	it.Next()
	return it
}

func (it *SSTableIterator) Next() bool {
	if it.br == nil || it.err != nil {
		it.valid = false
		return false
	}
	for {
		rec, err := readStreamRecord(it.br)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				it.err = err
			}
			it.valid = false
			return false
		}
		if it.startKey != "" && rec.Key < it.startKey {
			continue
		}
		if it.endKey != "" && rec.Key >= it.endKey {
			it.valid = false
			return false
		}
		it.curr = rec
		it.valid = true
		return true
	}
}

func (it *SSTableIterator) Valid() bool    { return it.valid }
func (it *SSTableIterator) Record() Record { return it.curr }
func (it *SSTableIterator) Err() error     { return it.err }

// Close closes the underlying SSTable file descriptor.
func (s *SSTable) Close() error {
	if s.file != nil {
		return s.file.Close()
	}
	return nil
}
