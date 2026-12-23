package storage

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const (
	walSegmentExt       = ".wal"
	defaultSegmentBytes = 64 * 1024 * 1024 // 64 MB per WAL segment
	// WAL record layout:
	// [4B payloadLen][4B crc32c][8B index][8B term][1B entryType][4B dataLen][data...]
	// payloadLen = 4 + 8 + 8 + 1 + 4 + dataLen = 25 + dataLen
	walHeaderOverhead = 25
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

type walSegment struct {
	id         uint64
	path       string
	file       *os.File
	size       int64
	firstIndex uint64
	lastIndex  uint64
}

type entryLocation struct {
	segID  uint64
	offset int64
}

func segmentFileName(id uint64) string {
	return fmt.Sprintf("%016d%s", id, walSegmentExt)
}

func parseSegmentID(name string) (uint64, bool) {
	if !strings.HasSuffix(name, walSegmentExt) {
		return 0, false
	}
	base := strings.TrimSuffix(name, walSegmentExt)
	id, err := strconv.ParseUint(base, 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}

func listSegmentIDs(dir string) ([]uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var ids []uint64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if id, ok := parseSegmentID(e.Name()); ok {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

// appendEncodedEntry appends a single WAL record into dst without allocating if cap suffices.
func appendEncodedEntry(dst []byte, e LogEntry) []byte {
	dataLen := len(e.Data)
	payloadLen := walHeaderOverhead + dataLen
	recLen := 4 + payloadLen

	start := len(dst)
	if cap(dst)-start < recLen {
		grown := make([]byte, start+recLen, (start+recLen)*2)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+recLen]
	}

	b := dst[start:]
	binary.LittleEndian.PutUint32(b[0:4], uint32(payloadLen))
	binary.LittleEndian.PutUint64(b[8:16], e.Index)
	binary.LittleEndian.PutUint64(b[16:24], e.Term)
	b[24] = byte(e.Type)
	binary.LittleEndian.PutUint32(b[25:29], uint32(dataLen))
	copy(b[29:], e.Data)

	checksum := crc32.Checksum(b[8:], crc32cTable)
	binary.LittleEndian.PutUint32(b[4:8], checksum)
	return dst
}

// openWALSegment opens or creates a WAL segment file for read/write.
func openWALSegment(dir string, id uint64) (*walSegment, error) {
	p := filepath.Join(dir, segmentFileName(id))
	f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &walSegment{
		id:   id,
		path: p,
		file: f,
		size: fi.Size(),
	}, nil
}

func (s *walSegment) truncateTo(offset int64) error {
	if err := s.file.Truncate(offset); err != nil {
		return err
	}
	if _, err := s.file.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	s.size = offset
	return s.file.Sync()
}
