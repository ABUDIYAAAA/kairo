package lsm

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

const lsmWALFileName = "lsm.wal"

// lsmWAL is a lightweight CRC32C-verified append-only log that protects the active
// MemTable's MVCC history against crashes before an SSTable flush + MANIFEST commit.
type lsmWAL struct {
	path string
	file *os.File
	buf  []byte
}

func openLSMWAL(dir string) (*lsmWAL, []Record, error) {
	path := filepath.Join(dir, lsmWALFileName)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, nil, err
	}

	var replayed []Record
	br := bufio.NewReaderSize(f, 64*1024)
	var validOffset int64
	var hdr [8]byte
	for {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			_ = f.Close()
			return nil, nil, err
		}
		recLen := binary.LittleEndian.Uint32(hdr[0:4])
		storedCRC := binary.LittleEndian.Uint32(hdr[4:8])
		if recLen == 0 || recLen > 64<<20 {
			break // torn tail frame
		}
		payload := make([]byte, recLen)
		if _, err := io.ReadFull(br, payload); err != nil {
			break // torn tail frame
		}
		if crc32.Checksum(payload, crc32cTable) != storedCRC {
			break // torn tail frame
		}
		rec, _, decErr := decodeRecord(payload, 0)
		if decErr != nil {
			break
		}
		replayed = append(replayed, rec)
		validOffset += 8 + int64(recLen)
	}

	// Truncate any torn tail bytes and seek to validOffset.
	if err := f.Truncate(validOffset); err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if _, err := f.Seek(validOffset, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, nil, err
	}

	return &lsmWAL{
		path: path,
		file: f,
		buf:  make([]byte, 0, 512),
	}, replayed, nil
}

func (w *lsmWAL) Append(rec Record) error {
	payload := encodeRecord(w.buf[:0], rec)
	w.buf = payload
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[4:8], crc32.Checksum(payload, crc32cTable))
	if _, err := w.file.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.file.Write(payload); err != nil {
		return err
	}
	return nil
}

func (w *lsmWAL) Reset() error {
	if err := w.file.Truncate(0); err != nil {
		return err
	}
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	return w.file.Sync()
}

func (w *lsmWAL) Close() error {
	if w.file != nil {
		_ = w.file.Sync()
		return w.file.Close()
	}
	return nil
}
