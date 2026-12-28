package lsm

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
)

const manifestFileName = "MANIFEST"

var manifestMagic = [4]byte{'K', 'M', 'A', 'N'}

// manifestState is the atomically persisted, CRC32C-checksummed catalog of active SSTables
// and MVCC compaction watermark. Open() ONLY loads tables listed here, preventing silent
// data resurrection if a crash occurs mid-unlink after compaction.
type manifestState struct {
	Version      int      `json:"version"`
	NextTableID  uint64   `json:"next_table_id"`
	CompactedRev uint64   `json:"compacted_rev"`
	Tables       []uint64 `json:"tables"` // ordered newest-first
}

func writeManifest(dir string, st manifestState) error {
	st.Version = 1
	payload, err := json.Marshal(st)
	if err != nil {
		return err
	}

	buf := make([]byte, 12+len(payload))
	copy(buf[0:4], manifestMagic[:])
	binary.LittleEndian.PutUint32(buf[4:8], 1)
	binary.LittleEndian.PutUint32(buf[8:12], crc32.Checksum(payload, crc32cTable))
	copy(buf[12:], payload)

	finalPath := filepath.Join(dir, manifestFileName)
	tmpPath := finalPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf); err != nil {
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

func readManifest(dir string) (manifestState, bool, error) {
	path := filepath.Join(dir, manifestFileName)
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return manifestState{}, false, nil
		}
		return manifestState{}, false, err
	}
	if len(raw) < 12 {
		return manifestState{}, false, fmt.Errorf("lsm: truncated MANIFEST (%d bytes)", len(raw))
	}
	if raw[0] != manifestMagic[0] || raw[1] != manifestMagic[1] || raw[2] != manifestMagic[2] || raw[3] != manifestMagic[3] {
		return manifestState{}, false, errors.New("lsm: invalid MANIFEST magic")
	}
	ver := binary.LittleEndian.Uint32(raw[4:8])
	if ver != 1 {
		return manifestState{}, false, fmt.Errorf("lsm: unsupported MANIFEST version %d", ver)
	}
	storedCRC := binary.LittleEndian.Uint32(raw[8:12])
	payload := raw[12:]
	if crc32.Checksum(payload, crc32cTable) != storedCRC {
		return manifestState{}, false, errors.New("lsm: MANIFEST CRC32C mismatch")
	}
	var st manifestState
	if err := json.Unmarshal(payload, &st); err != nil {
		return manifestState{}, false, fmt.Errorf("lsm: corrupt MANIFEST JSON: %w", err)
	}
	return st, true, nil
}
