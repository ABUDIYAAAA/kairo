package wire

import (
	"encoding/binary"
	"errors"
	"io"
)

var HandshakeMagic = [4]byte{'K', 'R', 'P', '1'}

const (
	OpGet        byte = 1
	OpPut        byte = 2
	OpDelete     byte = 3
	OpPing       byte = 4
	OpScanPrefix byte = 5
)

const (
	StatusOK              byte = 0
	StatusNotFound        byte = 1
	StatusNotLeader       byte = 2
	StatusVersionMismatch byte = 3
	StatusMemoryLimit     byte = 4
	StatusUnauthorized    byte = 5
	StatusError           byte = 6
)

const (
	GetFlagStale byte = 1 << 0

	PutFlagExpectedVersion byte = 1 << 0
)

// Request frame header: [4B payloadLen][8B reqID][1B opCode] = 13 bytes
// Response frame header: [4B payloadLen][8B reqID][1B statusCode] = 13 bytes
const FrameHeaderSize = 13

func WriteFrame(w io.Writer, reqID uint64, code byte, payload []byte) error {
	var hdr [FrameHeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint64(hdr[4:12], reqID)
	hdr[12] = code
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func ReadFrame(r io.Reader) (uint64, byte, []byte, error) {
	var hdr [FrameHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, 0, nil, err
	}
	pLen := binary.LittleEndian.Uint32(hdr[0:4])
	reqID := binary.LittleEndian.Uint64(hdr[4:12])
	code := hdr[12]

	var payload []byte
	if pLen > 0 {
		payload = make([]byte, pLen)
		if _, err := io.ReadFull(r, payload); err != nil {
			return 0, 0, nil, err
		}
	}
	return reqID, code, payload, nil
}

// WriteHandshake writes the once-per-connection auth handshake.
// The trailing newline ensures HTTP-only servers reject non-HTTP bytes immediately
// instead of blocking until read timeout when clients probe for KRP1 support.
func WriteHandshake(w io.Writer, user, pass string) error {
	buf := make([]byte, 4+2+len(user)+2+len(pass)+1)
	copy(buf[0:4], HandshakeMagic[:])
	binary.LittleEndian.PutUint16(buf[4:6], uint16(len(user)))
	copy(buf[6:6+len(user)], user)
	pos := 6 + len(user)
	binary.LittleEndian.PutUint16(buf[pos:pos+2], uint16(len(pass)))
	copy(buf[pos+2:pos+2+len(pass)], pass)
	buf[len(buf)-1] = '\n'
	_, err := w.Write(buf)
	return err
}

// ReadHandshake reads the once-per-connection auth handshake.
func ReadHandshake(r io.Reader) (string, string, error) {
	var hdr [6]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return "", "", err
	}
	if hdr[0] != HandshakeMagic[0] || hdr[1] != HandshakeMagic[1] || hdr[2] != HandshakeMagic[2] || hdr[3] != HandshakeMagic[3] {
		return "", "", errors.New("wire: invalid handshake magic")
	}
	uLen := int(binary.LittleEndian.Uint16(hdr[4:6]))
	uBuf := make([]byte, uLen+2)
	if _, err := io.ReadFull(r, uBuf); err != nil {
		return "", "", err
	}
	user := string(uBuf[:uLen])
	pLen := int(binary.LittleEndian.Uint16(uBuf[uLen : uLen+2]))
	pBuf := make([]byte, pLen+1)
	if _, err := io.ReadFull(r, pBuf); err != nil {
		return "", "", err
	}
	return user, string(pBuf[:pLen]), nil
}

// WriteHandshakeReply writes [1B status][4B leaderID].
func WriteHandshakeReply(w io.Writer, status byte, leaderID int) error {
	var buf [5]byte
	buf[0] = status
	binary.LittleEndian.PutUint32(buf[1:5], uint32(int32(leaderID)))
	_, err := w.Write(buf[:])
	return err
}

// ReadHandshakeReply reads [1B status][4B leaderID].
func ReadHandshakeReply(r io.Reader) (byte, int, error) {
	var buf [5]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return 0, 0, err
	}
	return buf[0], int(int32(binary.LittleEndian.Uint32(buf[1:5]))), nil
}

// --- Payload encoders/decoders ---

func EncodeGetReq(key string, stale bool) []byte {
	buf := make([]byte, 3+len(key))
	if stale {
		buf[0] = GetFlagStale
	}
	binary.LittleEndian.PutUint16(buf[1:3], uint16(len(key)))
	copy(buf[3:], key)
	return buf
}

func DecodeGetReq(b []byte) (key string, stale bool, err error) {
	if len(b) < 3 {
		return "", false, errors.New("wire: truncated GET request")
	}
	stale = b[0]&GetFlagStale != 0
	kLen := int(binary.LittleEndian.Uint16(b[1:3]))
	if 3+kLen > len(b) {
		return "", false, errors.New("wire: truncated GET key")
	}
	return string(b[3 : 3+kLen]), stale, nil
}

func EncodePutReq(key, value string, expectedVersion *uint64) []byte {
	size := 1 + 2 + len(key) + 4 + len(value)
	var flags byte
	if expectedVersion != nil {
		flags |= PutFlagExpectedVersion
		size += 8
	}
	buf := make([]byte, size)
	buf[0] = flags
	binary.LittleEndian.PutUint16(buf[1:3], uint16(len(key)))
	copy(buf[3:3+len(key)], key)
	pos := 3 + len(key)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(value)))
	copy(buf[pos+4:pos+4+len(value)], value)
	pos += 4 + len(value)
	if expectedVersion != nil {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], *expectedVersion)
	}
	return buf
}

func DecodePutReq(b []byte) (key, value string, expectedVersion *uint64, err error) {
	if len(b) < 7 {
		return "", "", nil, errors.New("wire: truncated PUT request")
	}
	flags := b[0]
	kLen := int(binary.LittleEndian.Uint16(b[1:3]))
	pos := 3
	if pos+kLen+4 > len(b) {
		return "", "", nil, errors.New("wire: truncated PUT key")
	}
	key = string(b[pos : pos+kLen])
	pos += kLen
	vLen := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
	pos += 4
	if pos+vLen > len(b) {
		return "", "", nil, errors.New("wire: truncated PUT value")
	}
	value = string(b[pos : pos+vLen])
	pos += vLen
	if flags&PutFlagExpectedVersion != 0 {
		if pos+8 > len(b) {
			return "", "", nil, errors.New("wire: truncated PUT expectedVersion")
		}
		ev := binary.LittleEndian.Uint64(b[pos : pos+8])
		expectedVersion = &ev
	}
	return key, value, expectedVersion, nil
}

func EncodeDeleteReq(key string) []byte {
	buf := make([]byte, 2+len(key))
	binary.LittleEndian.PutUint16(buf[0:2], uint16(len(key)))
	copy(buf[2:], key)
	return buf
}

func DecodeDeleteReq(b []byte) (string, error) {
	if len(b) < 2 {
		return "", errors.New("wire: truncated DELETE request")
	}
	kLen := int(binary.LittleEndian.Uint16(b[0:2]))
	if 2+kLen > len(b) {
		return "", errors.New("wire: truncated DELETE key")
	}
	return string(b[2 : 2+kLen]), nil
}

func EncodeItemResp(val string, version, modRevision uint64) []byte {
	buf := make([]byte, 20+len(val))
	binary.LittleEndian.PutUint64(buf[0:8], version)
	binary.LittleEndian.PutUint64(buf[8:16], modRevision)
	binary.LittleEndian.PutUint32(buf[16:20], uint32(len(val)))
	copy(buf[20:], val)
	return buf
}

func DecodeItemResp(b []byte) (val string, version, modRevision uint64, err error) {
	if len(b) < 20 {
		return "", 0, 0, errors.New("wire: truncated item response")
	}
	version = binary.LittleEndian.Uint64(b[0:8])
	modRevision = binary.LittleEndian.Uint64(b[8:16])
	vLen := int(binary.LittleEndian.Uint32(b[16:20]))
	if 20+vLen > len(b) {
		return "", 0, 0, errors.New("wire: truncated item value")
	}
	return string(b[20 : 20+vLen]), version, modRevision, nil
}

// ScanEntry represents a single key-value item in an OpScanPrefix response.
type ScanEntry struct {
	Key         string
	Value       string
	Version     uint64
	ModRevision uint64
}

func EncodeScanReq(prefix string) []byte {
	buf := make([]byte, 2+len(prefix))
	binary.LittleEndian.PutUint16(buf[0:2], uint16(len(prefix)))
	copy(buf[2:], prefix)
	return buf
}

func DecodeScanReq(b []byte) (string, error) {
	if len(b) < 2 {
		return "", errors.New("wire: truncated SCAN request")
	}
	pLen := int(binary.LittleEndian.Uint16(b[0:2]))
	if 2+pLen > len(b) {
		return "", errors.New("wire: truncated SCAN prefix")
	}
	return string(b[2 : 2+pLen]), nil
}

func EncodeScanResp(entries []ScanEntry) []byte {
	size := 4
	for _, e := range entries {
		size += 2 + len(e.Key) + 8 + 8 + 4 + len(e.Value)
	}
	buf := make([]byte, size)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(entries)))
	pos := 4
	for _, e := range entries {
		binary.LittleEndian.PutUint16(buf[pos:pos+2], uint16(len(e.Key)))
		pos += 2
		copy(buf[pos:pos+len(e.Key)], e.Key)
		pos += len(e.Key)
		binary.LittleEndian.PutUint64(buf[pos:pos+8], e.Version)
		pos += 8
		binary.LittleEndian.PutUint64(buf[pos:pos+8], e.ModRevision)
		pos += 8
		binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(e.Value)))
		pos += 4
		copy(buf[pos:pos+len(e.Value)], e.Value)
		pos += len(e.Value)
	}
	return buf
}

func DecodeScanResp(b []byte) ([]ScanEntry, error) {
	if len(b) < 4 {
		return nil, errors.New("wire: truncated SCAN response")
	}
	count := int(binary.LittleEndian.Uint32(b[0:4]))
	pos := 4
	entries := make([]ScanEntry, 0, count)
	for i := 0; i < count; i++ {
		if pos+2 > len(b) {
			return nil, errors.New("wire: truncated SCAN entry key len")
		}
		kLen := int(binary.LittleEndian.Uint16(b[pos : pos+2]))
		pos += 2
		if pos+kLen+20 > len(b) {
			return nil, errors.New("wire: truncated SCAN entry header")
		}
		key := string(b[pos : pos+kLen])
		pos += kLen
		ver := binary.LittleEndian.Uint64(b[pos : pos+8])
		pos += 8
		modRev := binary.LittleEndian.Uint64(b[pos : pos+8])
		pos += 8
		vLen := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
		pos += 4
		if pos+vLen > len(b) {
			return nil, errors.New("wire: truncated SCAN entry value")
		}
		val := string(b[pos : pos+vLen])
		pos += vLen
		entries = append(entries, ScanEntry{
			Key:         key,
			Value:       val,
			Version:     ver,
			ModRevision: modRev,
		})
	}
	return entries, nil
}
