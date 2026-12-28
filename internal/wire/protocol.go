package wire

import (
	"encoding/binary"
	"errors"
	"io"
	"sync"
)

var HandshakeMagic = [4]byte{'K', 'R', 'P', '1'}

const (
	OpGet        byte = 1
	OpPut        byte = 2
	OpDelete     byte = 3
	OpPing       byte = 4
	OpScanPrefix byte = 5
	OpBatch      byte = 6
	OpWatch      byte = 7
	OpUnwatch    byte = 8
	OpRange          byte = 9
	OpTxn            byte = 10
	OpLeaseGrant     byte = 11
	OpLeaseKeepAlive byte = 12
	OpLeaseRevoke    byte = 13
)

const (
	StatusOK              byte = 0
	StatusNotFound        byte = 1
	StatusNotLeader       byte = 2
	StatusVersionMismatch byte = 3
	StatusMemoryLimit     byte = 4
	StatusUnauthorized    byte = 5
	StatusError           byte = 6
	StatusCompacted       byte = 7
	StatusMaxWatchers     byte = 8
	StatusWatchEvent      byte = 9
)

const (
	GetFlagStale  byte = 1 << 0
	ScanFlagStale byte = 1 << 0

	PutFlagExpectedVersion byte = 1 << 0
	PutFlagClientID        byte = 1 << 1
	PutFlagTTL             byte = 1 << 2
	PutFlagLease           byte = 1 << 3

	DeleteFlagClientID byte = 1 << 0

	WatchFlagPrefix   byte = 1 << 0
	WatchFlagProgress byte = 1 << 1

	RangeFlagStale    byte = 1 << 0
	RangeFlagKeysOnly byte = 1 << 1
	RangeRespFlagMore byte = 1 << 0

	TxnFlagClientID byte = 1 << 0
)

// WatchEventType wire codes matching internal/state.WatchEventType.
const (
	WatchEventPut      byte = 1
	WatchEventDelete   byte = 2
	WatchEventProgress byte = 3
	WatchEventError    byte = 4
)

// Request frame header: [4B payloadLen][8B reqID][1B opCode] = 13 bytes
// Response frame header: [4B payloadLen][8B reqID][1B statusCode] = 13 bytes
const (
	FrameHeaderSize      = 13
	MaxClientFrameSize   = 16 << 20 // 16 MB upper bound per KRP1 frame to prevent OOM DoS
	MaxBatchSize         = 1000     // max sub-operations in a single OpBatch frame
	MaxHandshakeFieldLen = 1024     // max username or password length in KRP1 handshake
	MaxKeyBytes          = 65535    // max key/prefix/clientID byte length (uint16 wire limit)
)

var (
	ErrFrameTooLarge = errors.New("wire: frame payload exceeds MaxClientFrameSize")
	ErrBatchTooLarge = errors.New("wire: batch sub-operation count exceeds MaxBatchSize")
	ErrKeyTooLarge   = errors.New("wire: key or prefix exceeds maximum length of 65535 bytes")
)

// ValidateKeyLen returns ErrKeyTooLarge if key exceeds the 65535-byte uint16 wire length limit.
func ValidateKeyLen(key string) error {
	if len(key) > MaxKeyBytes {
		return ErrKeyTooLarge
	}
	return nil
}

const maxPooledBufSize = 64 * 1024

var smallBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 512)
		return &b
	},
}

// GetBuf retrieves a reusable byte slice with capacity >= size from the pool.
func GetBuf(size int) *[]byte {
	if size > maxPooledBufSize {
		b := make([]byte, size)
		return &b
	}
	bp := smallBufPool.Get().(*[]byte)
	if cap(*bp) < size {
		*bp = make([]byte, size)
	} else {
		*bp = (*bp)[:size]
	}
	return bp
}

// PutBuf returns a byte slice retrieved from GetBuf back to the pool.
func PutBuf(bp *[]byte) {
	if bp == nil || cap(*bp) > maxPooledBufSize {
		return
	}
	*bp = (*bp)[:0]
	smallBufPool.Put(bp)
}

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

// WriteItemFrame writes a StatusOK item response frame directly to w with zero intermediate heap allocation.
func WriteItemFrame(w io.Writer, reqID uint64, val string, version, modRevision uint64) error {
	var hdr [FrameHeaderSize + 20]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(20+len(val)))
	binary.LittleEndian.PutUint64(hdr[4:12], reqID)
	hdr[12] = StatusOK
	binary.LittleEndian.PutUint64(hdr[13:21], version)
	binary.LittleEndian.PutUint64(hdr[21:29], modRevision)
	binary.LittleEndian.PutUint32(hdr[29:33], uint32(len(val)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(val) > 0 {
		if sw, ok := w.(io.StringWriter); ok {
			if _, err := sw.WriteString(val); err != nil {
				return err
			}
		} else if _, err := w.Write([]byte(val)); err != nil {
			return err
		}
	}
	return nil
}

// ReadFrameInto reads a frame into a caller-provided scratch buffer (grown if needed)
// to avoid per-frame allocations on hot read loops.
func ReadFrameInto(r io.Reader, scratch []byte) (uint64, byte, []byte, []byte, error) {
	var hdr [FrameHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, 0, nil, scratch, err
	}
	pLen := binary.LittleEndian.Uint32(hdr[0:4])
	if pLen > MaxClientFrameSize {
		return 0, 0, nil, scratch, ErrFrameTooLarge
	}
	reqID := binary.LittleEndian.Uint64(hdr[4:12])
	code := hdr[12]

	if pLen == 0 {
		return reqID, code, nil, scratch, nil
	}
	n := int(pLen)
	if cap(scratch) < n {
		scratch = make([]byte, n)
	} else {
		scratch = scratch[:n]
	}
	if _, err := io.ReadFull(r, scratch); err != nil {
		return 0, 0, nil, scratch, err
	}
	return reqID, code, scratch, scratch, nil
}

func ReadFrame(r io.Reader) (uint64, byte, []byte, error) {
	var hdr [FrameHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, 0, nil, err
	}
	pLen := binary.LittleEndian.Uint32(hdr[0:4])
	if pLen > MaxClientFrameSize {
		return 0, 0, nil, ErrFrameTooLarge
	}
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
	if uLen > MaxHandshakeFieldLen {
		return "", "", errors.New("wire: handshake username exceeds limit")
	}
	uBuf := make([]byte, uLen+2)
	if _, err := io.ReadFull(r, uBuf); err != nil {
		return "", "", err
	}
	user := string(uBuf[:uLen])
	pLen := int(binary.LittleEndian.Uint16(uBuf[uLen : uLen+2]))
	if pLen > MaxHandshakeFieldLen {
		return "", "", errors.New("wire: handshake password exceeds limit")
	}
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
	return EncodePutReqWithClient(key, value, expectedVersion, "", 0)
}

func EncodePutReqWithClient(key, value string, expectedVersion *uint64, clientID string, seqNum uint64) []byte {
	return EncodePutReqFull(key, value, expectedVersion, clientID, seqNum, 0, 0)
}

func EncodePutReqFull(key, value string, expectedVersion *uint64, clientID string, seqNum uint64, ttlMs int64, leaseID uint64) []byte {
	size := 1 + 2 + len(key) + 4 + len(value)
	var flags byte
	if expectedVersion != nil {
		flags |= PutFlagExpectedVersion
		size += 8
	}
	hasClient := clientID != "" && seqNum > 0
	if hasClient {
		flags |= PutFlagClientID
		size += 2 + len(clientID) + 8
	}
	if ttlMs > 0 {
		flags |= PutFlagTTL
		size += 8
	}
	if leaseID != 0 {
		flags |= PutFlagLease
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
		pos += 8
	}
	if hasClient {
		binary.LittleEndian.PutUint16(buf[pos:pos+2], uint16(len(clientID)))
		pos += 2
		copy(buf[pos:pos+len(clientID)], clientID)
		pos += len(clientID)
		binary.LittleEndian.PutUint64(buf[pos:pos+8], seqNum)
		pos += 8
	}
	if ttlMs > 0 {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], uint64(ttlMs))
		pos += 8
	}
	if leaseID != 0 {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], leaseID)
	}
	return buf
}

func DecodePutReq(b []byte) (key, value string, expectedVersion *uint64, err error) {
	key, value, expectedVersion, _, _, _, _, err = DecodePutReqFull(b)
	return key, value, expectedVersion, err
}

func DecodePutReqWithClient(b []byte) (key, value string, expectedVersion *uint64, clientID string, seqNum uint64, err error) {
	key, value, expectedVersion, clientID, seqNum, _, _, err = DecodePutReqFull(b)
	return key, value, expectedVersion, clientID, seqNum, err
}

func DecodePutReqFull(b []byte) (key, value string, expectedVersion *uint64, clientID string, seqNum uint64, ttlMs int64, leaseID uint64, err error) {
	if len(b) < 7 {
		return "", "", nil, "", 0, 0, 0, errors.New("wire: truncated PUT request")
	}
	flags := b[0]
	kLen := int(binary.LittleEndian.Uint16(b[1:3]))
	pos := 3
	if pos+kLen+4 > len(b) {
		return "", "", nil, "", 0, 0, 0, errors.New("wire: truncated PUT key")
	}
	key = string(b[pos : pos+kLen])
	pos += kLen
	vLen := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
	pos += 4
	if pos+vLen > len(b) {
		return "", "", nil, "", 0, 0, 0, errors.New("wire: truncated PUT value")
	}
	value = string(b[pos : pos+vLen])
	pos += vLen
	if flags&PutFlagExpectedVersion != 0 {
		if pos+8 > len(b) {
			return "", "", nil, "", 0, 0, 0, errors.New("wire: truncated PUT expectedVersion")
		}
		ev := binary.LittleEndian.Uint64(b[pos : pos+8])
		expectedVersion = &ev
		pos += 8
	}
	if flags&PutFlagClientID != 0 {
		if pos+2 > len(b) {
			return "", "", nil, "", 0, 0, 0, errors.New("wire: truncated PUT clientID length")
		}
		cLen := int(binary.LittleEndian.Uint16(b[pos : pos+2]))
		pos += 2
		if pos+cLen+8 > len(b) {
			return "", "", nil, "", 0, 0, 0, errors.New("wire: truncated PUT clientID/seqNum")
		}
		clientID = string(b[pos : pos+cLen])
		pos += cLen
		seqNum = binary.LittleEndian.Uint64(b[pos : pos+8])
		pos += 8
	}
	if flags&PutFlagTTL != 0 {
		if pos+8 > len(b) {
			return "", "", nil, "", 0, 0, 0, errors.New("wire: truncated PUT ttlMs")
		}
		ttlMs = int64(binary.LittleEndian.Uint64(b[pos : pos+8]))
		pos += 8
	}
	if flags&PutFlagLease != 0 {
		if pos+8 > len(b) {
			return "", "", nil, "", 0, 0, 0, errors.New("wire: truncated PUT leaseID")
		}
		leaseID = binary.LittleEndian.Uint64(b[pos : pos+8])
	}
	return key, value, expectedVersion, clientID, seqNum, ttlMs, leaseID, nil
}

// Lease KRP1 binary framing helpers.

func EncodeLeaseGrantReq(ttlMs int64) []byte {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(ttlMs))
	return b[:]
}

func DecodeLeaseGrantReq(b []byte) (int64, error) {
	if len(b) < 8 {
		return 0, errors.New("wire: truncated LEASE_GRANT request")
	}
	return int64(binary.LittleEndian.Uint64(b[:8])), nil
}

func EncodeLeaseIDReq(leaseID uint64) []byte {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], leaseID)
	return b[:]
}

func DecodeLeaseIDReq(b []byte) (uint64, error) {
	if len(b) < 8 {
		return 0, errors.New("wire: truncated LEASE ID request")
	}
	return binary.LittleEndian.Uint64(b[:8]), nil
}

func EncodeLeaseResp(id uint64, ttlMs, expiresAt int64) []byte {
	var b [24]byte
	binary.LittleEndian.PutUint64(b[0:8], id)
	binary.LittleEndian.PutUint64(b[8:16], uint64(ttlMs))
	binary.LittleEndian.PutUint64(b[16:24], uint64(expiresAt))
	return b[:]
}

func DecodeLeaseResp(b []byte) (id uint64, ttlMs, expiresAt int64, err error) {
	if len(b) < 24 {
		return 0, 0, 0, errors.New("wire: truncated LEASE response")
	}
	return binary.LittleEndian.Uint64(b[0:8]),
		int64(binary.LittleEndian.Uint64(b[8:16])),
		int64(binary.LittleEndian.Uint64(b[16:24])),
		nil
}

func EncodeDeleteReq(key string) []byte {
	return EncodeDeleteReqWithClient(key, "", 0)
}

func EncodeDeleteReqWithClient(key, clientID string, seqNum uint64) []byte {
	hasClient := clientID != "" && seqNum > 0
	size := 2 + len(key)
	if hasClient {
		size += 1 + 2 + len(clientID) + 8
	}
	buf := make([]byte, size)
	binary.LittleEndian.PutUint16(buf[0:2], uint16(len(key)))
	copy(buf[2:2+len(key)], key)
	if hasClient {
		pos := 2 + len(key)
		buf[pos] = DeleteFlagClientID
		pos++
		binary.LittleEndian.PutUint16(buf[pos:pos+2], uint16(len(clientID)))
		pos += 2
		copy(buf[pos:pos+len(clientID)], clientID)
		pos += len(clientID)
		binary.LittleEndian.PutUint64(buf[pos:pos+8], seqNum)
	}
	return buf
}

func DecodeDeleteReq(b []byte) (string, error) {
	key, _, _, err := DecodeDeleteReqWithClient(b)
	return key, err
}

func DecodeDeleteReqWithClient(b []byte) (key, clientID string, seqNum uint64, err error) {
	if len(b) < 2 {
		return "", "", 0, errors.New("wire: truncated DELETE request")
	}
	kLen := int(binary.LittleEndian.Uint16(b[0:2]))
	pos := 2
	if pos+kLen > len(b) {
		return "", "", 0, errors.New("wire: truncated DELETE key")
	}
	key = string(b[pos : pos+kLen])
	pos += kLen
	if pos < len(b) {
		flags := b[pos]
		pos++
		if flags&DeleteFlagClientID != 0 {
			if pos+2 > len(b) {
				return "", "", 0, errors.New("wire: truncated DELETE clientID length")
			}
			cLen := int(binary.LittleEndian.Uint16(b[pos : pos+2]))
			pos += 2
			if pos+cLen+8 > len(b) {
				return "", "", 0, errors.New("wire: truncated DELETE clientID/seqNum")
			}
			clientID = string(b[pos : pos+cLen])
			pos += cLen
			seqNum = binary.LittleEndian.Uint64(b[pos : pos+8])
		}
	}
	return key, clientID, seqNum, nil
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
	return EncodeScanReqWithStale(prefix, false)
}

func EncodeScanReqWithStale(prefix string, stale bool) []byte {
	size := 2 + len(prefix)
	if stale {
		size++
	}
	buf := make([]byte, size)
	binary.LittleEndian.PutUint16(buf[0:2], uint16(len(prefix)))
	copy(buf[2:2+len(prefix)], prefix)
	if stale {
		buf[2+len(prefix)] = ScanFlagStale
	}
	return buf
}

func DecodeScanReq(b []byte) (string, error) {
	prefix, _, err := DecodeScanReqWithStale(b)
	return prefix, err
}

func DecodeScanReqWithStale(b []byte) (prefix string, stale bool, err error) {
	if len(b) < 2 {
		return "", false, errors.New("wire: truncated SCAN request")
	}
	pLen := int(binary.LittleEndian.Uint16(b[0:2]))
	if 2+pLen > len(b) {
		return "", false, errors.New("wire: truncated SCAN prefix")
	}
	prefix = string(b[2 : 2+pLen])
	if 2+pLen < len(b) {
		stale = b[2+pLen]&ScanFlagStale != 0
	}
	return prefix, stale, nil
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

// --- Sorted Range Queries (OpRange) ---

type RangeReq struct {
	StartKey string
	EndKey   string
	Cursor   string
	Limit    uint32
	Stale    bool
	KeysOnly bool
}

type RangeResp struct {
	Entries     []ScanEntry
	ModRevision uint64
	More        bool
	NextCursor  string
}

func EncodeRangeReq(req RangeReq) []byte {
	size := 1 + 4 + 2 + len(req.StartKey) + 2 + len(req.EndKey) + 2 + len(req.Cursor)
	buf := make([]byte, size)
	var flags byte
	if req.Stale {
		flags |= RangeFlagStale
	}
	if req.KeysOnly {
		flags |= RangeFlagKeysOnly
	}
	buf[0] = flags
	binary.LittleEndian.PutUint32(buf[1:5], req.Limit)
	pos := 5
	binary.LittleEndian.PutUint16(buf[pos:pos+2], uint16(len(req.StartKey)))
	pos += 2
	copy(buf[pos:pos+len(req.StartKey)], req.StartKey)
	pos += len(req.StartKey)
	binary.LittleEndian.PutUint16(buf[pos:pos+2], uint16(len(req.EndKey)))
	pos += 2
	copy(buf[pos:pos+len(req.EndKey)], req.EndKey)
	pos += len(req.EndKey)
	binary.LittleEndian.PutUint16(buf[pos:pos+2], uint16(len(req.Cursor)))
	pos += 2
	copy(buf[pos:pos+len(req.Cursor)], req.Cursor)
	return buf
}

func DecodeRangeReq(b []byte) (RangeReq, error) {
	if len(b) < 11 {
		return RangeReq{}, errors.New("wire: truncated RANGE request")
	}
	var req RangeReq
	req.Stale = b[0]&RangeFlagStale != 0
	req.KeysOnly = b[0]&RangeFlagKeysOnly != 0
	req.Limit = binary.LittleEndian.Uint32(b[1:5])
	pos := 5

	sLen := int(binary.LittleEndian.Uint16(b[pos : pos+2]))
	pos += 2
	if pos+sLen+2 > len(b) {
		return RangeReq{}, errors.New("wire: truncated RANGE startKey")
	}
	req.StartKey = string(b[pos : pos+sLen])
	pos += sLen

	eLen := int(binary.LittleEndian.Uint16(b[pos : pos+2]))
	pos += 2
	if pos+eLen+2 > len(b) {
		return RangeReq{}, errors.New("wire: truncated RANGE endKey")
	}
	req.EndKey = string(b[pos : pos+eLen])
	pos += eLen

	cLen := int(binary.LittleEndian.Uint16(b[pos : pos+2]))
	pos += 2
	if pos+cLen > len(b) {
		return RangeReq{}, errors.New("wire: truncated RANGE cursor")
	}
	req.Cursor = string(b[pos : pos+cLen])
	return req, nil
}

func EncodeRangeResp(resp RangeResp) []byte {
	scanBytes := EncodeScanResp(resp.Entries)
	size := 1 + 8 + 2 + len(resp.NextCursor) + len(scanBytes)
	buf := make([]byte, size)
	if resp.More {
		buf[0] = RangeRespFlagMore
	}
	binary.LittleEndian.PutUint64(buf[1:9], resp.ModRevision)
	binary.LittleEndian.PutUint16(buf[9:11], uint16(len(resp.NextCursor)))
	pos := 11
	copy(buf[pos:pos+len(resp.NextCursor)], resp.NextCursor)
	pos += len(resp.NextCursor)
	copy(buf[pos:], scanBytes)
	return buf
}

func DecodeRangeResp(b []byte) (RangeResp, error) {
	if len(b) < 15 {
		return RangeResp{}, errors.New("wire: truncated RANGE response")
	}
	var resp RangeResp
	resp.More = b[0]&RangeRespFlagMore != 0
	resp.ModRevision = binary.LittleEndian.Uint64(b[1:9])
	ncLen := int(binary.LittleEndian.Uint16(b[9:11]))
	pos := 11
	if pos+ncLen+4 > len(b) {
		return RangeResp{}, errors.New("wire: truncated RANGE nextCursor")
	}
	resp.NextCursor = string(b[pos : pos+ncLen])
	pos += ncLen
	entries, err := DecodeScanResp(b[pos:])
	if err != nil {
		return RangeResp{}, err
	}
	resp.Entries = entries
	return resp, nil
}

// --- Leader Redirect (StatusNotLeader payload) ---

// EncodeRedirect encodes [4B leaderID][2B addrLen][addr] for MOVED-style leader redirection.
func EncodeRedirect(leaderID int, addr string) []byte {
	buf := make([]byte, 6+len(addr))
	binary.LittleEndian.PutUint32(buf[0:4], uint32(int32(leaderID)))
	binary.LittleEndian.PutUint16(buf[4:6], uint16(len(addr)))
	copy(buf[6:], addr)
	return buf
}

// DecodeRedirect decodes a StatusNotLeader redirect payload if present.
func DecodeRedirect(b []byte) (leaderID int, addr string, ok bool) {
	if len(b) < 6 {
		return 0, "", false
	}
	leaderID = int(int32(binary.LittleEndian.Uint32(b[0:4])))
	aLen := int(binary.LittleEndian.Uint16(b[4:6]))
	if 6+aLen > len(b) {
		return 0, "", false
	}
	return leaderID, string(b[6 : 6+aLen]), true
}

// --- Batching (OpBatch) ---

// BatchSubReq represents one sub-operation inside an OpBatch request.
type BatchSubReq struct {
	OpCode  byte
	Payload []byte
}

// BatchSubResp represents one sub-response inside an OpBatch response.
type BatchSubResp struct {
	Status  byte
	Payload []byte
}

func EncodeBatchReq(reqs []BatchSubReq) []byte {
	size := 4
	for _, r := range reqs {
		size += 5 + len(r.Payload)
	}
	buf := make([]byte, size)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(reqs)))
	pos := 4
	for _, r := range reqs {
		buf[pos] = r.OpCode
		binary.LittleEndian.PutUint32(buf[pos+1:pos+5], uint32(len(r.Payload)))
		pos += 5
		copy(buf[pos:pos+len(r.Payload)], r.Payload)
		pos += len(r.Payload)
	}
	return buf
}

func DecodeBatchReq(b []byte) ([]BatchSubReq, error) {
	if len(b) < 4 {
		return nil, errors.New("wire: truncated BATCH request")
	}
	count := binary.LittleEndian.Uint32(b[0:4])
	if count > MaxBatchSize {
		return nil, ErrBatchTooLarge
	}
	pos := 4
	reqs := make([]BatchSubReq, 0, count)
	for i := uint32(0); i < count; i++ {
		if pos+5 > len(b) {
			return nil, errors.New("wire: truncated BATCH sub-request header")
		}
		op := b[pos]
		pLen := int(binary.LittleEndian.Uint32(b[pos+1 : pos+5]))
		pos += 5
		if pos+pLen > len(b) {
			return nil, errors.New("wire: truncated BATCH sub-request payload")
		}
		reqs = append(reqs, BatchSubReq{OpCode: op, Payload: b[pos : pos+pLen]})
		pos += pLen
	}
	return reqs, nil
}

func EncodeBatchResp(resps []BatchSubResp) []byte {
	size := 4
	for _, r := range resps {
		size += 5 + len(r.Payload)
	}
	buf := make([]byte, size)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(resps)))
	pos := 4
	for _, r := range resps {
		buf[pos] = r.Status
		binary.LittleEndian.PutUint32(buf[pos+1:pos+5], uint32(len(r.Payload)))
		pos += 5
		copy(buf[pos:pos+len(r.Payload)], r.Payload)
		pos += len(r.Payload)
	}
	return buf
}

func DecodeBatchResp(b []byte) ([]BatchSubResp, error) {
	if len(b) < 4 {
		return nil, errors.New("wire: truncated BATCH response")
	}
	count := binary.LittleEndian.Uint32(b[0:4])
	if count > MaxBatchSize {
		return nil, ErrBatchTooLarge
	}
	pos := 4
	resps := make([]BatchSubResp, 0, count)
	for i := uint32(0); i < count; i++ {
		if pos+5 > len(b) {
			return nil, errors.New("wire: truncated BATCH sub-response header")
		}
		st := b[pos]
		pLen := int(binary.LittleEndian.Uint32(b[pos+1 : pos+5]))
		pos += 5
		if pos+pLen > len(b) {
			return nil, errors.New("wire: truncated BATCH sub-response payload")
		}
		resps = append(resps, BatchSubResp{Status: st, Payload: b[pos : pos+pLen]})
		pos += pLen
	}
	return resps, nil
}

// --- Binary Watch (OpWatch / OpUnwatch / StatusWatchEvent) ---

func EncodeWatchReq(key string, prefix, progress bool, sinceRev uint64) []byte {
	buf := make([]byte, 1+8+2+len(key))
	var flags byte
	if prefix {
		flags |= WatchFlagPrefix
	}
	if progress {
		flags |= WatchFlagProgress
	}
	buf[0] = flags
	binary.LittleEndian.PutUint64(buf[1:9], sinceRev)
	binary.LittleEndian.PutUint16(buf[9:11], uint16(len(key)))
	copy(buf[11:], key)
	return buf
}

func DecodeWatchReq(b []byte) (key string, prefix, progress bool, sinceRev uint64, err error) {
	if len(b) < 11 {
		return "", false, false, 0, errors.New("wire: truncated WATCH request")
	}
	flags := b[0]
	prefix = flags&WatchFlagPrefix != 0
	progress = flags&WatchFlagProgress != 0
	sinceRev = binary.LittleEndian.Uint64(b[1:9])
	kLen := int(binary.LittleEndian.Uint16(b[9:11]))
	if 11+kLen > len(b) {
		return "", false, false, 0, errors.New("wire: truncated WATCH key")
	}
	return string(b[11 : 11+kLen]), prefix, progress, sinceRev, nil
}

func EncodeWatchID(watchID uint64) []byte {
	buf := make([]byte, 8)
	binary.LittleEndian.PutUint64(buf, watchID)
	return buf
}

func DecodeWatchID(b []byte) (uint64, error) {
	if len(b) < 8 {
		return 0, errors.New("wire: truncated watchID")
	}
	return binary.LittleEndian.Uint64(b[:8]), nil
}

// WireWatchEvent is a binary-encoded watch notification pushed from server to client.
type WireWatchEvent struct {
	WatchID     uint64
	EventType   byte
	Key         string
	Value       string
	PrevValue   string
	Version     uint64
	ModRevision uint64
}

func EncodeWatchEvent(ev WireWatchEvent) []byte {
	size := 8 + 1 + 8 + 8 + 2 + len(ev.Key) + 4 + len(ev.Value) + 4 + len(ev.PrevValue)
	buf := make([]byte, size)
	binary.LittleEndian.PutUint64(buf[0:8], ev.WatchID)
	buf[8] = ev.EventType
	binary.LittleEndian.PutUint64(buf[9:17], ev.Version)
	binary.LittleEndian.PutUint64(buf[17:25], ev.ModRevision)
	pos := 25
	binary.LittleEndian.PutUint16(buf[pos:pos+2], uint16(len(ev.Key)))
	pos += 2
	copy(buf[pos:pos+len(ev.Key)], ev.Key)
	pos += len(ev.Key)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(ev.Value)))
	pos += 4
	copy(buf[pos:pos+len(ev.Value)], ev.Value)
	pos += len(ev.Value)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(ev.PrevValue)))
	pos += 4
	copy(buf[pos:pos+len(ev.PrevValue)], ev.PrevValue)
	return buf
}

func DecodeWatchEvent(b []byte) (WireWatchEvent, error) {
	if len(b) < 35 {
		return WireWatchEvent{}, errors.New("wire: truncated WATCH event")
	}
	ev := WireWatchEvent{
		WatchID:     binary.LittleEndian.Uint64(b[0:8]),
		EventType:   b[8],
		Version:     binary.LittleEndian.Uint64(b[9:17]),
		ModRevision: binary.LittleEndian.Uint64(b[17:25]),
	}
	pos := 25
	kLen := int(binary.LittleEndian.Uint16(b[pos : pos+2]))
	pos += 2
	if pos+kLen+4 > len(b) {
		return WireWatchEvent{}, errors.New("wire: truncated WATCH event key")
	}
	ev.Key = string(b[pos : pos+kLen])
	pos += kLen
	vLen := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
	pos += 4
	if pos+vLen+4 > len(b) {
		return WireWatchEvent{}, errors.New("wire: truncated WATCH event value")
	}
	ev.Value = string(b[pos : pos+vLen])
	pos += vLen
	prevLen := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
	pos += 4
	if pos+prevLen > len(b) {
		return WireWatchEvent{}, errors.New("wire: truncated WATCH event prevValue")
	}
	ev.PrevValue = string(b[pos : pos+prevLen])
	return ev, nil
}
