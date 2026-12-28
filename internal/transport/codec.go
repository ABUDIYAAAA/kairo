package transport

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"

	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
)

const (
	msgRequestVote     byte = 1
	msgAppendEntries   byte = 2
	msgInstallSnapshot byte = 3
	msgClientForward   byte = 4

	msgErrorFlag byte = 0x80

	// MaxRaftFrameSize bounds a single Raft RPC frame payload (64 MB) to prevent OOM DoS.
	MaxRaftFrameSize = 64 << 20
	// MaxAppendEntriesCount bounds log entry count in a single AppendEntries RPC.
	MaxAppendEntriesCount = 100_000
)

var (
	raftHandshakeMagic = [4]byte{'K', 'R', 'T', '1'}
	ErrFrameTooLarge   = errors.New("transport: frame payload exceeds MaxRaftFrameSize")
	ErrPeerAuthFailed  = errors.New("transport: peer cluster secret authentication failed")
)

func performServerPeerHandshake(rw io.ReadWriter, secret string) error {
	var challenge [4 + 32]byte
	copy(challenge[0:4], raftHandshakeMagic[:])
	if _, err := rand.Read(challenge[4:]); err != nil {
		return err
	}
	if _, err := rw.Write(challenge[:]); err != nil {
		return err
	}

	var clientMAC [32]byte
	if _, err := io.ReadFull(rw, clientMAC[:]); err != nil {
		return ErrPeerAuthFailed
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(challenge[4:])
	expected := mac.Sum(nil)
	if !hmac.Equal(clientMAC[:], expected) {
		return ErrPeerAuthFailed
	}

	// Acknowledge handshake success with 1 byte (0 = OK)
	_, err := rw.Write([]byte{0})
	return err
}

func performClientPeerHandshake(rw io.ReadWriter, secret string) error {
	var challenge [4 + 32]byte
	if _, err := io.ReadFull(rw, challenge[:]); err != nil {
		return ErrPeerAuthFailed
	}
	if challenge[0] != raftHandshakeMagic[0] || challenge[1] != raftHandshakeMagic[1] ||
		challenge[2] != raftHandshakeMagic[2] || challenge[3] != raftHandshakeMagic[3] {
		return ErrPeerAuthFailed
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(challenge[4:])
	if _, err := rw.Write(mac.Sum(nil)); err != nil {
		return err
	}

	var ack [1]byte
	if _, err := io.ReadFull(rw, ack[:]); err != nil || ack[0] != 0 {
		return ErrPeerAuthFailed
	}
	return nil
}

// Frame header: [4B payloadLen][1B msgType][8B reqID] = 13 bytes
const frameHeaderSize = 13

func writeFrame(w io.Writer, msgType byte, reqID uint64, payload []byte) error {
	var hdr [frameHeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	hdr[4] = msgType
	binary.LittleEndian.PutUint64(hdr[5:13], reqID)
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

func readFrame(r io.Reader) (byte, uint64, []byte, error) {
	var hdr [frameHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, 0, nil, err
	}
	pLen := binary.LittleEndian.Uint32(hdr[0:4])
	if pLen > MaxRaftFrameSize {
		return 0, 0, nil, ErrFrameTooLarge
	}
	msgType := hdr[4]
	reqID := binary.LittleEndian.Uint64(hdr[5:13])

	var payload []byte
	if pLen > 0 {
		payload = make([]byte, pLen)
		if _, err := io.ReadFull(r, payload); err != nil {
			return 0, 0, nil, err
		}
	}
	return msgType, reqID, payload, nil
}

// --- RequestVote ---

func encodeRequestVoteArgs(a *RequestVoteArgs) []byte {
	var buf [33]byte
	binary.LittleEndian.PutUint64(buf[0:8], a.Term)
	binary.LittleEndian.PutUint64(buf[8:16], uint64(int64(a.CandidateId)))
	binary.LittleEndian.PutUint64(buf[16:24], a.LastLogIndex)
	binary.LittleEndian.PutUint64(buf[24:32], a.LastLogTerm)
	var flags byte
	if a.PreVote {
		flags |= 1 << 0
	}
	if a.Force {
		flags |= 1 << 1
	}
	buf[32] = flags
	return buf[:]
}

func decodeRequestVoteArgs(b []byte, a *RequestVoteArgs) error {
	if len(b) < 33 {
		return errors.New("truncated RequestVoteArgs")
	}
	a.Term = binary.LittleEndian.Uint64(b[0:8])
	a.CandidateId = int(int64(binary.LittleEndian.Uint64(b[8:16])))
	a.LastLogIndex = binary.LittleEndian.Uint64(b[16:24])
	a.LastLogTerm = binary.LittleEndian.Uint64(b[24:32])
	a.PreVote = b[32]&(1<<0) != 0
	a.Force = b[32]&(1<<1) != 0
	return nil
}

func encodeRequestVoteReply(r *RequestVoteReply) []byte {
	var buf [9]byte
	binary.LittleEndian.PutUint64(buf[0:8], r.Term)
	if r.VoteGranted {
		buf[8] = 1
	}
	return buf[:]
}

func decodeRequestVoteReply(b []byte, r *RequestVoteReply) error {
	if len(b) < 9 {
		return errors.New("truncated RequestVoteReply")
	}
	r.Term = binary.LittleEndian.Uint64(b[0:8])
	r.VoteGranted = b[8] != 0
	return nil
}

// --- AppendEntries ---

func encodeAppendEntriesArgs(a *AppendEntriesArgs) []byte {
	size := 44 // 5*8 + 4
	for i := range a.Entries {
		size += 21 + len(a.Entries[i].Data) // 8+8+1+4 + data
	}
	buf := make([]byte, size)
	binary.LittleEndian.PutUint64(buf[0:8], a.Term)
	binary.LittleEndian.PutUint64(buf[8:16], uint64(int64(a.LeaderId)))
	binary.LittleEndian.PutUint64(buf[16:24], a.PrevLogIndex)
	binary.LittleEndian.PutUint64(buf[24:32], a.PrevLogTerm)
	binary.LittleEndian.PutUint64(buf[32:40], a.LeaderCommit)
	binary.LittleEndian.PutUint32(buf[40:44], uint32(len(a.Entries)))

	pos := 44
	for i := range a.Entries {
		e := &a.Entries[i]
		binary.LittleEndian.PutUint64(buf[pos:pos+8], e.Index)
		binary.LittleEndian.PutUint64(buf[pos+8:pos+16], e.Term)
		buf[pos+16] = byte(e.Type)
		binary.LittleEndian.PutUint32(buf[pos+17:pos+21], uint32(len(e.Data)))
		pos += 21
		copy(buf[pos:pos+len(e.Data)], e.Data)
		pos += len(e.Data)
	}
	return buf
}

func decodeAppendEntriesArgs(b []byte, a *AppendEntriesArgs) error {
	if len(b) < 44 {
		return errors.New("truncated AppendEntriesArgs")
	}
	a.Term = binary.LittleEndian.Uint64(b[0:8])
	a.LeaderId = int(int64(binary.LittleEndian.Uint64(b[8:16])))
	a.PrevLogIndex = binary.LittleEndian.Uint64(b[16:24])
	a.PrevLogTerm = binary.LittleEndian.Uint64(b[24:32])
	a.LeaderCommit = binary.LittleEndian.Uint64(b[32:40])
	count := binary.LittleEndian.Uint32(b[40:44])
	if count > MaxAppendEntriesCount {
		return errors.New("AppendEntries entry count exceeds limit")
	}

	pos := 44
	if count > 0 {
		a.Entries = make([]storage.LogEntry, count)
		for i := uint32(0); i < count; i++ {
			if pos+21 > len(b) {
				return errors.New("truncated AppendEntries entry header")
			}
			idx := binary.LittleEndian.Uint64(b[pos : pos+8])
			term := binary.LittleEndian.Uint64(b[pos+8 : pos+16])
			eType := storage.EntryType(b[pos+16])
			dLen := int(binary.LittleEndian.Uint32(b[pos+17 : pos+21]))
			pos += 21
			if pos+dLen > len(b) {
				return errors.New("truncated AppendEntries entry data")
			}
			var data []byte
			if dLen > 0 {
				data = b[pos : pos+dLen]
			}
			pos += dLen
			a.Entries[i] = storage.LogEntry{
				Index: idx,
				Term:  term,
				Type:  eType,
				Data:  data,
			}
		}
	}
	return nil
}

func encodeAppendEntriesReply(r *AppendEntriesReply) []byte {
	var buf [17]byte
	binary.LittleEndian.PutUint64(buf[0:8], r.Term)
	binary.LittleEndian.PutUint64(buf[8:16], r.MatchIndex)
	if r.Success {
		buf[16] = 1
	}
	return buf[:]
}

func decodeAppendEntriesReply(b []byte, r *AppendEntriesReply) error {
	if len(b) < 17 {
		return errors.New("truncated AppendEntriesReply")
	}
	r.Term = binary.LittleEndian.Uint64(b[0:8])
	r.MatchIndex = binary.LittleEndian.Uint64(b[8:16])
	r.Success = b[16] != 0
	return nil
}

// --- InstallSnapshot ---

func encodeInstallSnapshotArgs(a *InstallSnapshotArgs) []byte {
	var csBytes []byte
	if len(a.ConfState.Voters) > 0 || len(a.ConfState.Learners) > 0 || len(a.ConfState.Peers) > 0 || len(a.ConfState.ClientPeers) > 0 {
		csBytes, _ = json.Marshal(a.ConfState)
	}
	buf := make([]byte, 36+len(a.Data)+4+len(csBytes)+9)
	binary.LittleEndian.PutUint64(buf[0:8], a.Term)
	binary.LittleEndian.PutUint64(buf[8:16], uint64(int64(a.LeaderId)))
	binary.LittleEndian.PutUint64(buf[16:24], a.LastIncludedIndex)
	binary.LittleEndian.PutUint64(buf[24:32], a.LastIncludedTerm)
	binary.LittleEndian.PutUint32(buf[32:36], uint32(len(a.Data)))
	copy(buf[36:36+len(a.Data)], a.Data)
	pos := 36 + len(a.Data)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(csBytes)))
	pos += 4
	if len(csBytes) > 0 {
		copy(buf[pos:pos+len(csBytes)], csBytes)
		pos += len(csBytes)
	}
	binary.LittleEndian.PutUint64(buf[pos:pos+8], a.Offset)
	pos += 8
	var flags byte
	if a.Done {
		flags |= 1 << 0
	}
	if a.Chunked {
		flags |= 1 << 1
	}
	buf[pos] = flags
	return buf
}

func decodeInstallSnapshotArgs(b []byte, a *InstallSnapshotArgs) error {
	if len(b) < 36 {
		return errors.New("truncated InstallSnapshotArgs")
	}
	a.Term = binary.LittleEndian.Uint64(b[0:8])
	a.LeaderId = int(int64(binary.LittleEndian.Uint64(b[8:16])))
	a.LastIncludedIndex = binary.LittleEndian.Uint64(b[16:24])
	a.LastIncludedTerm = binary.LittleEndian.Uint64(b[24:32])
	dLen := int(binary.LittleEndian.Uint32(b[32:36]))
	if dLen < 0 || 36+dLen > len(b) {
		return errors.New("truncated InstallSnapshotArgs data")
	}
	if dLen > 0 {
		a.Data = b[36 : 36+dLen]
	}
	pos := 36 + dLen
	if pos < len(b) {
		if pos+4 > len(b) {
			return errors.New("truncated InstallSnapshotArgs confState length")
		}
		csLen := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
		pos += 4
		if csLen < 0 || pos+csLen > len(b) {
			return errors.New("truncated InstallSnapshotArgs confState")
		}
		if csLen > 0 {
			if err := json.Unmarshal(b[pos:pos+csLen], &a.ConfState); err != nil {
				return errors.New("invalid InstallSnapshotArgs confState")
			}
			pos += csLen
		}
	}
	if pos+9 <= len(b) {
		a.Offset = binary.LittleEndian.Uint64(b[pos : pos+8])
		flags := b[pos+8]
		a.Done = flags&(1<<0) != 0
		a.Chunked = flags&(1<<1) != 0
	}
	return nil
}

func encodeInstallSnapshotReply(r *InstallSnapshotReply) []byte {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[0:8], r.Term)
	return buf[:]
}

func decodeInstallSnapshotReply(b []byte, r *InstallSnapshotReply) error {
	if len(b) < 8 {
		return errors.New("truncated InstallSnapshotReply")
	}
	r.Term = binary.LittleEndian.Uint64(b[0:8])
	return nil
}

// --- ClientForward ---

func encodeClientForwardArgs(a *ClientForwardArgs) []byte {
	var ccBytes []byte
	if a.ConfChange != nil {
		ccBytes, _ = json.Marshal(a.ConfChange)
	}
	var batchBytes []byte
	if len(a.BatchOps) > 0 {
		batchBytes, _ = json.Marshal(a.BatchOps)
	}
	var flags byte
	if a.ExpectedVersion != nil {
		flags |= 1
	}
	if len(ccBytes) > 0 {
		flags |= 2
	}
	if len(batchBytes) > 0 {
		flags |= 4
	}
	hasTTLOrLease := a.TTLMs != 0 || a.LeaseID != 0
	if hasTTLOrLease {
		flags |= 8
	}

	size := 1 + 4 + len(a.Op) + 4 + len(a.Key) + 4 + len(a.Value) + 4 + len(a.ClientID) + 8
	if a.ExpectedVersion != nil {
		size += 8
	}
	if len(ccBytes) > 0 {
		size += 4 + len(ccBytes)
	}
	if len(batchBytes) > 0 {
		size += 4 + len(batchBytes)
	}
	if hasTTLOrLease {
		size += 16
	}

	buf := make([]byte, size)
	pos := 0
	buf[pos] = flags
	pos++

	pos = putString(buf, pos, a.Op)
	pos = putString(buf, pos, a.Key)
	pos = putString(buf, pos, a.Value)
	pos = putString(buf, pos, a.ClientID)

	binary.LittleEndian.PutUint64(buf[pos:pos+8], a.SeqNum)
	pos += 8

	if a.ExpectedVersion != nil {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], *a.ExpectedVersion)
		pos += 8
	}
	if len(ccBytes) > 0 {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(ccBytes)))
		pos += 4
		copy(buf[pos:pos+len(ccBytes)], ccBytes)
		pos += len(ccBytes)
	}
	if len(batchBytes) > 0 {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(batchBytes)))
		pos += 4
		copy(buf[pos:pos+len(batchBytes)], batchBytes)
		pos += len(batchBytes)
	}
	if hasTTLOrLease {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], uint64(a.TTLMs))
		pos += 8
		binary.LittleEndian.PutUint64(buf[pos:pos+8], a.LeaseID)
	}
	return buf
}

func decodeClientForwardArgs(b []byte, a *ClientForwardArgs) error {
	if len(b) < 1 {
		return errors.New("truncated ClientForwardArgs")
	}
	flags := b[0]
	pos := 1
	var err error

	if a.Op, pos, err = getString(b, pos); err != nil {
		return err
	}
	if a.Key, pos, err = getString(b, pos); err != nil {
		return err
	}
	if a.Value, pos, err = getString(b, pos); err != nil {
		return err
	}
	if a.ClientID, pos, err = getString(b, pos); err != nil {
		return err
	}
	if pos+8 > len(b) {
		return errors.New("truncated ClientForwardArgs seq")
	}
	a.SeqNum = binary.LittleEndian.Uint64(b[pos : pos+8])
	pos += 8

	if flags&1 != 0 {
		if pos+8 > len(b) {
			return errors.New("truncated ClientForwardArgs expectedVersion")
		}
		ev := binary.LittleEndian.Uint64(b[pos : pos+8])
		a.ExpectedVersion = &ev
		pos += 8
	}
	if flags&2 != 0 {
		if pos+4 > len(b) {
			return errors.New("truncated ClientForwardArgs confChange len")
		}
		ccLen := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
		pos += 4
		if pos+ccLen > len(b) {
			return errors.New("truncated ClientForwardArgs confChange")
		}
		var cc storage.ConfChange
		if err := json.Unmarshal(b[pos:pos+ccLen], &cc); err != nil {
			return err
		}
		a.ConfChange = &cc
		pos += ccLen
	}
	if flags&4 != 0 {
		if pos+4 > len(b) {
			return errors.New("truncated ClientForwardArgs batchOps len")
		}
		bLen := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
		pos += 4
		if pos+bLen > len(b) {
			return errors.New("truncated ClientForwardArgs batchOps")
		}
		if err := json.Unmarshal(b[pos:pos+bLen], &a.BatchOps); err != nil {
			return err
		}
		pos += bLen
	}
	if flags&8 != 0 {
		if pos+16 > len(b) {
			return errors.New("truncated ClientForwardArgs ttl/lease")
		}
		a.TTLMs = int64(binary.LittleEndian.Uint64(b[pos : pos+8]))
		a.LeaseID = binary.LittleEndian.Uint64(b[pos+8 : pos+16])
	}
	return nil
}

func encodeClientForwardReply(r *ClientForwardReply) []byte {
	var csBytes []byte
	if len(r.ConfState.Voters) > 0 || len(r.ConfState.Learners) > 0 {
		csBytes, _ = json.Marshal(r.ConfState)
	}
	var batchBytes []byte
	if len(r.BatchItems) > 0 {
		batchBytes, _ = json.Marshal(r.BatchItems)
	}
	size := 1 + 4 + len(r.Item.Value) + 8 + 8 + 4 + len(r.Status) + 4 + len(r.Error) + 8 + 4 + len(csBytes) + 4 + len(batchBytes) + 16
	buf := make([]byte, size)
	pos := 0
	buf[pos] = byte(r.ErrorCode)
	pos++
	pos = putString(buf, pos, r.Item.Value)
	binary.LittleEndian.PutUint64(buf[pos:pos+8], r.Item.Version)
	pos += 8
	binary.LittleEndian.PutUint64(buf[pos:pos+8], r.Item.ModRevision)
	pos += 8
	pos = putString(buf, pos, r.Status)
	pos = putString(buf, pos, r.Error)
	binary.LittleEndian.PutUint64(buf[pos:pos+8], r.ReadIndex)
	pos += 8
	binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(csBytes)))
	pos += 4
	copy(buf[pos:pos+len(csBytes)], csBytes)
	pos += len(csBytes)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(batchBytes)))
	pos += 4
	copy(buf[pos:pos+len(batchBytes)], batchBytes)
	pos += len(batchBytes)
	binary.LittleEndian.PutUint64(buf[pos:pos+8], r.Item.LeaseID)
	pos += 8
	binary.LittleEndian.PutUint64(buf[pos:pos+8], uint64(r.Item.ExpiresAt))
	return buf
}

func decodeClientForwardReply(b []byte, r *ClientForwardReply) error {
	if len(b) < 1 {
		return errors.New("truncated ClientForwardReply")
	}
	r.ErrorCode = ForwardErrorCode(b[0])
	pos := 1
	var err error
	var val string
	if val, pos, err = getString(b, pos); err != nil {
		return err
	}
	if pos+16 > len(b) {
		return errors.New("truncated ClientForwardReply item")
	}
	ver := binary.LittleEndian.Uint64(b[pos : pos+8])
	modRev := binary.LittleEndian.Uint64(b[pos+8 : pos+16])
	pos += 16
	r.Item = state.Item{Value: val, Version: ver, ModRevision: modRev}

	if r.Status, pos, err = getString(b, pos); err != nil {
		return err
	}
	if r.Error, pos, err = getString(b, pos); err != nil {
		return err
	}
	if pos+12 > len(b) {
		return errors.New("truncated ClientForwardReply tail")
	}
	r.ReadIndex = binary.LittleEndian.Uint64(b[pos : pos+8])
	pos += 8
	csLen := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
	pos += 4
	if csLen > 0 {
		if pos+csLen > len(b) {
			return errors.New("truncated ClientForwardReply confState")
		}
		_ = json.Unmarshal(b[pos:pos+csLen], &r.ConfState)
		pos += csLen
	}
	if pos+4 <= len(b) {
		bLen := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
		pos += 4
		if bLen > 0 {
			if pos+bLen > len(b) {
				return errors.New("truncated ClientForwardReply batchItems")
			}
			_ = json.Unmarshal(b[pos:pos+bLen], &r.BatchItems)
			pos += bLen
		}
	}
	if pos+16 <= len(b) {
		r.Item.LeaseID = binary.LittleEndian.Uint64(b[pos : pos+8])
		r.Item.ExpiresAt = int64(binary.LittleEndian.Uint64(b[pos+8 : pos+16]))
	}
	return nil
}

func putString(buf []byte, pos int, s string) int {
	binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(s)))
	pos += 4
	copy(buf[pos:pos+len(s)], s)
	return pos + len(s)
}

func getString(buf []byte, pos int) (string, int, error) {
	if pos+4 > len(buf) {
		return "", pos, errors.New("truncated string length")
	}
	n := int(binary.LittleEndian.Uint32(buf[pos : pos+4]))
	pos += 4
	if pos+n > len(buf) {
		return "", pos, errors.New("truncated string body")
	}
	return string(buf[pos : pos+n]), pos + n, nil
}
