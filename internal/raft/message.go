package raft

import (
	"fmt"

	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
)

// MessageType represents the type of a Raft protocol message.
type MessageType int

const (
	// Internal / local triggers
	MsgHup MessageType = iota
	MsgBeat
	MsgProp // Local client proposal

	// RPC protocol messages (Raft Paper, Figure 2 & §7)
	MsgVote
	MsgVoteResp
	MsgPreVote
	MsgPreVoteResp
	MsgApp
	MsgAppResp
	MsgSnap
	MsgSnapResp

	// ReadIndex protocol messages (Raft §8, Ongaro §6.4)
	MsgReadIndex
	MsgReadIndexResp

	// Graceful leadership transfer messages (Raft §3.10)
	MsgTransferLeader
	MsgTimeoutNow
)

func (t MessageType) String() string {
	switch t {
	case MsgHup:
		return "MsgHup"
	case MsgBeat:
		return "MsgBeat"
	case MsgProp:
		return "MsgProp"
	case MsgVote:
		return "MsgVote"
	case MsgVoteResp:
		return "MsgVoteResp"
	case MsgPreVote:
		return "MsgPreVote"
	case MsgPreVoteResp:
		return "MsgPreVoteResp"
	case MsgApp:
		return "MsgApp"
	case MsgAppResp:
		return "MsgAppResp"
	case MsgSnap:
		return "MsgSnap"
	case MsgSnapResp:
		return "MsgSnapResp"
	case MsgReadIndex:
		return "MsgReadIndex"
	case MsgReadIndexResp:
		return "MsgReadIndexResp"
	case MsgTransferLeader:
		return "MsgTransferLeader"
	case MsgTimeoutNow:
		return "MsgTimeoutNow"
	default:
		return fmt.Sprintf("MessageType(%d)", t)
	}
}

// Snapshot carries state machine snapshot data and boundary metadata (Raft §7).
type Snapshot struct {
	Metadata storage.SnapshotMeta `json:"metadata"`
	Data     []byte               `json:"data"`
}

// Message is the universal message struct used for all communication in Raft,
// mirroring etcd/raft's message structure.
type Message struct {
	Type     MessageType        `json:"type"`
	To       int                `json:"to"`
	From     int                `json:"from"`
	Term     uint64             `json:"term"`
	LogTerm  uint64             `json:"log_term"`
	Index    uint64             `json:"index"`
	Entries  []storage.LogEntry `json:"entries,omitempty"`
	Commit   uint64             `json:"commit"`
	Snapshot *Snapshot          `json:"snapshot,omitempty"`
	Reject   bool               `json:"reject"`
	Force    bool               `json:"force,omitempty"` // Bypasses leader stickiness (Raft §3.10 MsgTimeoutNow)
	ReqID    uint64             `json:"-"`               // Local RPC correlation ID echoed onto response messages
	SentAt   int64              `json:"-"` // Local monotonic send timestamp (ns) for Leader Lease validation
}

// SoftState contains volatile state that does not need to be written to disk.
type SoftState struct {
	Lead int
	Role state.Role
}

// ReadState provides point-in-time commitIndex and request context for linearizable reads (Raft §8).
type ReadState struct {
	Index      uint64
	RequestCtx []byte
}

// Ready encapsulates the point-in-time entries and messages ready to be processed.
type Ready struct {
	SoftState *SoftState

	// HardState to save to stable storage synchronously.
	HardState *storage.HardState

	// Entries to save to stable storage synchronously (WAL).
	Entries []storage.LogEntry

	// Snapshot to persist and apply if non-nil.
	Snapshot *Snapshot

	// CommittedEntries to apply to state machine.
	CommittedEntries []storage.LogEntry

	// ReadStates yields confirmed linearizable read positions.
	ReadStates []ReadState

	// Messages to send over the network to peers.
	Messages []Message

	// LeaseStartNano is the quorum-confirmed monotonic send timestamp (ns) across voters
	// in the current term, used to extend the Leader Lease without stale-ACK risk.
	LeaseStartNano int64

	// SingleNodeLease is true on a single-voter leader when its current-term lease may renew.
	SingleNodeLease bool

	// CommitIndex is the leader's commitIndex at the time Ready was created.
	CommitIndex uint64
}
