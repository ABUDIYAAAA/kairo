package transport

import (
	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
)

// RequestVoteArgs is the payload sent by candidates to gather votes (Raft Paper, Figure 2).
type RequestVoteArgs struct {
	Term         uint64 // candidate's term
	CandidateId  int    // candidate requesting vote
	LastLogIndex uint64 // index of candidate's last log entry (§5.4)
	LastLogTerm  uint64 // term of candidate's last log entry (§5.4)
	PreVote      bool   // true if this is a speculative Pre-Vote (Ongaro §9.6)
	Force        bool   // true if triggered by MsgTimeoutNow leadership transfer (Raft §3.10)
}

// RequestVoteReply is the response to a RequestVote RPC (Raft Paper, Figure 2).
type RequestVoteReply struct {
	Term        uint64 // currentTerm, for candidate to update itself
	VoteGranted bool   // true means candidate received vote
}

// AppendEntriesArgs is used by leaders for log replication and heartbeats (Raft Paper, Figure 2).
type AppendEntriesArgs struct {
	Term         uint64             // leader's term
	LeaderId     int                // so follower can redirect clients
	PrevLogIndex uint64             // index of log entry immediately preceding new ones
	PrevLogTerm  uint64             // term of prevLogIndex entry
	Entries      []storage.LogEntry // log entries to store (empty for heartbeat)
	LeaderCommit uint64             // leader's commitIndex
}

// AppendEntriesReply is the response to an AppendEntries RPC (Raft Paper, Figure 2).
type AppendEntriesReply struct {
	Term       uint64 // currentTerm, for leader to update itself
	Success    bool   // true if follower contained entry matching prevLogIndex and prevLogTerm
	MatchIndex uint64 // index of last matching entry on success or conflict hint
}

// InstallSnapshotArgs is sent by leaders to send chunks/full snapshots to lagging followers (Raft Paper, §7).
type InstallSnapshotArgs struct {
	Term              uint64            // leader's term
	LeaderId          int               // so follower can redirect clients
	LastIncludedIndex uint64            // snapshot replaces all entries up through and including this index
	LastIncludedTerm  uint64            // term of LastIncludedIndex
	ConfState         storage.ConfState // active cluster membership and peer addresses at snapshot index
	Data              []byte            // raw snapshot data (full payload or chunk slice)
	Offset            uint64            // byte offset where this chunk belongs in the snapshot stream
	Done              bool              // true if this is the final chunk
	Chunked           bool              // true when sent as a multi-chunk stream
}

// InstallSnapshotReply is the response to an InstallSnapshot RPC.
type InstallSnapshotReply struct {
	Term uint64 // currentTerm, for leader to update itself
}

// ClientForwardArgs wraps client operations forwarded transparently from followers to the cluster leader.
type ClientForwardArgs struct {
	Op              string // "PUT", "GET", "DELETE", "BATCH", "CONF_CHANGE", "LEASE_GRANT", "LEASE_KEEPALIVE", "LEASE_REVOKE", "TIMEOUT_NOW"
	Key             string
	Value           string
	ClientID        string
	SeqNum          uint64
	ExpectedVersion *uint64
	TTLMs           int64
	LeaseID         uint64
	ConfChange      *storage.ConfChange
	BatchOps        []state.Command
	Txn             *state.TxnCommand
}

// ForwardErrorCode identifies a canonical domain error returned across ClientForward RPCs,
// avoiding fragile error-string matching between follower and leader.
type ForwardErrorCode uint8

const (
	FwdErrNone               ForwardErrorCode = 0
	FwdErrUnknown            ForwardErrorCode = 1
	FwdErrNotLeader          ForwardErrorCode = 2
	FwdErrKeyNotFound        ForwardErrorCode = 3
	FwdErrVersionMismatch    ForwardErrorCode = 4
	FwdErrMemoryLimit        ForwardErrorCode = 5
	FwdErrPendingConfChange  ForwardErrorCode = 6
	FwdErrNoCurrentTermEntry ForwardErrorCode = 7
	FwdErrInvalidNodeID      ForwardErrorCode = 8
	FwdErrNodeExists         ForwardErrorCode = 9
	FwdErrNodeNotFound       ForwardErrorCode = 10
	FwdErrLearnerNotCaughtUp ForwardErrorCode = 11
	FwdErrLeaseNotFound      ForwardErrorCode = 12
	FwdErrLeaseForbidden     ForwardErrorCode = 13
)

// ClientForwardReply contains the leader's response to a forwarded client operation.
type ClientForwardReply struct {
	Item       state.Item
	BatchItems []state.Item
	TxnResult  *state.TxnResult
	Status     string
	ErrorCode  ForwardErrorCode
	Error      string
	ConfState  storage.ConfState
	ReadIndex  uint64
}

// RaftHandler defines the methods a Raft node must implement to receive RPCs.
type RaftHandler interface {
	RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error
	AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error
	InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) error
	ClientForward(args *ClientForwardArgs, reply *ClientForwardReply) error
}

// Transport defines the client-side interface for sending RPCs to peer nodes.
type Transport interface {
	RequestVote(addr string, args *RequestVoteArgs, reply *RequestVoteReply) error
	AppendEntries(addr string, args *AppendEntriesArgs, reply *AppendEntriesReply) error
	InstallSnapshot(addr string, args *InstallSnapshotArgs, reply *InstallSnapshotReply) error
	ClientForward(addr string, args *ClientForwardArgs, reply *ClientForwardReply) error
	Close() error
}
