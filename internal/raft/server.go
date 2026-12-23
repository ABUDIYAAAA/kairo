package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
	"github.com/ABUDIYAAAA/kairo/internal/transport"
)

var (
	ErrTimeout = errors.New("raft: proposal timed out")
)

const (
	defaultSnapshotThreshold = 10000
	defaultLeaseDuration     = 200 * time.Millisecond
	maxPeerInflightRPCs      = 16
)

type proposalResult struct {
	item state.Item
	err  error
}

type proposalState struct {
	ch         chan proposalResult
	submitTime time.Time
}

type clientPropKey struct {
	clientID string
	seqNum   uint64
}

type readIndexResponse struct {
	readIndex uint64
	err       error
}

type readWaitReq struct {
	readIndex uint64
	key       string
	ch        chan readResult
}

type readResult struct {
	item state.Item
	err  error
}

type applyBatch struct {
	entries  []storage.LogEntry
	snapshot *Snapshot
}

// ServerMeta is an immutable point-in-time snapshot of hot-path node metadata,
// served lock-free via atomic.Pointer to HTTP/binary middleware.
type ServerMeta struct {
	NodeID            int
	Role              state.Role
	Term              uint64
	LeaderID          int
	ConfRev           uint64
	ActivePeersHeader string
}

// ClusterEvent represents a real-time topology or health change notification.
type ClusterEvent struct {
	Type     string            `json:"type"` // "peer_health", "conf_change", "leader_change", "init"
	NodeID   int               `json:"node_id,omitempty"`
	Addr     string            `json:"addr,omitempty"`
	Healthy  bool              `json:"healthy,omitempty"`
	LeaderID int               `json:"leader_id,omitempty"`
	Term     uint64            `json:"term,omitempty"`
	ConfRev  uint64            `json:"conf_rev,omitempty"`
	Peers    map[string]string `json:"peers,omitempty"`
}

// ServerConfig configures the Raft cluster node runner.
type ServerConfig struct {
	ID                 int
	Addr               string
	Peers              map[int]string // PeerID -> Address (Voters)
	Learners           map[int]string // PeerID -> Address (Learners, optional)
	Storage            storage.Storage
	Transport          transport.Transport
	KVStore            *state.KVStore
	SnapshotThreshold  uint64        // Number of entries before triggering compaction; 0 defaults to 10000
	ProposeTimeout     time.Duration // Max duration for proposals/linearizable reads before returning ErrTimeout (defaults to 500ms)
	DisablePreVote     bool          // If true, disables the Raft §9.6 Pre-Vote protocol (defaults to false / enabled)
	DisableLeaderLease bool          // If true, disables zero-RTT Leader Leases and forces batched ReadIndex
	MaxMemoryBytes     int64         // Maximum in-memory footprint for KV store (0 = unlimited)
	EvictionPolicy     string        // Eviction policy: "reject" (default) or "lru"
}

// RaftServer coordinates I/O (disk persistence and network transport)
// around the pure Raft state machine, Node event loop, and state machine (KV store),
// implementing a pipelined, parallel-fsync, async-apply etcd/raft Ready architecture.
type RaftServer struct {
	id    int
	addr  string
	peers map[int]string

	node      *Node
	storage   storage.Storage
	transport transport.Transport
	kv        *state.KVStore

	snapshotThreshold  uint64
	proposeTimeout     time.Duration
	disableLeaderLease bool
	lastSnapshotIndex  atomic.Uint64
	lastApplied        atomic.Uint64
	snapshotting       atomic.Bool
	compactMu          sync.Mutex

	// Leader Lease state (lock-free fast path for linearizable reads)
	leaseUntilNano atomic.Int64
	leaseCommitIdx atomic.Uint64

	// Lock-free metadata snapshot for HTTP/binary middleware
	meta atomic.Pointer[ServerMeta]

	// Pending RPC channels for reply matching (FIFO slices support pipelined AppendEntries)
	mu              sync.Mutex
	pendingVotes    map[int][]chan transport.RequestVoteReply
	pendingApps     map[int][]chan transport.AppendEntriesReply
	pendingSnaps    map[int][]chan transport.InstallSnapshotReply
	anonProposals   map[uint64]*proposalState
	clientProposals map[clientPropKey]*proposalState
	confProposals   map[uint64]*proposalState
	reqSeq          atomic.Uint64

	// Async apply channel
	applyCh chan applyBatch

	// Internal consensus latency metrics
	totalCommits    atomic.Uint64
	commitLatencyNs atomic.Uint64
	maxCommitNs     atomic.Uint64
	totalApplies    atomic.Uint64
	applyLatencyNs  atomic.Uint64
	maxApplyNs      atomic.Uint64

	// ReadIndex tracking for linearizable reads (Raft §8, Ongaro §6.4)
	pendingReads map[uint64]chan readIndexResponse
	waitingReads []*readWaitReq
	readSeq      atomic.Uint64

	// Dedicated FIFO worker queues per peer for pipelined RPC delivery
	peerChans map[int]chan Message

	// Leader heartbeat tracking & topology events
	peerHealth       map[int]bool
	eventSubscribers map[chan ClusterEvent]struct{}

	// Throttle logging for periodic heartbeats
	lastHeartbeatLog atomic.Int64
	lastLeaderId     atomic.Int64

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// NewRaftServer initializes and starts a Raft cluster node with state machine integration.
func NewRaftServer(cfg ServerConfig) (*RaftServer, error) {
	term, votedFor, err := cfg.Storage.GetState()
	if err != nil {
		return nil, fmt.Errorf("failed to read state: %w", err)
	}

	kv := cfg.KVStore
	if kv == nil {
		kv = state.NewKVStore()
	}
	if cfg.MaxMemoryBytes > 0 || cfg.EvictionPolicy != "" {
		kv.SetMemoryLimit(cfg.MaxMemoryBytes, state.EvictionPolicy(cfg.EvictionPolicy))
	}

	// Restore snapshot if available in storage
	var snapIdx, snapTerm uint64
	var snapConf storage.ConfState
	snapMeta, snapData, err := cfg.Storage.GetSnapshot()
	if err == nil && snapMeta != nil {
		snapIdx = snapMeta.LastIncludedIndex
		snapTerm = snapMeta.LastIncludedTerm
		snapConf = snapMeta.ConfState
		if len(snapData) > 0 {
			if restoreErr := kv.Restore(snapData); restoreErr != nil {
				return nil, fmt.Errorf("failed to restore snapshot into state machine: %w", restoreErr)
			}
		}
	}

	// Read uncompacted log entries
	firstIdx := cfg.Storage.FirstIndex()
	lastIdx := cfg.Storage.LastIndex()
	var entries []storage.LogEntry
	if lastIdx >= firstIdx && firstIdx > 0 {
		entries, err = cfg.Storage.GetEntries(firstIdx, lastIdx+1)
		if err != nil {
			return nil, fmt.Errorf("failed to read log entries: %w", err)
		}
	}

	peerIDs := make([]int, 0, len(cfg.Peers))
	for pid := range cfg.Peers {
		peerIDs = append(peerIDs, pid)
	}
	learnerIDs := make([]int, 0, len(cfg.Learners))
	for lid := range cfg.Learners {
		learnerIDs = append(learnerIDs, lid)
	}
	if len(snapConf.Voters) > 0 || len(snapConf.Learners) > 0 {
		peerIDs = nil
		for _, v := range snapConf.Voters {
			if v != cfg.ID {
				peerIDs = append(peerIDs, v)
			}
		}
		learnerIDs = nil
		for _, l := range snapConf.Learners {
			learnerIDs = append(learnerIDs, l)
		}
	}

	node := StartNode(Config{
		ID:                cfg.ID,
		Peers:             peerIDs,
		Learners:          learnerIDs,
		CurrentTerm:       term,
		VotedFor:          votedFor,
		Entries:           entries,
		LastIncludedIndex: snapIdx,
		LastIncludedTerm:  snapTerm,
		SnapshotData:      snapData,
		PreVote:           !cfg.DisablePreVote,
	})

	tr := cfg.Transport
	if tr == nil {
		tr = transport.NewClient(150 * time.Millisecond)
	}

	threshold := cfg.SnapshotThreshold
	if threshold == 0 {
		threshold = defaultSnapshotThreshold
	}

	proposeTimeout := cfg.ProposeTimeout
	if proposeTimeout <= 0 {
		proposeTimeout = 500 * time.Millisecond
	}

	allPeers := make(map[int]string, len(cfg.Peers)+len(cfg.Learners))
	for pid, paddr := range cfg.Peers {
		allPeers[pid] = paddr
	}
	for lid, laddr := range cfg.Learners {
		allPeers[lid] = laddr
	}

	s := &RaftServer{
		id:                 cfg.ID,
		addr:               cfg.Addr,
		peers:              allPeers,
		node:               node,
		storage:            cfg.Storage,
		transport:          tr,
		kv:                 kv,
		snapshotThreshold:  threshold,
		proposeTimeout:     proposeTimeout,
		disableLeaderLease: cfg.DisableLeaderLease,
		pendingVotes:       make(map[int][]chan transport.RequestVoteReply),
		pendingApps:        make(map[int][]chan transport.AppendEntriesReply),
		pendingSnaps:       make(map[int][]chan transport.InstallSnapshotReply),
		anonProposals:      make(map[uint64]*proposalState),
		clientProposals:    make(map[clientPropKey]*proposalState),
		confProposals:      make(map[uint64]*proposalState),
		applyCh:            make(chan applyBatch, 256),
		pendingReads:       make(map[uint64]chan readIndexResponse),
		peerChans:          make(map[int]chan Message),
		peerHealth:         make(map[int]bool),
		eventSubscribers:   make(map[chan ClusterEvent]struct{}),
		stopCh:             make(chan struct{}),
	}
	s.lastSnapshotIndex.Store(snapIdx)
	s.lastApplied.Store(snapIdx)

	for pid := range allPeers {
		s.peerHealth[pid] = true
	}
	s.refreshMeta()

	for pid, paddr := range allPeers {
		ch := make(chan Message, 8192)
		s.peerChans[pid] = ch
		s.wg.Add(1)
		go s.peerSender(pid, paddr, ch)
	}

	s.wg.Add(2)
	go s.applyWorker()
	go s.run()

	return s, nil
}

func (s *RaftServer) refreshMeta() {
	s.mu.Lock()
	var b strings.Builder
	b.WriteString(strconv.Itoa(s.id))
	b.WriteByte('=')
	b.WriteString(s.addr)
	for id, addr := range s.peers {
		if h, ok := s.peerHealth[id]; !ok || h {
			b.WriteByte(',')
			b.WriteString(strconv.Itoa(id))
			b.WriteByte('=')
			b.WriteString(addr)
		}
	}
	header := b.String()
	s.mu.Unlock()

	s.meta.Store(&ServerMeta{
		NodeID:            s.id,
		Role:              s.node.Role(),
		Term:              s.node.Term(),
		LeaderID:          s.node.Lead(),
		ConfRev:           s.node.ConfRev(),
		ActivePeersHeader: header,
	})
}

// Meta returns a lock-free snapshot of node metadata for HTTP/binary middleware.
func (s *RaftServer) Meta() *ServerMeta {
	return s.meta.Load()
}

// HasValidLease returns true if this node is the leader with an active monotonic quorum lease.
func (s *RaftServer) HasValidLease() bool {
	until := s.leaseUntilNano.Load()
	return until > 0 && time.Now().UnixNano() < until && s.node.Role() == state.Leader
}

func (s *RaftServer) applyWorker() {
	defer s.wg.Done()

	type appliedNotif struct {
		anonSeq   uint64
		clientKey clientPropKey
		confIdx   uint64
		isClient  bool
		isConf    bool
		item      state.Item
		err       error
	}

	var toNotify []appliedNotif

	for {
		select {
		case <-s.stopCh:
			return
		case batch := <-s.applyCh:
			if batch.snapshot != nil {
				if err := s.kv.Restore(batch.snapshot.Data); err != nil {
					slog.Error("failed to restore snapshot into state machine",
						slog.Int("node_id", s.id),
						slog.Any("error", err),
					)
				}
				s.lastSnapshotIndex.Store(batch.snapshot.Metadata.LastIncludedIndex)
				s.lastApplied.Store(batch.snapshot.Metadata.LastIncludedIndex)
			}

			toNotify = toNotify[:0]
			for _, entry := range batch.entries {
				if entry.Type == storage.EntryConfChange {
					s.lastApplied.Store(entry.Index)
					var cc storage.ConfChange
					if err := json.Unmarshal(entry.Data, &cc); err == nil {
						confState, applyErr := s.node.ApplyConfChange(cc)
						if applyErr != nil {
							slog.Error("failed to apply conf change", slog.Any("error", applyErr))
						}
						s.applyConfChangeToServer(cc, confState)
						toNotify = append(toNotify, appliedNotif{confIdx: entry.Index, isConf: true, err: applyErr})
					}
				} else if len(entry.Data) > 0 {
					tApply := time.Now()
					item, clientID, seqNum, applyErr := s.kv.ApplyWithMeta(entry.Data)
					applyNs := uint64(time.Since(tApply).Nanoseconds())
					s.applyLatencyNs.Add(applyNs)
					s.totalApplies.Add(1)
					for {
						cur := s.maxApplyNs.Load()
						if applyNs <= cur || s.maxApplyNs.CompareAndSwap(cur, applyNs) {
							break
						}
					}
					s.lastApplied.Store(entry.Index)

					if clientID != "" {
						toNotify = append(toNotify, appliedNotif{
							clientKey: clientPropKey{clientID: clientID, seqNum: seqNum},
							isClient:  true,
							item:      item,
							err:       applyErr,
						})
					} else if seqNum != 0 {
						toNotify = append(toNotify, appliedNotif{
							anonSeq: seqNum,
							item:    item,
							err:     applyErr,
						})
					}
				} else {
					s.lastApplied.Store(entry.Index)
				}
			}

			if len(toNotify) > 0 {
				s.mu.Lock()
				for _, notif := range toNotify {
					var prop *proposalState
					if notif.isConf {
						if p, ok := s.confProposals[notif.confIdx]; ok {
							delete(s.confProposals, notif.confIdx)
							prop = p
						}
					} else if notif.isClient {
						if p, ok := s.clientProposals[notif.clientKey]; ok {
							delete(s.clientProposals, notif.clientKey)
							prop = p
						}
					} else if notif.anonSeq != 0 {
						if p, ok := s.anonProposals[notif.anonSeq]; ok {
							delete(s.anonProposals, notif.anonSeq)
							prop = p
						}
					}
					if prop != nil {
						if !prop.submitTime.IsZero() {
							commitNs := uint64(time.Since(prop.submitTime).Nanoseconds())
							s.commitLatencyNs.Add(commitNs)
							s.totalCommits.Add(1)
							for {
								cur := s.maxCommitNs.Load()
								if commitNs <= cur || s.maxCommitNs.CompareAndSwap(cur, commitNs) {
									break
								}
							}
						}
						prop.ch <- proposalResult{item: notif.item, err: notif.err}
					}
				}
				s.mu.Unlock()
			}

			// Unblock waiting linearizable reads that reached their readIndex
			curApplied := s.lastApplied.Load()
			s.mu.Lock()
			if len(s.waitingReads) > 0 {
				remaining := s.waitingReads[:0]
				for _, req := range s.waitingReads {
					if req.readIndex <= curApplied {
						item, err := s.kv.Get(req.key)
						req.ch <- readResult{item: item, err: err}
					} else {
						remaining = append(remaining, req)
					}
				}
				s.waitingReads = remaining
			}
			s.mu.Unlock()

			// Async background log compaction check (Raft §7)
			curSnap := s.lastSnapshotIndex.Load()
			if s.snapshotThreshold > 0 && curApplied > curSnap && (curApplied-curSnap) >= s.snapshotThreshold {
				if s.snapshotting.CompareAndSwap(false, true) {
					go func() {
						defer s.snapshotting.Store(false)
						_ = s.maybeCompact()
					}()
				}
			}
		}
	}
}

func (s *RaftServer) run() {
	defer s.wg.Done()

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	leaseRoundStart := time.Now()

	for {
		select {
		case <-s.stopCh:
			return

		case <-ticker.C:
			leaseRoundStart = time.Now()
			s.node.Tick()

		case rd := <-s.node.Ready():
			// Handle role transitions
			if rd.SoftState != nil {
				if rd.SoftState.Role != state.Leader {
					// Immediately revoke Leader Lease on step-down
					s.leaseUntilNano.Store(0)

					// Drop waiting proposals and reads if node lost leadership
					s.mu.Lock()
					for k, prop := range s.anonProposals {
						delete(s.anonProposals, k)
						prop.ch <- proposalResult{err: ErrNotLeader}
					}
					for k, prop := range s.clientProposals {
						delete(s.clientProposals, k)
						prop.ch <- proposalResult{err: ErrNotLeader}
					}
					for k, prop := range s.confProposals {
						delete(s.confProposals, k)
						prop.ch <- proposalResult{err: ErrNotLeader}
					}
					for k, ch := range s.pendingReads {
						delete(s.pendingReads, k)
						ch <- readIndexResponse{err: ErrNotLeader}
					}
					for _, req := range s.waitingReads {
						req.ch <- readResult{err: ErrNotLeader}
					}
					s.waitingReads = nil
					s.mu.Unlock()
				} else {
					leaseRoundStart = time.Now()
				}

				switch rd.SoftState.Role {
				case state.Leader:
					slog.Info("won election",
						slog.Int("node_id", s.id),
						slog.String("role", string(state.Leader)),
						slog.Uint64("term", s.node.Term()),
					)
				case state.Candidate:
					slog.Info("started election",
						slog.Int("node_id", s.id),
						slog.String("role", string(state.Candidate)),
						slog.Uint64("term", s.node.Term()),
					)
				case state.PreCandidate:
					slog.Info("started pre-vote phase",
						slog.Int("node_id", s.id),
						slog.String("role", string(state.PreCandidate)),
						slog.Uint64("term", s.node.Term()),
					)
				case state.Follower:
					if int64(rd.SoftState.Lead) != s.lastLeaderId.Load() && rd.SoftState.Lead != storage.NoVote {
						slog.Info("recognized leader",
							slog.Int("node_id", s.id),
							slog.String("role", string(state.Follower)),
							slog.Int("leader_id", rd.SoftState.Lead),
							slog.Uint64("term", s.node.Term()),
						)
						s.lastLeaderId.Store(int64(rd.SoftState.Lead))
					}
				}

				s.refreshMeta()
				s.broadcastClusterEvent(ClusterEvent{
					Type:     "leader_change",
					LeaderID: rd.SoftState.Lead,
					Term:     s.node.Term(),
					ConfRev:  s.node.ConfRev(),
				})
			}

			// Renew Leader Lease when quorum has confirmed this leader in current term
			if rd.QuorumAck && s.node.Role() == state.Leader {
				s.leaseCommitIdx.Store(rd.CommitIndex)
				s.leaseUntilNano.Store(leaseRoundStart.Add(defaultLeaseDuration).UnixNano())
			}

			// 1. Persist HardState synchronously (Raft Figure 2)
			if rd.HardState != nil {
				if err := s.storage.SaveState(rd.HardState.CurrentTerm, rd.HardState.VotedFor); err != nil {
					slog.Error("failed to save HardState",
						slog.Int("node_id", s.id),
						slog.Any("error", err),
					)
				}
				s.refreshMeta()
			}

			// 2. Persist Snapshot if follower received snapshot from leader (Raft §7)
			if rd.Snapshot != nil {
				if err := s.storage.SaveSnapshot(rd.Snapshot.Metadata, rd.Snapshot.Data); err != nil {
					slog.Error("failed to save snapshot to storage",
						slog.Int("node_id", s.id),
						slog.Any("error", err),
					)
				}
				slog.Info("installed and restored snapshot",
					slog.Int("node_id", s.id),
					slog.Uint64("snapshot_index", rd.Snapshot.Metadata.LastIncludedIndex),
					slog.Uint64("snapshot_term", rd.Snapshot.Metadata.LastIncludedTerm),
				)
			}

			// 3. Parallel Leader Replication + Disk Persistence (etcd/raft optimization):
			// On the leader (when HardState didn't change), dispatch outbound MsgApp messages
			// concurrently with local WAL Append+fsync to overlap leader fsync with follower network+fsync!
			isLeaderParallel := s.node.Role() == state.Leader && rd.HardState == nil && rd.Snapshot == nil
			if isLeaderParallel && len(rd.Messages) > 0 {
				for _, msg := range rd.Messages {
					s.handleOutboundMessage(msg)
				}
			}

			if len(rd.Entries) > 0 {
				if err := s.storage.Append(rd.Entries...); err != nil {
					slog.Error("failed to append log entries",
						slog.Int("node_id", s.id),
						slog.Any("error", err),
					)
				}
			}

			// 4. Enqueue committed entries / snapshot to async applyWorker (ordered FIFO)
			if len(rd.CommittedEntries) > 0 || rd.Snapshot != nil {
				select {
				case s.applyCh <- applyBatch{entries: rd.CommittedEntries, snapshot: rd.Snapshot}:
				case <-s.stopCh:
					return
				}
			}

			// 5. Process confirmed ReadIndex responses (Raft §8, Ongaro §6.4)
			if len(rd.ReadStates) > 0 {
				s.mu.Lock()
				for _, rs := range rd.ReadStates {
					if len(rs.RequestCtx) == 8 {
						reqID := decodeUint64(rs.RequestCtx)
						if ch, ok := s.pendingReads[reqID]; ok {
							delete(s.pendingReads, reqID)
							ch <- readIndexResponse{readIndex: rs.Index}
						}
					}
				}
				s.mu.Unlock()
			}

			// 6. Send outbound messages (for followers or after HardState/Snapshot persist)
			if !isLeaderParallel && len(rd.Messages) > 0 {
				for _, msg := range rd.Messages {
					s.handleOutboundMessage(msg)
				}
			}

			// 7. Advance state machine to release processed Ready batch
			s.node.Advance()
		}
	}
}

func encodeUint64(v uint64) []byte {
	b := make([]byte, 8)
	b[0] = byte(v)
	b[1] = byte(v >> 8)
	b[2] = byte(v >> 16)
	b[3] = byte(v >> 24)
	b[4] = byte(v >> 32)
	b[5] = byte(v >> 40)
	b[6] = byte(v >> 48)
	b[7] = byte(v >> 56)
	return b
}

func decodeUint64(b []byte) uint64 {
	return uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16 | uint64(b[3])<<24 |
		uint64(b[4])<<32 | uint64(b[5])<<40 | uint64(b[6])<<48 | uint64(b[7])<<56
}

func (s *RaftServer) maybeCompact() error {
	s.compactMu.Lock()
	defer s.compactMu.Unlock()

	snapIndex := s.lastApplied.Load()
	lastSnap := s.lastSnapshotIndex.Load()
	if snapIndex <= lastSnap {
		return nil
	}

	snapTerm, err := s.storage.Term(snapIndex)
	if err != nil {
		slog.Warn("cannot determine term for compaction index",
			slog.Uint64("index", snapIndex),
			slog.Any("error", err),
		)
		return err
	}

	data, err := s.kv.Snapshot()
	if err != nil {
		slog.Error("failed to serialize KV snapshot", slog.Any("error", err))
		return err
	}

	meta := storage.SnapshotMeta{
		LastIncludedIndex: snapIndex,
		LastIncludedTerm:  snapTerm,
		ConfState:         s.node.ConfState(),
	}

	if err := s.storage.SaveSnapshot(meta, data); err != nil {
		slog.Error("failed to save snapshot in storage", slog.Any("error", err))
		return err
	}

	s.node.CompactLog(meta, data)
	s.lastSnapshotIndex.Store(snapIndex)

	slog.Info("log compacted and snapshot saved",
		slog.Int("node_id", s.id),
		slog.Uint64("snapshot_index", snapIndex),
		slog.Uint64("snapshot_term", snapTerm),
	)
	return nil
}

func (s *RaftServer) handleOutboundMessage(msg Message) {
	// If message is a reply to a pending incoming RPC, unblock the oldest FIFO RPC handler
	switch msg.Type {
	case MsgVoteResp, MsgPreVoteResp:
		s.mu.Lock()
		if q := s.pendingVotes[msg.To]; len(q) > 0 {
			ch := q[0]
			if len(q) == 1 {
				delete(s.pendingVotes, msg.To)
			} else {
				s.pendingVotes[msg.To] = q[1:]
			}
			s.mu.Unlock()
			ch <- transport.RequestVoteReply{Term: msg.Term, VoteGranted: !msg.Reject}
			return
		}
		s.mu.Unlock()
	case MsgAppResp:
		s.mu.Lock()
		if q := s.pendingApps[msg.To]; len(q) > 0 {
			ch := q[0]
			if len(q) == 1 {
				delete(s.pendingApps, msg.To)
			} else {
				s.pendingApps[msg.To] = q[1:]
			}
			s.mu.Unlock()
			ch <- transport.AppendEntriesReply{Term: msg.Term, Success: !msg.Reject, MatchIndex: msg.Index}
			return
		}
		s.mu.Unlock()
	case MsgSnapResp:
		s.mu.Lock()
		if q := s.pendingSnaps[msg.To]; len(q) > 0 {
			ch := q[0]
			if len(q) == 1 {
				delete(s.pendingSnaps, msg.To)
			} else {
				s.pendingSnaps[msg.To] = q[1:]
			}
			s.mu.Unlock()
			ch <- transport.InstallSnapshotReply{Term: msg.Term}
			return
		}
		s.mu.Unlock()
	}

	// Outgoing RPC to peer delivered through dedicated worker queue
	s.mu.Lock()
	ch, ok := s.peerChans[msg.To]
	s.mu.Unlock()
	if ok {
		select {
		case ch <- msg:
		default:
			// Queue full or peer backlogged, drop to prevent blocking the Ready loop
		}
	}
}

func (s *RaftServer) peerSender(_ int, addr string, ch chan Message) {
	defer s.wg.Done()
	sem := make(chan struct{}, maxPeerInflightRPCs)
	var inflightWG sync.WaitGroup
	defer inflightWG.Wait()

	for {
		select {
		case <-s.stopCh:
			return
		case m, ok := <-ch:
			if !ok {
				return
			}
			// Only drop redundant empty heartbeat MsgApps if newer messages are already queued;
			// NEVER drop non-empty pipelined MsgApps!
			if m.Type == MsgApp && len(m.Entries) == 0 {
				coalescing := true
				for coalescing {
					select {
					case nextM, ok := <-ch:
						if !ok {
							return
						}
						if nextM.Type == MsgApp && len(nextM.Entries) == 0 {
							m = nextM
						} else {
							m = nextM
							coalescing = false
						}
					default:
						coalescing = false
					}
				}
			}

			// Pipeline up to maxPeerInflightRPCs concurrent AppendEntries per peer
			if m.Type == MsgApp {
				select {
				case sem <- struct{}{}:
				case <-s.stopCh:
					return
				}
				inflightWG.Add(1)
				go func(msg Message) {
					defer func() {
						<-sem
						inflightWG.Done()
					}()
					s.sendRPC(msg, addr)
				}(m)
			} else {
				s.sendRPC(m, addr)
			}
		}
	}
}

func (s *RaftServer) sendRPC(m Message, addr string) {
	switch m.Type {
	case MsgVote, MsgPreVote:
		args := transport.RequestVoteArgs{
			Term:         m.Term,
			CandidateId:  m.From,
			LastLogIndex: m.Index,
			LastLogTerm:  m.LogTerm,
			PreVote:      m.Type == MsgPreVote,
		}
		var reply transport.RequestVoteReply
		if err := s.transport.RequestVote(addr, &args, &reply); err == nil {
			if reply.VoteGranted {
				action := "received vote"
				if m.Type == MsgPreVote {
					action = "received pre-vote"
				}
				slog.Info(action,
					slog.Int("node_id", s.id),
					slog.Int("from_peer", m.To),
					slog.Uint64("term", reply.Term),
				)
			} else {
				slog.Debug("peer rejected vote",
					slog.Int("node_id", s.id),
					slog.Int("from_peer", m.To),
					slog.Uint64("term", m.Term),
					slog.Uint64("peer_term", reply.Term),
					slog.Bool("pre_vote", m.Type == MsgPreVote),
				)
			}
			respType := MsgVoteResp
			if m.Type == MsgPreVote {
				respType = MsgPreVoteResp
			}
			_ = s.node.Step(Message{
				Type:   respType,
				From:   m.To,
				To:     m.From,
				Term:   reply.Term,
				Reject: !reply.VoteGranted,
			})
		}

	case MsgApp:
		args := transport.AppendEntriesArgs{
			Term:         m.Term,
			LeaderId:     m.From,
			PrevLogIndex: m.Index,
			PrevLogTerm:  m.LogTerm,
			Entries:      m.Entries,
			LeaderCommit: m.Commit,
		}
		var reply transport.AppendEntriesReply
		if err := s.transport.AppendEntries(addr, &args, &reply); err == nil {
			s.updatePeerLiveness(m.To, true)
			_ = s.node.Step(Message{
				Type:   MsgAppResp,
				From:   m.To,
				To:     m.From,
				Term:   reply.Term,
				Reject: !reply.Success,
				Index:  reply.MatchIndex,
			})
		} else {
			s.updatePeerLiveness(m.To, false)
		}

	case MsgSnap:
		if m.Snapshot == nil {
			return
		}
		args := transport.InstallSnapshotArgs{
			Term:              m.Term,
			LeaderId:          m.From,
			LastIncludedIndex: m.Snapshot.Metadata.LastIncludedIndex,
			LastIncludedTerm:  m.Snapshot.Metadata.LastIncludedTerm,
			Data:              m.Snapshot.Data,
		}
		var reply transport.InstallSnapshotReply
		if err := s.transport.InstallSnapshot(addr, &args, &reply); err == nil {
			s.updatePeerLiveness(m.To, true)
			_ = s.node.Step(Message{
				Type: MsgSnapResp,
				From: m.To,
				To:   m.From,
				Term: reply.Term,
			})
		} else {
			s.updatePeerLiveness(m.To, false)
		}
	}
}

func removePendingVote(m map[int][]chan transport.RequestVoteReply, id int, target chan transport.RequestVoteReply) {
	q := m[id]
	for i, c := range q {
		if c == target {
			q = append(q[:i], q[i+1:]...)
			if len(q) == 0 {
				delete(m, id)
			} else {
				m[id] = q
			}
			return
		}
	}
}

func removePendingApp(m map[int][]chan transport.AppendEntriesReply, id int, target chan transport.AppendEntriesReply) {
	q := m[id]
	for i, c := range q {
		if c == target {
			q = append(q[:i], q[i+1:]...)
			if len(q) == 0 {
				delete(m, id)
			} else {
				m[id] = q
			}
			return
		}
	}
}

func removePendingSnap(m map[int][]chan transport.InstallSnapshotReply, id int, target chan transport.InstallSnapshotReply) {
	q := m[id]
	for i, c := range q {
		if c == target {
			q = append(q[:i], q[i+1:]...)
			if len(q) == 0 {
				delete(m, id)
			} else {
				m[id] = q
			}
			return
		}
	}
}

// RequestVote handles an incoming RequestVote RPC from network transport.
func (s *RaftServer) RequestVote(args *transport.RequestVoteArgs, reply *transport.RequestVoteReply) error {
	ch := make(chan transport.RequestVoteReply, 1)

	s.mu.Lock()
	s.pendingVotes[args.CandidateId] = append(s.pendingVotes[args.CandidateId], ch)
	s.mu.Unlock()

	msgType := MsgVote
	if args.PreVote {
		msgType = MsgPreVote
	}

	msg := Message{
		Type:    msgType,
		From:    args.CandidateId,
		To:      s.id,
		Term:    args.Term,
		Index:   args.LastLogIndex,
		LogTerm: args.LastLogTerm,
	}

	if err := s.node.Step(msg); err != nil {
		s.mu.Lock()
		removePendingVote(s.pendingVotes, args.CandidateId, ch)
		s.mu.Unlock()
		return err
	}

	timer := time.NewTimer(200 * time.Millisecond)
	defer timer.Stop()

	select {
	case res := <-ch:
		*reply = res
		return nil

	case <-timer.C:
		s.mu.Lock()
		removePendingVote(s.pendingVotes, args.CandidateId, ch)
		s.mu.Unlock()
		return fmt.Errorf("timeout waiting for vote processing")

	case <-s.stopCh:
		return ErrStopped
	}
}

// AppendEntries handles an incoming AppendEntries RPC from network transport.
func (s *RaftServer) AppendEntries(args *transport.AppendEntriesArgs, reply *transport.AppendEntriesReply) error {
	ch := make(chan transport.AppendEntriesReply, 1)

	s.mu.Lock()
	s.pendingApps[args.LeaderId] = append(s.pendingApps[args.LeaderId], ch)
	s.mu.Unlock()

	msg := Message{
		Type:    MsgApp,
		From:    args.LeaderId,
		To:      s.id,
		Term:    args.Term,
		Index:   args.PrevLogIndex,
		LogTerm: args.PrevLogTerm,
		Entries: args.Entries,
		Commit:  args.LeaderCommit,
	}

	if err := s.node.Step(msg); err != nil {
		s.mu.Lock()
		removePendingApp(s.pendingApps, args.LeaderId, ch)
		s.mu.Unlock()
		return err
	}

	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()

	select {
	case res := <-ch:
		*reply = res
		now := time.Now().UnixNano()
		last := s.lastHeartbeatLog.Load()
		if now-last >= int64(2*time.Second) || s.lastLeaderId.Load() != int64(args.LeaderId) {
			if s.lastHeartbeatLog.CompareAndSwap(last, now) {
				s.lastLeaderId.Store(int64(args.LeaderId))
				slog.Info("received heartbeat",
					slog.Int("node_id", s.id),
					slog.Int("leader_id", args.LeaderId),
					slog.Uint64("term", args.Term),
				)
			}
		}
		return nil

	case <-timer.C:
		s.mu.Lock()
		removePendingApp(s.pendingApps, args.LeaderId, ch)
		s.mu.Unlock()
		return fmt.Errorf("timeout waiting for append processing")

	case <-s.stopCh:
		return ErrStopped
	}
}

// InstallSnapshot handles an incoming InstallSnapshot RPC from network transport (Raft §7).
func (s *RaftServer) InstallSnapshot(args *transport.InstallSnapshotArgs, reply *transport.InstallSnapshotReply) error {
	ch := make(chan transport.InstallSnapshotReply, 1)

	s.mu.Lock()
	s.pendingSnaps[args.LeaderId] = append(s.pendingSnaps[args.LeaderId], ch)
	s.mu.Unlock()

	msg := Message{
		Type: MsgSnap,
		From: args.LeaderId,
		To:   s.id,
		Term: args.Term,
		Snapshot: &Snapshot{
			Metadata: storage.SnapshotMeta{
				LastIncludedIndex: args.LastIncludedIndex,
				LastIncludedTerm:  args.LastIncludedTerm,
			},
			Data: args.Data,
		},
	}

	if err := s.node.Step(msg); err != nil {
		s.mu.Lock()
		removePendingSnap(s.pendingSnaps, args.LeaderId, ch)
		s.mu.Unlock()
		return err
	}

	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()

	select {
	case res := <-ch:
		*reply = res
		slog.Info("processed InstallSnapshot RPC",
			slog.Int("node_id", s.id),
			slog.Int("leader_id", args.LeaderId),
			slog.Uint64("snapshot_index", args.LastIncludedIndex),
		)
		return nil

	case <-timer.C:
		s.mu.Lock()
		removePendingSnap(s.pendingSnaps, args.LeaderId, ch)
		s.mu.Unlock()
		return fmt.Errorf("timeout waiting for snapshot processing")

	case <-s.stopCh:
		return ErrStopped
	}
}

// Propose submits a state machine command and blocks until linearizable quorum commitment.
func (s *RaftServer) Propose(cmd state.Command) (state.Item, error) {
	return s.ProposeWithTimeout(cmd, s.proposeTimeout)
}

// ProposeWithTimeout submits a state machine command with a caller-specified timeout.
func (s *RaftServer) ProposeWithTimeout(cmd state.Command, timeout time.Duration) (state.Item, error) {
	if s.Role() != state.Leader {
		return state.Item{}, ErrNotLeader
	}

	ch := make(chan proposalResult, 1)
	prop := &proposalState{ch: ch, submitTime: time.Now()}

	var isClient bool
	var anonSeq uint64
	var cKey clientPropKey

	if cmd.ClientID == "" {
		// Anonymous proposal: correlate via uint64 sequence only (zero string allocs, zero KVStore clientSessions leak)
		anonSeq = s.reqSeq.Add(1)
		cmd.SequenceNum = anonSeq
		s.mu.Lock()
		s.anonProposals[anonSeq] = prop
		s.mu.Unlock()
	} else {
		isClient = true
		cKey = clientPropKey{clientID: cmd.ClientID, seqNum: cmd.SequenceNum}
		s.mu.Lock()
		s.clientProposals[cKey] = prop
		s.mu.Unlock()
	}

	data := state.EncodeCommand(&cmd)

	if err := s.node.Propose(data); err != nil {
		s.mu.Lock()
		if isClient {
			delete(s.clientProposals, cKey)
		} else {
			delete(s.anonProposals, anonSeq)
		}
		s.mu.Unlock()
		return state.Item{}, err
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case res := <-ch:
		return res.item, res.err
	case <-timer.C:
		s.mu.Lock()
		if isClient {
			delete(s.clientProposals, cKey)
		} else {
			delete(s.anonProposals, anonSeq)
		}
		s.mu.Unlock()
		return state.Item{}, ErrTimeout
	case <-s.stopCh:
		return state.Item{}, ErrStopped
	}
}

// PutWithVersion submits a key-value write operation through Raft consensus with optional atomic CAS.
func (s *RaftServer) PutWithVersion(key, value string, expectedVersion *uint64) (state.Item, error) {
	return s.Propose(state.Command{
		Op:              state.OpPut,
		Key:             key,
		Value:           value,
		ExpectedVersion: expectedVersion,
	})
}

// Put submits an unconditional key-value write operation through Raft consensus.
func (s *RaftServer) Put(key, value string) (state.Item, error) {
	return s.PutWithVersion(key, value, nil)
}

// Delete submits a key deletion operation through Raft consensus.
func (s *RaftServer) Delete(key string) (state.Item, error) {
	return s.Propose(state.Command{Op: state.OpDelete, Key: key})
}

// Get reads directly from the local state machine.
func (s *RaftServer) Get(key string) (state.Item, error) {
	return s.kv.Get(key)
}

// ScanPrefix reads all items whose keys start with prefix directly from local state machine.
func (s *RaftServer) ScanPrefix(prefix string) map[string]state.Item {
	return s.kv.ScanPrefix(prefix)
}

// LinearizableGet executes a strictly linearizable read.
// When Leader Lease is valid, serves directly from local KVStore in zero RTTs;
// otherwise falls back to batched ReadIndex quorum confirmation.
func (s *RaftServer) LinearizableGet(key string) (state.Item, error) {
	return s.LinearizableGetWithTimeout(key, s.proposeTimeout)
}

// LinearizableReadIndex obtains a safely committed readIndex.
// Uses the lock-free Leader Lease fast path when valid, falling back to batched ReadIndex.
func (s *RaftServer) LinearizableReadIndex(timeout time.Duration) (uint64, error) {
	if s.Role() != state.Leader {
		return 0, ErrNotLeader
	}

	// Zero-RTT Leader Lease fast path
	if !s.disableLeaderLease && s.HasValidLease() {
		return s.node.CommitIndex(), nil
	}

	reqID := s.readSeq.Add(1)
	readIndexCh := make(chan readIndexResponse, 1)

	s.mu.Lock()
	s.pendingReads[reqID] = readIndexCh
	s.mu.Unlock()

	if err := s.node.ReadIndex(encodeUint64(reqID)); err != nil {
		s.mu.Lock()
		delete(s.pendingReads, reqID)
		s.mu.Unlock()
		return 0, err
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case res := <-readIndexCh:
		if res.err != nil {
			return 0, res.err
		}
		return res.readIndex, nil
	case <-timer.C:
		s.mu.Lock()
		delete(s.pendingReads, reqID)
		s.mu.Unlock()
		return 0, ErrTimeout
	case <-s.stopCh:
		return 0, ErrStopped
	}
}

// waitAppliedAndGet waits until the node's local state machine has applied all writes
// up to readIndex, then reads the requested key from the local state machine.
func (s *RaftServer) waitAppliedAndGet(key string, readIndex uint64, timeout time.Duration) (state.Item, error) {
	if s.lastApplied.Load() >= readIndex {
		return s.kv.Get(key)
	}

	waitCh := make(chan readResult, 1)
	s.mu.Lock()
	if s.lastApplied.Load() >= readIndex {
		s.mu.Unlock()
		return s.kv.Get(key)
	}
	s.waitingReads = append(s.waitingReads, &readWaitReq{
		readIndex: readIndex,
		key:       key,
		ch:        waitCh,
	})
	s.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case res := <-waitCh:
		return res.item, res.err
	case <-timer.C:
		return state.Item{}, ErrTimeout
	case <-s.stopCh:
		return state.Item{}, ErrStopped
	}
}

// LinearizableGetWithTimeout executes a linearizable read with a caller-provided timeout.
func (s *RaftServer) LinearizableGetWithTimeout(key string, timeout time.Duration) (state.Item, error) {
	// Zero-RTT, zero-alloc Leader Lease fast path
	if !s.disableLeaderLease && s.HasValidLease() {
		commitIdx := s.node.CommitIndex()
		if s.lastApplied.Load() >= commitIdx {
			return s.kv.Get(key)
		}
		return s.waitAppliedAndGet(key, commitIdx, timeout)
	}

	readIndex, err := s.LinearizableReadIndex(timeout)
	if err != nil {
		return state.Item{}, err
	}
	return s.waitAppliedAndGet(key, readIndex, timeout)
}

// Snapshot manually forces a synchronous snapshot creation and log compaction.
func (s *RaftServer) Snapshot() error {
	return s.maybeCompact()
}

// KV returns the underlying KVStore.
func (s *RaftServer) KV() *state.KVStore {
	return s.kv
}

// MemoryStats returns the tracked memory footprint, max capacity, and eviction policy of the KV store.
func (s *RaftServer) MemoryStats() (int64, int64, state.EvictionPolicy) {
	return s.kv.MemoryStats()
}

// Role returns current node role (lock-free).
func (s *RaftServer) Role() state.Role {
	return s.node.Role()
}

// Term returns current node term (lock-free).
func (s *RaftServer) Term() uint64 {
	return s.node.Term()
}

// ID returns the node ID.
func (s *RaftServer) ID() int {
	return s.id
}

// Leader returns the ID of the current leader recognized by the node (lock-free).
func (s *RaftServer) Leader() int {
	return s.node.Lead()
}

// LastApplied returns the highest log index applied to the node's state machine.
func (s *RaftServer) LastApplied() uint64 {
	return s.lastApplied.Load()
}

// ClientForward handles forwarded operations from follower nodes to the leader.
func (s *RaftServer) ClientForward(args *transport.ClientForwardArgs, reply *transport.ClientForwardReply) error {
	if s.Role() != state.Leader {
		reply.Error = ErrNotLeader.Error()
		return ErrNotLeader
	}

	switch args.Op {
	case "PUT":
		item, err := s.Propose(state.Command{
			Op:              state.OpPut,
			Key:             args.Key,
			Value:           args.Value,
			ClientID:        args.ClientID,
			SequenceNum:     args.SeqNum,
			ExpectedVersion: args.ExpectedVersion,
		})
		if err != nil {
			reply.Error = err.Error()
			return err
		}
		reply.Item = item
		reply.Status = "ok"
		return nil

	case "DELETE":
		item, err := s.Propose(state.Command{
			Op:          state.OpDelete,
			Key:         args.Key,
			ClientID:    args.ClientID,
			SequenceNum: args.SeqNum,
		})
		if err != nil {
			reply.Error = err.Error()
			return err
		}
		reply.Item = item
		reply.Status = "deleted"
		return nil

	case "READ_INDEX":
		readIndex, err := s.LinearizableReadIndex(s.proposeTimeout)
		if err != nil {
			reply.Error = err.Error()
			return err
		}
		reply.ReadIndex = readIndex
		reply.Status = "ok"
		return nil

	case "CONF_CHANGE":
		if args.ConfChange == nil {
			return errors.New("missing ConfChange in forwarded request")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.ProposeConfChange(ctx, *args.ConfChange); err != nil {
			reply.Error = err.Error()
			return err
		}
		reply.Status = "applied"
		reply.ConfState = s.node.ConfState()
		return nil

	default:
		return fmt.Errorf("unknown forwarded operation: %s", args.Op)
	}
}

func (s *RaftServer) forwardToLeader(args transport.ClientForwardArgs) (transport.ClientForwardReply, error) {
	leaderID := s.Leader()
	if leaderID == storage.NoVote {
		return transport.ClientForwardReply{}, ErrNotLeader
	}

	s.mu.Lock()
	leaderAddr, ok := s.peers[leaderID]
	s.mu.Unlock()
	if !ok || leaderAddr == "" {
		return transport.ClientForwardReply{}, fmt.Errorf("leader address for node %d unknown", leaderID)
	}

	var reply transport.ClientForwardReply
	if err := s.transport.ClientForward(leaderAddr, &args, &reply); err != nil {
		return transport.ClientForwardReply{}, fmt.Errorf("failed to forward %s to leader %d: %w", args.Op, leaderID, err)
	}
	return reply, nil
}

// ExecuteOrForwardPut executes a PUT if leader, or transparently forwards to the cluster leader if follower.
func (s *RaftServer) ExecuteOrForwardPut(key, value string, expectedVersion *uint64) (state.Item, error) {
	if s.Role() == state.Leader {
		return s.PutWithVersion(key, value, expectedVersion)
	}

	reply, err := s.forwardToLeader(transport.ClientForwardArgs{
		Op:              "PUT",
		Key:             key,
		Value:           value,
		ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return state.Item{}, err
	}
	if reply.Error != "" {
		switch reply.Error {
		case state.ErrVersionMismatch.Error():
			return state.Item{}, state.ErrVersionMismatch
		case state.ErrMemoryLimitExceeded.Error():
			return state.Item{}, state.ErrMemoryLimitExceeded
		default:
			return state.Item{}, errors.New(reply.Error)
		}
	}
	return reply.Item, nil
}

// ExecuteOrForwardDelete executes a DELETE if leader, or transparently forwards to the cluster leader if follower.
func (s *RaftServer) ExecuteOrForwardDelete(key string) (state.Item, error) {
	if s.Role() == state.Leader {
		return s.Delete(key)
	}

	reply, err := s.forwardToLeader(transport.ClientForwardArgs{
		Op:  "DELETE",
		Key: key,
	})
	if err != nil {
		return state.Item{}, err
	}
	if reply.Error != "" {
		if reply.Error == state.ErrKeyNotFound.Error() {
			return state.Item{}, state.ErrKeyNotFound
		}
		return state.Item{}, errors.New(reply.Error)
	}
	return reply.Item, nil
}

// ExecuteOrForwardLinearizableGet executes a linearizable read.
func (s *RaftServer) ExecuteOrForwardLinearizableGet(key string) (state.Item, error) {
	if s.Role() == state.Leader {
		return s.LinearizableGet(key)
	}

	reply, err := s.forwardToLeader(transport.ClientForwardArgs{Op: "READ_INDEX"})
	if err != nil {
		return state.Item{}, err
	}
	if reply.Error != "" {
		if reply.Error == ErrNotLeader.Error() {
			return state.Item{}, ErrNotLeader
		}
		return state.Item{}, errors.New(reply.Error)
	}

	return s.waitAppliedAndGet(key, reply.ReadIndex, s.proposeTimeout)
}

func (s *RaftServer) applyConfChangeToServer(cc storage.ConfChange, _ storage.ConfState) {
	s.mu.Lock()
	switch cc.Type {
	case storage.ConfAddLearner:
		s.peers[cc.NodeID] = cc.Addr
		s.peerHealth[cc.NodeID] = true
		if cc.NodeID != s.id {
			if _, exists := s.peerChans[cc.NodeID]; !exists {
				ch := make(chan Message, 8192)
				s.peerChans[cc.NodeID] = ch
				s.wg.Add(1)
				go s.peerSender(cc.NodeID, cc.Addr, ch)
			}
		}
		slog.Info("added learner to cluster", slog.Int("node_id", cc.NodeID), slog.String("addr", cc.Addr))

	case storage.ConfPromoteVoter:
		slog.Info("promoted learner to voter", slog.Int("node_id", cc.NodeID))

	case storage.ConfRemoveNode:
		if ch, exists := s.peerChans[cc.NodeID]; exists {
			close(ch)
			delete(s.peerChans, cc.NodeID)
		}
		delete(s.peers, cc.NodeID)
		delete(s.peerHealth, cc.NodeID)

		if cc.NodeID == s.id {
			slog.Info("node removed from cluster", slog.Int("node_id", s.id))
		}
	}

	peersCopy := make(map[string]string, len(s.peers)+1)
	for id, addr := range s.peers {
		peersCopy[strconv.Itoa(id)] = addr
	}
	peersCopy[strconv.Itoa(s.id)] = s.addr
	s.mu.Unlock()

	s.refreshMeta()
	s.broadcastClusterEvent(ClusterEvent{
		Type:     "conf_change",
		NodeID:   cc.NodeID,
		Addr:     cc.Addr,
		LeaderID: s.Leader(),
		Term:     s.Term(),
		ConfRev:  s.ConfRev(),
		Peers:    peersCopy,
	})
}

func (s *RaftServer) updatePeerLiveness(peerID int, healthy bool) {
	s.mu.Lock()
	old, exists := s.peerHealth[peerID]
	if exists && old == healthy {
		s.mu.Unlock()
		return
	}
	s.peerHealth[peerID] = healthy
	addr := s.peers[peerID]
	s.mu.Unlock()

	s.refreshMeta()
	s.broadcastClusterEvent(ClusterEvent{
		Type:     "peer_health",
		NodeID:   peerID,
		Addr:     addr,
		Healthy:  healthy,
		LeaderID: s.Leader(),
		Term:     s.Term(),
		ConfRev:  s.ConfRev(),
	})
}

func (s *RaftServer) broadcastClusterEvent(ev ClusterEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ch := range s.eventSubscribers {
		select {
		case ch <- ev:
		default:
		}
	}
}

// SubscribeClusterEvents registers a listener for real-time cluster membership and health events.
func (s *RaftServer) SubscribeClusterEvents() (<-chan ClusterEvent, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch := make(chan ClusterEvent, 128)
	s.eventSubscribers[ch] = struct{}{}
	unsub := func() {
		s.mu.Lock()
		delete(s.eventSubscribers, ch)
		s.mu.Unlock()
	}
	return ch, unsub
}

// ConfRev returns the current monotonic configuration revision counter (lock-free).
func (s *RaftServer) ConfRev() uint64 {
	return s.node.ConfRev()
}

// PeerHealth returns a snapshot of peer liveness based on leader heartbeats.
func (s *RaftServer) PeerHealth() map[int]bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	res := make(map[int]bool, len(s.peers)+1)
	res[s.id] = true
	for id := range s.peers {
		if h, ok := s.peerHealth[id]; ok {
			res[id] = h
		} else {
			res[id] = true
		}
	}
	return res
}

// ActivePeersHeader returns a precomputed comma-separated list of active peers (lock-free, zero-alloc).
func (s *RaftServer) ActivePeersHeader() string {
	return s.meta.Load().ActivePeersHeader
}

// ProposeConfChange submits a membership change to the cluster leader and waits for its commitment.
func (s *RaftServer) ProposeConfChange(ctx context.Context, cc storage.ConfChange) error {
	if s.Role() != state.Leader {
		return ErrNotLeader
	}

	lastIdx := s.node.LastIndex() + 1
	ch := make(chan proposalResult, 1)

	s.mu.Lock()
	s.confProposals[lastIdx] = &proposalState{ch: ch, submitTime: time.Now()}
	s.mu.Unlock()

	if err := s.node.ProposeConfChange(cc); err != nil {
		s.mu.Lock()
		delete(s.confProposals, lastIdx)
		s.mu.Unlock()
		return err
	}

	select {
	case <-ctx.Done():
		s.mu.Lock()
		delete(s.confProposals, lastIdx)
		s.mu.Unlock()
		return ctx.Err()
	case <-s.stopCh:
		return ErrStopped
	case res := <-ch:
		return res.err
	}
}

// ExecuteOrForwardConfChange executes a membership change if leader, or transparently forwards to leader if follower.
func (s *RaftServer) ExecuteOrForwardConfChange(ctx context.Context, cc storage.ConfChange) (storage.ConfState, error) {
	if s.Role() == state.Leader {
		if err := s.ProposeConfChange(ctx, cc); err != nil {
			return storage.ConfState{}, err
		}
		return s.node.ConfState(), nil
	}

	reply, err := s.forwardToLeader(transport.ClientForwardArgs{
		Op:         "CONF_CHANGE",
		ConfChange: &cc,
	})
	if err != nil {
		return storage.ConfState{}, err
	}
	if reply.Error != "" {
		return storage.ConfState{}, errors.New(reply.Error)
	}
	return reply.ConfState, nil
}

// Members returns the active leader ID, term, current ConfState (voters and learners), and known peer addresses.
func (s *RaftServer) Members() (int, uint64, storage.ConfState, map[int]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	peersCopy := make(map[int]string, len(s.peers)+1)
	for id, addr := range s.peers {
		peersCopy[id] = addr
	}
	peersCopy[s.id] = s.addr
	return s.Leader(), s.Term(), s.node.ConfState(), peersCopy
}

// WatcherHub returns the active WatcherHub attached to the node's state machine.
func (s *RaftServer) WatcherHub() *state.WatcherHub {
	return s.kv.WatcherHub()
}

// Watch registers a real-time subscription for exact keys or string prefixes.
func (s *RaftServer) Watch(ctx context.Context, key string, prefix bool, sinceRev uint64) (<-chan state.WatchEvent, []state.WatchEvent, func(), error) {
	hub := s.kv.WatcherHub()
	if hub == nil {
		return nil, nil, nil, errors.New("watcher hub not initialized")
	}

	w, replayed, err := hub.Watch(key, prefix, sinceRev)
	if err != nil {
		return nil, nil, nil, err
	}

	cancel := func() {
		w.Close()
	}

	go func() {
		select {
		case <-ctx.Done():
			w.Close()
		case <-s.stopCh:
			w.Close()
		}
	}()

	return w.Events, replayed, cancel, nil
}

// Revision returns the current applied state machine revision.
func (s *RaftServer) Revision() uint64 {
	return s.kv.Revision()
}

// LatencyMetrics returns average commit latency, max commit latency, total commits,
// and average apply latency, max apply latency, and total applies.
func (s *RaftServer) LatencyMetrics() (avgCommit, maxCommit time.Duration, totalCommits uint64, avgApply, maxApply time.Duration, totalApplies uint64) {
	tc := s.totalCommits.Load()
	if tc > 0 {
		avgCommit = time.Duration(s.commitLatencyNs.Load() / tc)
	}
	maxCommit = time.Duration(s.maxCommitNs.Load())

	ta := s.totalApplies.Load()
	if ta > 0 {
		avgApply = time.Duration(s.applyLatencyNs.Load() / ta)
	}
	maxApply = time.Duration(s.maxApplyNs.Load())

	return avgCommit, maxCommit, tc, avgApply, maxApply, ta
}

// Stop gracefully shuts down the server, node loop, and transports.
func (s *RaftServer) Stop() {
	select {
	case <-s.stopCh:
		return
	default:
		close(s.stopCh)
	}

	s.node.Stop()
	_ = s.transport.Close()
	s.wg.Wait()
}
