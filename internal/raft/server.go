package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/lsm"
	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
	"github.com/ABUDIYAAAA/kairo/internal/transport"
)

var (
	ErrTimeout      = errors.New("raft: proposal timed out")
	ErrStorageFatal = errors.New("raft: fatal storage persistence error")
)

const (
	defaultSnapshotThreshold = 10000
	defaultLeaseDuration     = 200 * time.Millisecond
	maxPeerInflightRPCs      = 16
)

var processEpoch = time.Now()

// monoNow returns strictly monotonic nanoseconds elapsed since processEpoch (> 0),
// immune to wall-clock NTP adjustments.
func monoNow() int64 {
	return int64(time.Since(processEpoch)) + 1
}

type applyBatch struct {
	entries  []storage.LogEntry
	snapshot *Snapshot
}

type snapCapture struct {
	index     uint64
	confState storage.ConfState
	snapState *state.SnapshotState
	noop      bool
}

type snapshotReceiver struct {
	mu        sync.Mutex
	active    bool
	term      uint64
	leaderID  int
	lastIndex uint64
	lastTerm  uint64
	confState storage.ConfState
	offset    uint64
	file      *os.File
	path      string
}

func (r *snapshotReceiver) resetLocked() {
	if r.file != nil {
		_ = r.file.Close()
		r.file = nil
	}
	if r.path != "" {
		_ = os.Remove(r.path)
		r.path = ""
	}
	r.active = false
	r.term = 0
	r.leaderID = 0
	r.lastIndex = 0
	r.lastTerm = 0
	r.confState = storage.ConfState{}
	r.offset = 0
}

func (r *snapshotReceiver) close() {
	r.mu.Lock()
	r.resetLocked()
	r.mu.Unlock()
}

type snapCaptureResp struct {
	cap snapCapture
	err error
}

type snapCaptureReq struct {
	resp chan snapCaptureResp
}

// ServerConfig configures the Raft cluster node runner.
type ServerConfig struct {
	ID                 int
	Addr               string
	ClientAddr         string         // Advertised HTTP client address for proxy/client discovery (never internal Raft RPC port)
	Peers              map[int]string // PeerID -> Internal Raft RPC Address (Voters)
	Learners           map[int]string // PeerID -> Internal Raft RPC Address (Learners, optional)
	ClientPeers        map[int]string // PeerID -> Advertised HTTP client address (optional)
	Storage            storage.Storage
	Transport          transport.Transport
	KVStore            *state.KVStore
	SnapshotThreshold      uint64        // Number of entries before triggering compaction; 0 defaults to 10000
	TickInterval           time.Duration // Raft logical clock tick interval (defaults to 50ms)
	ElectionTicks          int           // Min election timeout in ticks (defaults to 10)
	HeartbeatTicks         int           // Leader heartbeat interval in ticks (defaults to 2)
	LeaderLeaseDuration    time.Duration // Leader lease duration for zero-RTT linearizable reads (defaults to 200ms)
	ProposeTimeout         time.Duration // Max duration for proposals/linearizable reads before returning ErrTimeout (defaults to 500ms)
	DisablePreVote         bool          // If true, disables the Raft §9.6 Pre-Vote protocol (defaults to false / enabled)
	DisableLeaderLease     bool          // If true, disables zero-RTT Leader Leases and forces batched ReadIndex
	MaxMemoryBytes         int64         // Maximum in-memory footprint for KV store (0 = unlimited)
	EvictionPolicy         string        // Eviction policy: "reject" (default) or "lru"
	WatcherHistoryCapacity int           // Event replay ring buffer capacity (0 defaults to 65,536)
	WatcherMaxWatchers     int           // Maximum concurrent active watchers (0 defaults to 10,000)
	WatcherChanCap         int           // Per-watcher event channel buffer size (0 defaults to 2,048)
	OnFatalError           func(error)   // Optional hook invoked asynchronously when a fatal storage persistence error halts the node
	StorageEngine          string        // Optional v2 storage engine ("memory" default, or "lsm" for disk-backed LSM+MVCC)
	LSMDir                 string        // Directory for LSM SSTable files when StorageEngine == "lsm"
}

// RaftServer coordinates the Ready persistence/apply loop around the pure Raft FSM,
// delegating RPC correlation, proposal tracking, peer topology/events, and leader
// forwarding to focused, single-owner modules.
type RaftServer struct {
	id   int
	addr string

	node      *Node
	storage   storage.Storage
	transport transport.Transport
	kv        *state.KVStore

	rpcs      *rpcCorrelator
	proposals *proposalTracker
	directory *ClusterDirectory
	router    *ClientRouter

	snapshotThreshold  uint64
	tickInterval       time.Duration
	leaseDuration      time.Duration
	proposeTimeout     time.Duration
	disableLeaderLease bool
	onFatalError       func(error)

	lastSnapshotIndex atomic.Uint64
	lastApplied       atomic.Uint64
	snapshotting      atomic.Bool
	compactMu         sync.Mutex
	snapRecv          snapshotReceiver

	// Leader Lease state (lock-free fast path for linearizable reads)
	leaseUntilNano atomic.Int64
	leaseCommitIdx atomic.Uint64

	// Async apply channel, serialized snapshot capture channel, and apply latency metrics
	applyCh        chan applyBatch
	snapReqCh      chan snapCaptureReq
	totalApplies   atomic.Uint64
	applyLatencyNs atomic.Uint64
	maxApplyNs     atomic.Uint64

	// Throttle logging for periodic heartbeats
	lastHeartbeatLog atomic.Int64
	lastLeaderId     atomic.Int64

	// Fail-stop & shutdown coordination
	fatalOnce sync.Once
	fatalErr  atomic.Pointer[error]
	stopOnce  sync.Once
	stopCh    chan struct{}
	wg        sync.WaitGroup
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
	if cfg.StorageEngine == "lsm" && cfg.LSMDir != "" {
		lsmDB, lsmErr := lsm.Open(cfg.LSMDir, 4<<20)
		if lsmErr != nil {
			return nil, fmt.Errorf("failed to open LSM storage engine at %s: %w", cfg.LSMDir, lsmErr)
		}
		kv.AttachLSM(lsmDB)
	}
	if cfg.MaxMemoryBytes > 0 || cfg.EvictionPolicy != "" {
		kv.SetMemoryLimit(cfg.MaxMemoryBytes, state.EvictionPolicy(cfg.EvictionPolicy))
	}
	if cfg.WatcherHistoryCapacity > 0 {
		kv.SetWatcherHub(state.NewWatcherHub(cfg.WatcherHistoryCapacity))
	}
	if hub := kv.WatcherHub(); hub != nil {
		if cfg.WatcherMaxWatchers > 0 {
			hub.SetMaxWatchers(cfg.WatcherMaxWatchers)
		}
		if cfg.WatcherChanCap > 0 {
			hub.SetWatcherChanCap(cfg.WatcherChanCap)
		}
	}

	// Restore snapshot if available in storage
	var snapIdx, snapTerm uint64
	var snapConf storage.ConfState
	snapMeta, snapData, err := cfg.Storage.GetSnapshot()
	if err != nil {
		return nil, fmt.Errorf("failed to load snapshot from storage: %w", err)
	}
	if snapMeta != nil {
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
		ElectionTimeout:   cfg.ElectionTicks,
		HeartbeatTimeout:  cfg.HeartbeatTicks,
		PreVote:           !cfg.DisablePreVote,
		LogReader:         cfg.Storage.GetEntries,
	})

	tr := cfg.Transport
	if tr == nil {
		tr = transport.NewClient(150 * time.Millisecond)
	}

	threshold := cfg.SnapshotThreshold
	if threshold == 0 {
		threshold = defaultSnapshotThreshold
	}

	tickInterval := cfg.TickInterval
	if tickInterval <= 0 {
		tickInterval = 50 * time.Millisecond
	}

	leaseDuration := cfg.LeaderLeaseDuration
	if leaseDuration <= 0 {
		leaseDuration = defaultLeaseDuration
	}

	proposeTimeout := cfg.ProposeTimeout
	if proposeTimeout <= 0 {
		proposeTimeout = 500 * time.Millisecond
	}

	allPeers := make(map[int]string, len(cfg.Peers)+len(cfg.Learners)+len(snapConf.Peers))
	for pid, paddr := range cfg.Peers {
		allPeers[pid] = paddr
	}
	for lid, laddr := range cfg.Learners {
		allPeers[lid] = laddr
	}
	for pid, paddr := range snapConf.Peers {
		if pid != cfg.ID && paddr != "" {
			if _, exists := allPeers[pid]; !exists {
				allPeers[pid] = paddr
			}
		}
	}

	allClientPeers := make(map[int]string, len(cfg.ClientPeers)+len(snapConf.ClientPeers))
	for pid, caddr := range cfg.ClientPeers {
		allClientPeers[pid] = caddr
	}
	for pid, caddr := range snapConf.ClientPeers {
		if pid != cfg.ID && caddr != "" {
			if _, exists := allClientPeers[pid]; !exists {
				allClientPeers[pid] = caddr
			}
		}
	}

	stopCh := make(chan struct{})
	s := &RaftServer{
		id:                 cfg.ID,
		addr:               cfg.Addr,
		node:               node,
		storage:            cfg.Storage,
		transport:          tr,
		kv:                 kv,
		rpcs:               newRPCCorrelator(),
		proposals:          newProposalTracker(),
		snapshotThreshold:  threshold,
		tickInterval:       tickInterval,
		leaseDuration:      leaseDuration,
		proposeTimeout:     proposeTimeout,
		disableLeaderLease: cfg.DisableLeaderLease,
		onFatalError:       cfg.OnFatalError,
		applyCh:            make(chan applyBatch, 256),
		snapReqCh:          make(chan snapCaptureReq, 8),
		stopCh:             stopCh,
	}
	s.lastSnapshotIndex.Store(snapIdx)
	s.lastApplied.Store(snapIdx)

	s.directory = newClusterDirectory(cfg.ID, cfg.Addr, cfg.ClientAddr, allPeers, allClientPeers, node, tr, stopCh, &s.wg)
	s.router = newClientRouter(s)

	s.wg.Add(3)
	go s.applyWorker()
	go s.run()
	go s.expirationSweeper()

	return s, nil
}

// Directory returns the ClusterDirectory owning peer topology, health, metadata, and events.
func (s *RaftServer) Directory() *ClusterDirectory {
	return s.directory
}

// Router returns the ClientRouter owning leader forwarding.
func (s *RaftServer) Router() *ClientRouter {
	return s.router
}

// FatalErr returns the fatal storage error if the node fail-stopped, or nil otherwise.
func (s *RaftServer) FatalErr() error {
	if p := s.fatalErr.Load(); p != nil {
		return *p
	}
	return nil
}

func (s *RaftServer) closeStopCh() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
	})
}

// failStop halts the node immediately on any stable-storage persistence failure so
// it never responds to RPCs, applies entries, or advances past unpersisted state.
func (s *RaftServer) failStop(op string, err error) {
	wrapped := fmt.Errorf("%w (%s): %v", ErrStorageFatal, op, err)
	s.fatalOnce.Do(func() {
		s.fatalErr.Store(&wrapped)
		s.leaseUntilNano.Store(0)
		slog.Error("fatal storage persistence error; halting Raft node",
			slog.Int("node_id", s.id),
			slog.String("op", op),
			slog.Any("error", err),
		)
		s.proposals.failAll(wrapped)
		s.closeStopCh()
		if s.onFatalError != nil {
			go s.onFatalError(wrapped)
		}
	})
}

func (s *RaftServer) stoppedErr() error {
	if err := s.FatalErr(); err != nil {
		return err
	}
	return ErrStopped
}

// Meta returns a lock-free snapshot of node metadata for HTTP/binary middleware.
func (s *RaftServer) Meta() *ServerMeta {
	return s.directory.Meta()
}

// HasValidLease returns true if this node is the leader with an active monotonic quorum lease.
func (s *RaftServer) HasValidLease() bool {
	until := s.leaseUntilNano.Load()
	return until > 0 && monoNow() < until && s.node.Role() == state.Leader
}

func (s *RaftServer) extendLeaseUntil(newUntil int64, commitIdx uint64) {
	for {
		cur := s.leaseUntilNano.Load()
		if newUntil <= cur || s.leaseUntilNano.CompareAndSwap(cur, newUntil) {
			break
		}
	}
	s.leaseCommitIdx.Store(commitIdx)
}

// captureSnapshotOnApplyWorker captures (lastApplied, ConfState, immutable SnapshotState)
// under a brief writeMu lock on applyWorker; binary encoding runs off applyWorker in persistSnapshot.
func (s *RaftServer) captureSnapshotOnApplyWorker() (snapCapture, error) {
	snapIndex := s.lastApplied.Load()
	if snapIndex <= s.lastSnapshotIndex.Load() {
		return snapCapture{noop: true}, nil
	}
	confState := s.node.ConfState()
	confState.Peers = s.directory.PeersCopy()
	confState.ClientPeers = s.directory.ClientPeersCopy()
	snapState := s.kv.CaptureSnapshotState()
	return snapCapture{
		index:     snapIndex,
		confState: confState,
		snapState: snapState,
	}, nil
}

func (s *RaftServer) applyWorker() {
	defer s.wg.Done()

	var toNotify []appliedNotif

	for {
		select {
		case <-s.stopCh:
			return
		case req := <-s.snapReqCh:
			cap, err := s.captureSnapshotOnApplyWorker()
			req.resp <- snapCaptureResp{cap: cap, err: err}
		case batch := <-s.applyCh:
			if batch.snapshot != nil {
				if err := s.kv.Restore(batch.snapshot.Data); err != nil {
					slog.Error("failed to restore snapshot into state machine; fail-stopping node",
						slog.Int("node_id", s.id),
						slog.Uint64("snapshot_index", batch.snapshot.Metadata.LastIncludedIndex),
						slog.Any("error", err),
					)
					s.failStop("restore_snapshot", err)
					return
				}
				s.directory.SyncFromConfState(batch.snapshot.Metadata.ConfState)
				s.lastSnapshotIndex.Store(batch.snapshot.Metadata.LastIncludedIndex)
				s.lastApplied.Store(batch.snapshot.Metadata.LastIncludedIndex)
			}

			toNotify = toNotify[:0]
			for _, entry := range batch.entries {
				if entry.Type == storage.EntryConfChange {
					s.lastApplied.Store(entry.Index)
					var cc storage.ConfChange
					if err := json.Unmarshal(entry.Data, &cc); err == nil {
						// Claim waiter before ApplyConfChange so leader self-removal step-down
						// cannot race and fail this committed ConfChange with ErrNotLeader.
						confWaiter := s.proposals.claimConf(entry.Index)
						_, applyErr := s.node.ApplyConfChange(cc)
						if applyErr != nil {
							slog.Error("failed to apply conf change", slog.Any("error", applyErr))
						}
						s.directory.ApplyConfChange(cc)
						s.proposals.complete(confWaiter, state.Item{}, applyErr)
					}
				} else if len(entry.Data) > 0 {
					tApply := time.Now()
					item, batchItems, txnResult, clientID, seqNum, applyErr := s.kv.ApplyFull(entry.Data)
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
							clientKey:  clientPropKey{clientID: clientID, seqNum: seqNum},
							isClient:   true,
							item:       item,
							batchItems: batchItems,
							txnResult:  txnResult,
							err:        applyErr,
						})
					} else if seqNum != 0 {
						toNotify = append(toNotify, appliedNotif{
							anonSeq:    seqNum,
							item:       item,
							batchItems: batchItems,
							txnResult:  txnResult,
							err:        applyErr,
						})
					}
				} else {
					s.lastApplied.Store(entry.Index)
				}
			}

			s.proposals.resolveApplied(toNotify)

			curApplied := s.lastApplied.Load()
			s.proposals.unblockReads(curApplied, s.kv)

			// Consistent point-in-time snapshot capture on applyWorker + async disk persistence (Raft §7)
			curSnap := s.lastSnapshotIndex.Load()
			if s.snapshotThreshold > 0 && curApplied > curSnap && (curApplied-curSnap) >= s.snapshotThreshold {
				if s.snapshotting.CompareAndSwap(false, true) {
					cap, capErr := s.captureSnapshotOnApplyWorker()
					if capErr != nil || cap.noop {
						s.snapshotting.Store(false)
					} else {
						go func(c snapCapture) {
							defer s.snapshotting.Store(false)
							_ = s.persistSnapshot(c)
						}(cap)
					}
				}
			}
		}
	}
}

func (s *RaftServer) run() {
	defer s.wg.Done()

	ticker := time.NewTicker(s.tickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return

		case <-ticker.C:
			s.node.Tick()

		case rd := <-s.node.Ready():
			// Handle role transitions
			if rd.SoftState != nil {
				if rd.SoftState.Role != state.Leader {
					// Immediately revoke Leader Lease on step-down and drop waiting proposals/reads
					s.leaseUntilNano.Store(0)
					s.proposals.failAll(ErrNotLeader)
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

				s.directory.RefreshMeta()
				s.directory.Broadcast(ClusterEvent{
					Type:     "leader_change",
					LeaderID: rd.SoftState.Lead,
					Term:     s.node.Term(),
					ConfRev:  s.node.ConfRev(),
				})
			}

			// Renew Leader Lease from quorum-confirmed monotonic SentAt (immune to stale ACKs & NTP jumps)
			if s.node.Role() == state.Leader {
				if rd.LeaseStartNano > 0 {
					s.extendLeaseUntil(rd.LeaseStartNano+int64(s.leaseDuration), rd.CommitIndex)
				} else if rd.SingleNodeLease {
					s.extendLeaseUntil(monoNow()+int64(s.leaseDuration), rd.CommitIndex)
				}
			}

			// 1. Persist HardState synchronously (Raft Figure 2) — fail-stop on error
			if rd.HardState != nil {
				if err := s.storage.SaveState(rd.HardState.CurrentTerm, rd.HardState.VotedFor); err != nil {
					s.failStop("save_state", err)
					return
				}
				s.directory.RefreshMeta()
			}

			// 2. Persist Snapshot if follower received snapshot from leader (Raft §7) — fail-stop on error
			if rd.Snapshot != nil {
				if err := s.storage.SaveSnapshot(rd.Snapshot.Metadata, rd.Snapshot.Data); err != nil {
					s.failStop("save_snapshot", err)
					return
				}
				slog.Info("installed and restored snapshot",
					slog.Int("node_id", s.id),
					slog.Uint64("snapshot_index", rd.Snapshot.Metadata.LastIncludedIndex),
					slog.Uint64("snapshot_term", rd.Snapshot.Metadata.LastIncludedTerm),
				)
			}

			// 3. Parallel Leader Replication + Disk Persistence (etcd/raft optimization):
			// On the leader (when HardState/Snapshot didn't change), dispatch outbound MsgApp messages
			// concurrently with local WAL Append+fsync; fail-stop if local Append fails.
			isLeaderParallel := s.node.Role() == state.Leader && rd.HardState == nil && rd.Snapshot == nil
			if isLeaderParallel && len(rd.Messages) > 0 {
				for _, msg := range rd.Messages {
					s.handleOutboundMessage(msg)
				}
			}

			if len(rd.Entries) > 0 {
				if err := s.storage.Append(rd.Entries...); err != nil {
					s.failStop("append", err)
					return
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
			s.proposals.deliverReadStates(rd.ReadStates)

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

// maybeCompact captures a consistent snapshot on applyWorker and persists it synchronously.
func (s *RaftServer) maybeCompact() error {
	respCh := make(chan snapCaptureResp, 1)
	select {
	case s.snapReqCh <- snapCaptureReq{resp: respCh}:
	case <-s.stopCh:
		return s.stoppedErr()
	}

	var resp snapCaptureResp
	select {
	case resp = <-respCh:
	case <-s.stopCh:
		return s.stoppedErr()
	}
	if resp.err != nil || resp.cap.noop {
		return resp.err
	}
	return s.persistSnapshot(resp.cap)
}

func (s *RaftServer) persistSnapshot(cap snapCapture) error {
	s.compactMu.Lock()
	defer s.compactMu.Unlock()

	if cap.index <= s.lastSnapshotIndex.Load() {
		return nil
	}

	snapTerm, err := s.storage.Term(cap.index)
	if err != nil {
		slog.Warn("cannot determine term for compaction index",
			slog.Uint64("index", cap.index),
			slog.Any("error", err),
		)
		return err
	}

	// Encode SnapshotState off the applyWorker hot path.
	data := state.EncodeSnapshot(cap.snapState)

	meta := storage.SnapshotMeta{
		LastIncludedIndex: cap.index,
		LastIncludedTerm:  snapTerm,
		ConfState:         cap.confState,
	}

	if err := s.storage.SaveSnapshot(meta, data); err != nil {
		slog.Error("failed to save snapshot in storage", slog.Any("error", err))
		return err
	}

	s.node.CompactLog(meta, data)
	s.lastSnapshotIndex.Store(cap.index)

	slog.Info("log compacted and snapshot saved",
		slog.Int("node_id", s.id),
		slog.Uint64("snapshot_index", cap.index),
		slog.Uint64("snapshot_term", snapTerm),
	)
	return nil
}

func (s *RaftServer) handleOutboundMessage(msg Message) {
	// If message is a reply to a pending incoming RPC, deliver by exact ReqID correlation.
	switch msg.Type {
	case MsgVoteResp, MsgPreVoteResp:
		if msg.ReqID != 0 {
			s.rpcs.deliverVote(msg.ReqID, transport.RequestVoteReply{Term: msg.Term, VoteGranted: !msg.Reject})
			return
		}
	case MsgAppResp:
		if msg.ReqID != 0 {
			s.rpcs.deliverApp(msg.ReqID, transport.AppendEntriesReply{Term: msg.Term, Success: !msg.Reject, MatchIndex: msg.Index})
			return
		}
	case MsgSnapResp:
		if msg.ReqID != 0 {
			s.rpcs.deliverSnap(msg.ReqID, transport.InstallSnapshotReply{Term: msg.Term})
			return
		}
	}

	s.directory.Send(msg)
}

// RequestVote handles an incoming RequestVote RPC from network transport.
func (s *RaftServer) RequestVote(args *transport.RequestVoteArgs, reply *transport.RequestVoteReply) error {
	reqID, ch := s.rpcs.registerVote()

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
		Force:   args.Force,
		ReqID:   reqID,
	}

	if err := s.node.Step(msg); err != nil {
		s.rpcs.cancelVote(reqID)
		return err
	}

	timer := time.NewTimer(200 * time.Millisecond)
	defer timer.Stop()

	select {
	case res := <-ch:
		*reply = res
		return nil
	case <-timer.C:
		s.rpcs.cancelVote(reqID)
		return fmt.Errorf("timeout waiting for vote processing")
	case <-s.stopCh:
		s.rpcs.cancelVote(reqID)
		return s.stoppedErr()
	}
}

// AppendEntries handles an incoming AppendEntries RPC from network transport.
func (s *RaftServer) AppendEntries(args *transport.AppendEntriesArgs, reply *transport.AppendEntriesReply) error {
	reqID, ch := s.rpcs.registerApp()

	msg := Message{
		Type:    MsgApp,
		From:    args.LeaderId,
		To:      s.id,
		Term:    args.Term,
		Index:   args.PrevLogIndex,
		LogTerm: args.PrevLogTerm,
		Entries: args.Entries,
		Commit:  args.LeaderCommit,
		ReqID:   reqID,
	}

	if err := s.node.Step(msg); err != nil {
		s.rpcs.cancelApp(reqID)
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
		s.rpcs.cancelApp(reqID)
		return fmt.Errorf("timeout waiting for append processing")
	case <-s.stopCh:
		s.rpcs.cancelApp(reqID)
		return s.stoppedErr()
	}
}

// InstallSnapshot handles an incoming InstallSnapshot RPC (single-shot or 1 MB chunked stream)
// from network transport (Raft §7). Chunked transfers stream directly to a temporary staging file
// on disk before being passed to the Raft state machine on Done=true.
func (s *RaftServer) InstallSnapshot(args *transport.InstallSnapshotArgs, reply *transport.InstallSnapshotReply) error {
	snapData := args.Data
	snapConf := args.ConfState

	if args.Chunked {
		curTerm := s.Term()
		if args.Term < curTerm {
			reply.Term = curTerm
			return nil
		}

		s.snapRecv.mu.Lock()
		if args.Offset == 0 {
			s.snapRecv.resetLocked()
			f, err := os.CreateTemp("", "kairo-snap-recv-*")
			if err != nil {
				s.snapRecv.mu.Unlock()
				return fmt.Errorf("failed to create snapshot staging file: %w", err)
			}
			s.snapRecv.active = true
			s.snapRecv.term = args.Term
			s.snapRecv.leaderID = args.LeaderId
			s.snapRecv.lastIndex = args.LastIncludedIndex
			s.snapRecv.lastTerm = args.LastIncludedTerm
			s.snapRecv.confState = args.ConfState
			s.snapRecv.offset = 0
			s.snapRecv.file = f
			s.snapRecv.path = f.Name()
		} else {
			if !s.snapRecv.active ||
				s.snapRecv.term != args.Term ||
				s.snapRecv.leaderID != args.LeaderId ||
				s.snapRecv.lastIndex != args.LastIncludedIndex ||
				s.snapRecv.offset != args.Offset {
				expected := s.snapRecv.offset
				s.snapRecv.mu.Unlock()
				return fmt.Errorf("out-of-order snapshot chunk: got offset %d, expected %d", args.Offset, expected)
			}
			if len(args.ConfState.Voters) > 0 || len(args.ConfState.Learners) > 0 || len(args.ConfState.Peers) > 0 {
				s.snapRecv.confState = args.ConfState
			}
		}

		if len(args.Data) > 0 {
			if _, err := s.snapRecv.file.Write(args.Data); err != nil {
				s.snapRecv.resetLocked()
				s.snapRecv.mu.Unlock()
				return fmt.Errorf("failed to stage snapshot chunk: %w", err)
			}
			s.snapRecv.offset += uint64(len(args.Data))
		}

		if !args.Done {
			s.snapRecv.mu.Unlock()
			reply.Term = s.Term()
			return nil
		}

		// Final chunk received: read staged snapshot payload and clean up temp file.
		if _, err := s.snapRecv.file.Seek(0, io.SeekStart); err != nil {
			s.snapRecv.resetLocked()
			s.snapRecv.mu.Unlock()
			return fmt.Errorf("failed to seek snapshot staging file: %w", err)
		}
		assembled, err := io.ReadAll(s.snapRecv.file)
		snapConf = s.snapRecv.confState
		s.snapRecv.resetLocked()
		s.snapRecv.mu.Unlock()
		if err != nil {
			return fmt.Errorf("failed to read staged snapshot: %w", err)
		}
		snapData = assembled
	}

	reqID, ch := s.rpcs.registerSnap()

	msg := Message{
		Type:  MsgSnap,
		From:  args.LeaderId,
		To:    s.id,
		Term:  args.Term,
		ReqID: reqID,
		Snapshot: &Snapshot{
			Metadata: storage.SnapshotMeta{
				LastIncludedIndex: args.LastIncludedIndex,
				LastIncludedTerm:  args.LastIncludedTerm,
				ConfState:         snapConf,
			},
			Data: snapData,
		},
	}

	if err := s.node.Step(msg); err != nil {
		s.rpcs.cancelSnap(reqID)
		return err
	}

	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()

	select {
	case res := <-ch:
		*reply = res
		slog.Info("processed InstallSnapshot RPC",
			slog.Int("node_id", s.id),
			slog.Int("leader_id", args.LeaderId),
			slog.Uint64("snapshot_index", args.LastIncludedIndex),
			slog.Int("bytes", len(snapData)),
		)
		return nil
	case <-timer.C:
		s.rpcs.cancelSnap(reqID)
		return fmt.Errorf("timeout waiting for snapshot processing")
	case <-s.stopCh:
		s.rpcs.cancelSnap(reqID)
		return s.stoppedErr()
	}
}

// Propose submits a state machine command and blocks until linearizable quorum commitment.
func (s *RaftServer) Propose(cmd state.Command) (state.Item, error) {
	return s.ProposeWithTimeout(cmd, s.proposeTimeout)
}

// ProposeWithTimeout submits a state machine command with a caller-specified timeout.
func (s *RaftServer) ProposeWithTimeout(cmd state.Command, timeout time.Duration) (state.Item, error) {
	res, err := s.proposeRawWithTimeout(cmd, timeout)
	return res.item, err
}

func (s *RaftServer) proposeRawWithTimeout(cmd state.Command, timeout time.Duration) (proposalResult, error) {
	if s.Role() != state.Leader {
		return proposalResult{}, ErrNotLeader
	}

	var (
		isClient bool
		anonSeq  uint64
		cKey     clientPropKey
		ch       chan proposalResult
	)

	if cmd.ClientID == "" || cmd.SequenceNum == 0 {
		cmd.ClientID = ""
		anonSeq, ch = s.proposals.registerAnon()
		cmd.SequenceNum = anonSeq
	} else {
		isClient = true
		cKey = clientPropKey{clientID: cmd.ClientID, seqNum: cmd.SequenceNum}
		ch = s.proposals.registerClient(cKey)
	}

	data := state.EncodeCommand(&cmd)

	if err := s.node.Propose(data); err != nil {
		if isClient {
			s.proposals.cancelClient(cKey, ch)
		} else {
			s.proposals.cancelAnon(anonSeq)
		}
		return proposalResult{}, err
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case res := <-ch:
		return res, res.err
	case <-timer.C:
		if isClient {
			s.proposals.cancelClient(cKey, ch)
		} else {
			s.proposals.cancelAnon(anonSeq)
		}
		return proposalResult{}, ErrTimeout
	case <-s.stopCh:
		if isClient {
			s.proposals.cancelClient(cKey, ch)
		} else {
			s.proposals.cancelAnon(anonSeq)
		}
		return proposalResult{}, s.stoppedErr()
	}
}

// BatchWrite proposes an atomic all-or-nothing multi-key write batch as a single Raft log entry.
func (s *RaftServer) BatchWrite(ops []state.Command) ([]state.Item, error) {
	res, err := s.proposeRawWithTimeout(state.Command{
		Op:       state.OpBatch,
		BatchOps: ops,
	}, s.proposeTimeout)
	if err != nil {
		return nil, err
	}
	return res.batchItems, nil
}

// PutWithClientAndVersion submits a deduplicated (Raft §8) key-value write through consensus.
func (s *RaftServer) PutWithClientAndVersion(clientID string, seqNum uint64, key, value string, expectedVersion *uint64) (state.Item, error) {
	return s.PutFull(clientID, seqNum, key, value, expectedVersion, 0, 0)
}

// PutFull submits a write with optional dedup, CAS, TTL (ttlMs > 0), and distributed leaseID.
// The leader deterministically stamps ExpiresAt before proposing to the Raft log.
func (s *RaftServer) PutFull(clientID string, seqNum uint64, key, value string, expectedVersion *uint64, ttlMs int64, leaseID uint64) (state.Item, error) {
	var expiresAt int64
	if ttlMs > 0 {
		expiresAt = state.MonotonicNowMs() + ttlMs
	}
	return s.Propose(state.Command{
		Op:              state.OpPut,
		Key:             key,
		Value:           value,
		ClientID:        clientID,
		SequenceNum:     seqNum,
		ExpectedVersion: expectedVersion,
		ExpiresAt:       expiresAt,
		LeaseID:         leaseID,
	})
}

// LeaseTTL returns the active LeaseInfo (including Owner) for leaseID if present locally.
func (s *RaftServer) LeaseTTL(leaseID uint64) (state.LeaseInfo, bool) {
	return s.kv.LeaseTTL(leaseID)
}

// GrantLease creates a new distributed lease with the specified TTL in milliseconds and optional owner.
// Lease IDs are allocated deterministically inside KVStore upon Raft apply (LeaseID: 0).
func (s *RaftServer) GrantLease(ttlMs int64, owner ...string) (state.LeaseInfo, error) {
	if ttlMs <= 0 {
		return state.LeaseInfo{}, fmt.Errorf("lease ttl_ms must be > 0")
	}
	var ownerName string
	if len(owner) > 0 {
		ownerName = owner[0]
	}
	expiresAt := state.MonotonicNowMs() + ttlMs
	item, err := s.Propose(state.Command{
		Op:        state.OpLeaseGrant,
		Key:       ownerName,
		LeaseID:   0,
		TTLMs:     ttlMs,
		ExpiresAt: expiresAt,
	})
	if err != nil {
		return state.LeaseInfo{}, err
	}
	return state.LeaseInfo{ID: item.LeaseID, TTLMs: ttlMs, ExpiresAt: item.ExpiresAt, Owner: ownerName}, nil
}

// KeepAliveLease refreshes an active distributed lease's expiration timestamp.
// If callerOwner is non-empty, enforces that callerOwner owns the lease.
func (s *RaftServer) KeepAliveLease(leaseID uint64, callerOwner ...string) (state.LeaseInfo, error) {
	info, ok := s.kv.LeaseTTL(leaseID)
	if !ok {
		return state.LeaseInfo{}, state.ErrLeaseNotFound
	}
	var caller string
	if len(callerOwner) > 0 {
		caller = callerOwner[0]
	}
	if caller != "" && info.Owner != caller {
		return state.LeaseInfo{}, state.ErrLeaseForbidden
	}
	newExpiresAt := state.MonotonicNowMs() + info.TTLMs
	item, err := s.Propose(state.Command{
		Op:        state.OpLeaseKeepAlive,
		Key:       caller,
		LeaseID:   leaseID,
		ExpiresAt: newExpiresAt,
	})
	if err != nil {
		return state.LeaseInfo{}, err
	}
	return state.LeaseInfo{ID: item.LeaseID, TTLMs: info.TTLMs, ExpiresAt: item.ExpiresAt, Owner: info.Owner}, nil
}

// RevokeLease revokes a distributed lease and deterministically deletes all attached keys.
// If callerOwner is non-empty, enforces that callerOwner owns the lease.
func (s *RaftServer) RevokeLease(leaseID uint64, callerOwner ...string) error {
	var caller string
	if len(callerOwner) > 0 {
		caller = callerOwner[0]
	}
	_, err := s.Propose(state.Command{
		Op:      state.OpLeaseRevoke,
		Key:     caller,
		LeaseID: leaseID,
	})
	return err
}

// ExecuteOrForwardLeaseGrantWithOwner creates a lease owned by owner (forwarded to leader if follower).
func (s *RaftServer) ExecuteOrForwardLeaseGrantWithOwner(ttlMs int64, owner string) (state.LeaseInfo, error) {
	return s.router.ExecuteOrForwardLeaseGrantWithOwner(ttlMs, owner)
}

// ExecuteOrForwardLeaseKeepAliveWithOwner refreshes a lease verifying callerOwner (empty = admin).
func (s *RaftServer) ExecuteOrForwardLeaseKeepAliveWithOwner(leaseID uint64, callerOwner string) (state.LeaseInfo, error) {
	return s.router.ExecuteOrForwardLeaseKeepAliveWithOwner(leaseID, callerOwner)
}

// ExecuteOrForwardLeaseRevokeWithOwner revokes a lease verifying callerOwner (empty = admin).
func (s *RaftServer) ExecuteOrForwardLeaseRevokeWithOwner(leaseID uint64, callerOwner string) error {
	return s.router.ExecuteOrForwardLeaseRevokeWithOwner(leaseID, callerOwner)
}

// TransferLeader initiates a graceful Raft §3.10 MsgTimeoutNow leadership transfer to targetID
// (or the most caught-up voter if targetID == 0).
func (s *RaftServer) TransferLeader(targetID int) error {
	if s.Role() != state.Leader {
		return ErrNotLeader
	}
	return s.node.Step(Message{
		Type: MsgTransferLeader,
		From: targetID,
		To:   s.id,
	})
}

// HotBackup captures a consistent point-in-time snapshot without stopping the cluster
// and returns it wrapped in the CRC32C-checksummed KSNP v2 envelope.
func (s *RaftServer) HotBackup() ([]byte, error) {
	snapState := s.kv.CaptureSnapshotState()
	payload := state.EncodeSnapshot(snapState)
	return storage.EncodeSnapshotFile(payload), nil
}

// WriteHotBackup streams a consistent point-in-time CRC32C-checksummed KSNP v2 snapshot
// directly to w without holding writeMu during serialization or allocating a duplicate envelope copy.
func (s *RaftServer) WriteHotBackup(w io.Writer) error {
	snapState := s.kv.CaptureSnapshotState()
	payload := state.EncodeSnapshot(snapState)
	return storage.WriteSnapshotFile(w, payload)
}

// expirationSweeper runs on the Raft leader every 200ms and proposes deterministic
// OpLeaseRevoke / OpExpireKeys commands for expired leases and standalone TTL keys.
func (s *RaftServer) expirationSweeper() {
	defer s.wg.Done()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			if s.Role() != state.Leader {
				continue
			}
			nowMs := state.MonotonicNowMs()
			expiredKeys, expiredLeases := s.kv.ExpiredKeysAndLeases(nowMs)
			for _, lid := range expiredLeases {
				_ = s.RevokeLease(lid)
			}
			if len(expiredKeys) > 0 {
				_, _ = s.Propose(state.Command{
					Op:         state.OpExpireKeys,
					ExpiresAt:  nowMs,
					ExpireKeys: expiredKeys,
				})
			}
		}
	}
}

// PutWithVersion submits a key-value write operation through Raft consensus with optional atomic CAS.
func (s *RaftServer) PutWithVersion(key, value string, expectedVersion *uint64) (state.Item, error) {
	return s.PutWithClientAndVersion("", 0, key, value, expectedVersion)
}

// Put submits an unconditional key-value write operation through Raft consensus.
func (s *RaftServer) Put(key, value string) (state.Item, error) {
	return s.PutWithVersion(key, value, nil)
}

// DeleteWithClient submits a deduplicated (Raft §8) key deletion through Raft consensus.
func (s *RaftServer) DeleteWithClient(clientID string, seqNum uint64, key string) (state.Item, error) {
	return s.Propose(state.Command{
		Op:          state.OpDelete,
		Key:         key,
		ClientID:    clientID,
		SequenceNum: seqNum,
	})
}

// Delete submits a key deletion operation through Raft consensus.
func (s *RaftServer) Delete(key string) (state.Item, error) {
	return s.DeleteWithClient("", 0, key)
}

// Get reads directly from the local state machine.
func (s *RaftServer) Get(key string) (state.Item, error) {
	return s.kv.Get(key)
}

// Range executes a local (stale) point-in-time atomic sorted range scan.
// GetAtRevision reads key at a pinned historical MVCC revision with Raft linearizability
// (waiting for local state machine to catch up to the cluster's ReadIndex before reading).
func (s *RaftServer) GetAtRevision(key string, rev uint64) (state.Item, error) {
	if rev == 0 {
		return s.ExecuteOrForwardLinearizableGet(key)
	}
	if err := s.ensureLinearizableApplied(); err != nil {
		return state.Item{}, err
	}
	return s.kv.GetAtRevision(key, rev)
}

// RangeAtRevision executes a consistent sorted Range scan at a pinned MVCC revision
// after ensuring local state machine catch-up via Raft ReadIndex.
func (s *RaftServer) RangeAtRevision(opts state.RangeOptions) (state.RangeResult, error) {
	if opts.Rev == 0 {
		return s.ExecuteOrForwardLinearizableRange(opts)
	}
	if err := s.ensureLinearizableApplied(); err != nil {
		return state.RangeResult{}, err
	}
	return s.kv.RangeAtRevision(opts)
}

func (s *RaftServer) ensureLinearizableApplied() error {
	var targetIdx uint64
	if !s.disableLeaderLease && s.HasValidLease() {
		targetIdx = s.node.CommitIndex()
	} else {
		readIdx, err := s.LinearizableReadIndex(s.proposeTimeout)
		if err != nil {
			return err
		}
		targetIdx = readIdx
	}
	if s.lastApplied.Load() >= targetIdx {
		return nil
	}
	waitCh, ready := s.proposals.enqueueWaitingRead(targetIdx, "", &s.lastApplied)
	if ready {
		return nil
	}
	timer := time.NewTimer(s.proposeTimeout)
	defer timer.Stop()
	select {
	case res := <-waitCh:
		return res.err
	case <-timer.C:
		return ErrTimeout
	case <-s.stopCh:
		return s.stoppedErr()
	}
}

// CompactMVCC compacts superseded MVCC historical revisions strictly below beforeRev.
func (s *RaftServer) CompactMVCC(beforeRev uint64) (int, error) {
	return s.kv.CompactMVCC(beforeRev)
}

// ExportRangeSnapshot encodes a lossless v2 snapshot of keys in [startKey, endKey),
// preserving Version, ModRevision, ExpiresAt, LeaseID, and active leases for Multi-Raft splits.
func (s *RaftServer) ExportRangeSnapshot(startKey, endKey string) []byte {
	return state.EncodeSnapshot(s.kv.CaptureRangeSnapshotState(startKey, endKey))
}

// ImportRangeSnapshot restores an exported range snapshot directly into the local state machine
// and persists a Raft snapshot so the migrated metadata survives restarts.
func (s *RaftServer) ImportRangeSnapshot(snapBytes []byte) error {
	if err := s.kv.Restore(snapBytes); err != nil {
		return err
	}
	return s.Snapshot()
}

func (s *RaftServer) Range(opts state.RangeOptions) state.RangeResult {
	return s.kv.Range(opts)
}

func (s *RaftServer) waitAppliedAndRange(opts state.RangeOptions, readIndex uint64, timeout time.Duration) (state.RangeResult, error) {
	if s.lastApplied.Load() >= readIndex {
		return s.kv.Range(opts), nil
	}

	waitCh, ready := s.proposals.enqueueWaitingRead(readIndex, "", &s.lastApplied)
	if ready {
		return s.kv.Range(opts), nil
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case res := <-waitCh:
		if res.err != nil {
			return state.RangeResult{}, res.err
		}
		return s.kv.Range(opts), nil
	case <-timer.C:
		return state.RangeResult{}, ErrTimeout
	case <-s.stopCh:
		return state.RangeResult{}, s.stoppedErr()
	}
}

// LinearizableRange executes a strictly linearizable, point-in-time atomic sorted range query.
func (s *RaftServer) LinearizableRange(opts state.RangeOptions) (state.RangeResult, error) {
	if !s.disableLeaderLease && s.HasValidLease() {
		commitIdx := s.node.CommitIndex()
		if s.lastApplied.Load() >= commitIdx {
			return s.kv.Range(opts), nil
		}
		return s.waitAppliedAndRange(opts, commitIdx, s.proposeTimeout)
	}

	readIndex, err := s.LinearizableReadIndex(s.proposeTimeout)
	if err != nil {
		return state.RangeResult{}, err
	}
	return s.waitAppliedAndRange(opts, readIndex, s.proposeTimeout)
}

// ScanPrefix reads all items whose keys start with prefix directly from local state machine
// as an atomic point-in-time snapshot.
func (s *RaftServer) ScanPrefix(prefix string) map[string]state.Item {
	return s.kv.ScanPrefix(prefix)
}

// ScanPrefixWithRevision returns an atomic point-in-time (items, revision) snapshot from local state.
func (s *RaftServer) ScanPrefixWithRevision(prefix string) (map[string]state.Item, uint64) {
	return s.kv.ScanPrefixWithRevision(prefix)
}

func (s *RaftServer) waitAppliedAndScanPrefix(prefix string, readIndex uint64, timeout time.Duration) (map[string]state.Item, uint64, error) {
	if s.lastApplied.Load() >= readIndex {
		items, rev := s.kv.ScanPrefixWithRevision(prefix)
		return items, rev, nil
	}

	waitCh, ready := s.proposals.enqueueWaitingRead(readIndex, "", &s.lastApplied)
	if ready {
		items, rev := s.kv.ScanPrefixWithRevision(prefix)
		return items, rev, nil
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case res := <-waitCh:
		if res.err != nil {
			return nil, 0, res.err
		}
		items, rev := s.kv.ScanPrefixWithRevision(prefix)
		return items, rev, nil
	case <-timer.C:
		return nil, 0, ErrTimeout
	case <-s.stopCh:
		return nil, 0, s.stoppedErr()
	}
}

// LinearizableScanPrefix executes a strictly linearizable, point-in-time atomic prefix scan.
func (s *RaftServer) LinearizableScanPrefix(prefix string) (map[string]state.Item, uint64, error) {
	if !s.disableLeaderLease && s.HasValidLease() {
		commitIdx := s.node.CommitIndex()
		if s.lastApplied.Load() >= commitIdx {
			items, rev := s.kv.ScanPrefixWithRevision(prefix)
			return items, rev, nil
		}
		return s.waitAppliedAndScanPrefix(prefix, commitIdx, s.proposeTimeout)
	}

	readIndex, err := s.LinearizableReadIndex(s.proposeTimeout)
	if err != nil {
		return nil, 0, err
	}
	return s.waitAppliedAndScanPrefix(prefix, readIndex, s.proposeTimeout)
}

// LinearizableGet executes a strictly linearizable read.
func (s *RaftServer) LinearizableGet(key string) (state.Item, error) {
	return s.LinearizableGetWithTimeout(key, s.proposeTimeout)
}

// LinearizableReadIndex obtains a safely committed readIndex.
func (s *RaftServer) LinearizableReadIndex(timeout time.Duration) (uint64, error) {
	if s.Role() != state.Leader {
		return 0, ErrNotLeader
	}

	if !s.disableLeaderLease && s.HasValidLease() {
		return s.node.CommitIndex(), nil
	}

	reqID, readIndexCh := s.proposals.registerReadIndex()

	if err := s.node.ReadIndex(encodeUint64(reqID)); err != nil {
		s.proposals.cancelReadIndex(reqID)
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
		s.proposals.cancelReadIndex(reqID)
		return 0, ErrTimeout
	case <-s.stopCh:
		s.proposals.cancelReadIndex(reqID)
		return 0, s.stoppedErr()
	}
}

func (s *RaftServer) waitAppliedAndGet(key string, readIndex uint64, timeout time.Duration) (state.Item, error) {
	if s.lastApplied.Load() >= readIndex {
		return s.kv.Get(key)
	}

	waitCh, ready := s.proposals.enqueueWaitingRead(readIndex, key, &s.lastApplied)
	if ready {
		return s.kv.Get(key)
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case res := <-waitCh:
		return res.item, res.err
	case <-timer.C:
		return state.Item{}, ErrTimeout
	case <-s.stopCh:
		return state.Item{}, s.stoppedErr()
	}
}

// TryFastLinearizableGet serves a non-blocking, zero-RTT linearizable read if and only if
// the Leader Lease is active and local state has applied through commitIndex.
// Returns (zero, false, nil) when waiting or ReadIndex is required.
func (s *RaftServer) TryFastLinearizableGet(key string) (state.Item, bool, error) {
	if !s.disableLeaderLease && s.HasValidLease() {
		if s.lastApplied.Load() >= s.node.CommitIndex() {
			item, err := s.kv.Get(key)
			return item, true, err
		}
	}
	return state.Item{}, false, nil
}

// LinearizableGetWithTimeout executes a linearizable read with a caller-provided timeout.
func (s *RaftServer) LinearizableGetWithTimeout(key string, timeout time.Duration) (state.Item, error) {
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

// ProposeConfChange synchronously validates and submits a membership change to the cluster leader,
// returning validation errors immediately and waiting for exact-index commitment.
func (s *RaftServer) ProposeConfChange(ctx context.Context, cc storage.ConfChange) error {
	if s.Role() != state.Leader {
		return ErrNotLeader
	}

	ch := make(chan proposalResult, 1)
	assignedIdx, err := s.node.ProposeConfChange(cc, func(idx uint64) {
		s.proposals.registerConf(idx, ch)
	})
	if err != nil {
		return err
	}

	select {
	case <-ctx.Done():
		s.proposals.cancelConf(assignedIdx)
		return ctx.Err()
	case <-s.stopCh:
		s.proposals.cancelConf(assignedIdx)
		return s.stoppedErr()
	case res := <-ch:
		return res.err
	}
}

// ClientForward handles forwarded operations from follower nodes to the leader.
func (s *RaftServer) ClientForward(args *transport.ClientForwardArgs, reply *transport.ClientForwardReply) error {
	return s.router.HandleClientForward(args, reply)
}

// ExecuteOrForwardPutWithOptions executes a PUT with optional dedup, CAS, TTL, and lease.
func (s *RaftServer) ExecuteOrForwardPutWithOptions(clientID string, seqNum uint64, key, value string, expectedVersion *uint64, ttlMs int64, leaseID uint64) (state.Item, error) {
	return s.router.ExecuteOrForwardPutWithOptions(clientID, seqNum, key, value, expectedVersion, ttlMs, leaseID)
}

// ExecuteOrForwardLeaseGrant grants a lease on the leader or forwards from a follower.
func (s *RaftServer) ExecuteOrForwardLeaseGrant(ttlMs int64) (state.LeaseInfo, error) {
	return s.router.ExecuteOrForwardLeaseGrant(ttlMs)
}

// ExecuteOrForwardLeaseKeepAlive refreshes a lease on the leader or forwards from a follower.
func (s *RaftServer) ExecuteOrForwardLeaseKeepAlive(leaseID uint64) (state.LeaseInfo, error) {
	return s.router.ExecuteOrForwardLeaseKeepAlive(leaseID)
}

// ExecuteOrForwardLeaseRevoke revokes a lease on the leader or forwards from a follower.
func (s *RaftServer) ExecuteOrForwardLeaseRevoke(leaseID uint64) error {
	return s.router.ExecuteOrForwardLeaseRevoke(leaseID)
}

// ExecuteOrForwardTransferLeader initiates graceful leadership transfer on the leader (or forwards).
func (s *RaftServer) ExecuteOrForwardTransferLeader(targetID int) error {
	return s.router.ExecuteOrForwardTransferLeader(targetID)
}

// ExecuteOrForwardPutWithClient executes a deduplicated PUT if leader, or forwards to leader if follower.
func (s *RaftServer) ExecuteOrForwardPutWithClient(clientID string, seqNum uint64, key, value string, expectedVersion *uint64) (state.Item, error) {
	return s.router.ExecuteOrForwardPutWithClient(clientID, seqNum, key, value, expectedVersion)
}

// ExecuteOrForwardPut executes a PUT if leader, or transparently forwards to the cluster leader if follower.
func (s *RaftServer) ExecuteOrForwardPut(key, value string, expectedVersion *uint64) (state.Item, error) {
	return s.router.ExecuteOrForwardPut(key, value, expectedVersion)
}

// ExecuteOrForwardDeleteWithClient executes a deduplicated DELETE if leader, or forwards to leader if follower.
func (s *RaftServer) ExecuteOrForwardDeleteWithClient(clientID string, seqNum uint64, key string) (state.Item, error) {
	return s.router.ExecuteOrForwardDeleteWithClient(clientID, seqNum, key)
}

// ExecuteOrForwardDelete executes a DELETE if leader, or transparently forwards to the cluster leader if follower.
func (s *RaftServer) ExecuteOrForwardDelete(key string) (state.Item, error) {
	return s.router.ExecuteOrForwardDelete(key)
}

// ExecuteOrForwardLinearizableGet executes a linearizable read.
func (s *RaftServer) ExecuteOrForwardLinearizableGet(key string) (state.Item, error) {
	return s.router.ExecuteOrForwardLinearizableGet(key)
}

// ExecuteOrForwardLinearizableRange executes a strictly linearizable, atomic sorted range query.
func (s *RaftServer) ExecuteOrForwardLinearizableRange(opts state.RangeOptions) (state.RangeResult, error) {
	return s.router.ExecuteOrForwardLinearizableRange(opts)
}

// ExecuteOrForwardLinearizableScanPrefix executes a strictly linearizable, atomic prefix scan.
func (s *RaftServer) ExecuteOrForwardLinearizableScanPrefix(prefix string) (map[string]state.Item, uint64, error) {
	return s.router.ExecuteOrForwardLinearizableScanPrefix(prefix)
}

// ExecuteOrForwardBatchWrite executes an atomic multi-key write batch if leader, or forwards to leader.
func (s *RaftServer) ExecuteOrForwardBatchWrite(ops []state.Command) ([]state.Item, error) {
	return s.router.ExecuteOrForwardBatchWrite(ops)
}

// ExecuteOrForwardConfChange executes a membership change if leader, or transparently forwards to leader if follower.
func (s *RaftServer) ExecuteOrForwardConfChange(ctx context.Context, cc storage.ConfChange) (storage.ConfState, error) {
	return s.router.ExecuteOrForwardConfChange(ctx, cc)
}

// Snapshot manually forces a synchronous snapshot creation and log compaction.
func (s *RaftServer) Snapshot() error { return s.maybeCompact() }

// KV returns the underlying KVStore.
func (s *RaftServer) KV() *state.KVStore { return s.kv }

// MemoryStats returns the tracked memory footprint, max capacity, and eviction policy of the KV store.
func (s *RaftServer) MemoryStats() (int64, int64, state.EvictionPolicy) { return s.kv.MemoryStats() }

// Role returns current node role (lock-free).
func (s *RaftServer) Role() state.Role { return s.node.Role() }

// Term returns current node term (lock-free).
func (s *RaftServer) Term() uint64 { return s.node.Term() }

// ID returns the node ID.
func (s *RaftServer) ID() int { return s.id }

// Leader returns the ID of the current leader recognized by the node (lock-free).
func (s *RaftServer) Leader() int { return s.node.Lead() }

// LastApplied returns the highest log index applied to the node's state machine.
func (s *RaftServer) LastApplied() uint64 { return s.lastApplied.Load() }

// ConfRev returns the current monotonic configuration revision counter (lock-free).
func (s *RaftServer) ConfRev() uint64 { return s.node.ConfRev() }

// PeerHealth returns a snapshot of peer liveness based on leader heartbeats.
func (s *RaftServer) PeerHealth() map[int]bool { return s.directory.PeerHealth() }

// ActivePeersHeader returns a precomputed comma-separated list of active peers (lock-free, zero-alloc).
func (s *RaftServer) ActivePeersHeader() string { return s.directory.ActivePeersHeader() }

// SubscribeClusterEvents registers a listener for real-time cluster membership and health events.
func (s *RaftServer) SubscribeClusterEvents() (<-chan ClusterEvent, func()) {
	return s.directory.SubscribeClusterEvents()
}

// Members returns the active leader ID, term, current ConfState (voters and learners), and known peer Raft addresses.
func (s *RaftServer) Members() (int, uint64, storage.ConfState, map[int]string) {
	return s.Leader(), s.Term(), s.node.ConfState(), s.directory.PeersCopy()
}

// ClientPeers returns known node ID -> advertised HTTP client address mappings.
func (s *RaftServer) ClientPeers() map[int]string {
	return s.directory.ClientPeersCopy()
}

// WatcherHub returns the active WatcherHub attached to the node's state machine.
func (s *RaftServer) WatcherHub() *state.WatcherHub { return s.kv.WatcherHub() }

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

// ExecuteTxn proposes an atomic multi-key If / Then / Else transaction through Raft consensus.
func (s *RaftServer) ExecuteTxn(clientID string, seqNum uint64, txn *state.TxnCommand) (state.TxnResult, error) {
	if err := state.ValidateTxn(txn); err != nil {
		return state.TxnResult{}, err
	}
	if s.Role() != state.Leader {
		return state.TxnResult{}, ErrNotLeader
	}

	// Copy and deterministically stamp monotonic NowMs + absolute ExpiresAt for any PUT with relative TTLMs.
	nowMs := state.MonotonicNowMs()
	cloned := &state.TxnCommand{
		If:    txn.If,
		Then:  make([]state.TxnOp, len(txn.Then)),
		Else:  make([]state.TxnOp, len(txn.Else)),
		NowMs: nowMs,
	}
	copy(cloned.Then, txn.Then)
	for i := range cloned.Then {
		if cloned.Then[i].Op == state.OpPut && cloned.Then[i].TTLMs > 0 && cloned.Then[i].ExpiresAt == 0 {
			cloned.Then[i].ExpiresAt = nowMs + cloned.Then[i].TTLMs
		}
	}
	copy(cloned.Else, txn.Else)
	for i := range cloned.Else {
		if cloned.Else[i].Op == state.OpPut && cloned.Else[i].TTLMs > 0 && cloned.Else[i].ExpiresAt == 0 {
			cloned.Else[i].ExpiresAt = nowMs + cloned.Else[i].TTLMs
		}
	}

	cmd := state.Command{
		Op:          state.OpTxn,
		ClientID:    clientID,
		SequenceNum: seqNum,
		Txn:         cloned,
	}

	var ch chan proposalResult
	var anonSeq uint64
	var clientKey clientPropKey
	useClient := cmd.ClientID != "" && cmd.SequenceNum != 0
	if useClient {
		clientKey = clientPropKey{clientID: cmd.ClientID, seqNum: cmd.SequenceNum}
		ch = s.proposals.registerClient(clientKey)
	} else {
		anonSeq, ch = s.proposals.registerAnon()
		cmd.SequenceNum = anonSeq
	}

	data := state.EncodeCommand(&cmd)
	if err := s.node.Propose(data); err != nil {
		if useClient {
			s.proposals.cancelClient(clientKey, ch)
		} else {
			s.proposals.cancelAnon(anonSeq)
		}
		return state.TxnResult{}, err
	}

	timer := time.NewTimer(s.proposeTimeout)
	defer timer.Stop()

	select {
	case res := <-ch:
		if res.err != nil {
			return state.TxnResult{}, res.err
		}
		if res.txnResult == nil {
			return state.TxnResult{}, nil
		}
		return *res.txnResult, nil
	case <-timer.C:
		if useClient {
			s.proposals.cancelClient(clientKey, ch)
		} else {
			s.proposals.cancelAnon(anonSeq)
		}
		return state.TxnResult{}, ErrTimeout
	case <-s.stopCh:
		return state.TxnResult{}, s.stoppedErr()
	}
}

// ExecuteOrForwardTxn executes an atomic multi-key transaction locally if leader, or forwards to the leader.
func (s *RaftServer) ExecuteOrForwardTxn(clientID string, seqNum uint64, txn *state.TxnCommand) (state.TxnResult, error) {
	return s.router.ExecuteOrForwardTxn(clientID, seqNum, txn)
}

// SeedInitialAuth seeds the initial root/auth users into KVStore if no replicated auth state exists yet.
func (s *RaftServer) SeedInitialAuth(data []byte) {
	s.kv.SeedInitialAuth(data)
}

// SetAuthSyncHook registers a callback invoked on every replica whenever Raft applies an auth delta
// or restores a snapshot containing replicated auth users.
func (s *RaftServer) SetAuthSyncHook(fn func([]byte)) {
	s.kv.SetAuthSyncHook(fn)
}

// SyncAuth proposes a full replicated auth user snapshot through Raft consensus.
func (s *RaftServer) SyncAuth(data []byte) error {
	_, err := s.Propose(state.Command{
		Op:    state.OpAuthSync,
		Value: string(data),
	})
	return err
}

// ExecuteOrForwardAuthSync replicates auth users through Raft locally if leader, or forwards to the leader.
func (s *RaftServer) ExecuteOrForwardAuthSync(data []byte) error {
	return s.router.ExecuteOrForwardAuthSync(data)
}

// AuthUpsertUser proposes a deterministic single-user upsert delta through Raft consensus.
func (s *RaftServer) AuthUpsertUser(rec state.AuthUserRecord) error {
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	_, err = s.Propose(state.Command{
		Op:    state.OpAuthUpsertUser,
		Value: string(b),
	})
	return err
}

// AuthDeleteUser proposes a deterministic single-user deletion delta through Raft consensus.
func (s *RaftServer) AuthDeleteUser(username string) error {
	_, err := s.Propose(state.Command{
		Op:  state.OpAuthDeleteUser,
		Key: username,
	})
	return err
}

// AuthRotatePassword proposes a deterministic single-user password-hash rotation delta through Raft consensus.
func (s *RaftServer) AuthRotatePassword(username, newHash string) error {
	_, err := s.Propose(state.Command{
		Op:    state.OpAuthRotatePassword,
		Key:   username,
		Value: newHash,
	})
	return err
}

// ExecuteOrForwardAuthUpsertUser replicates a user upsert delta via Raft (forwarding to leader if follower).
func (s *RaftServer) ExecuteOrForwardAuthUpsertUser(rec state.AuthUserRecord) error {
	return s.router.ExecuteOrForwardAuthUpsertUser(rec)
}

// ExecuteOrForwardAuthDeleteUser replicates a user deletion delta via Raft (forwarding to leader if follower).
func (s *RaftServer) ExecuteOrForwardAuthDeleteUser(username string) error {
	return s.router.ExecuteOrForwardAuthDeleteUser(username)
}

// ExecuteOrForwardAuthRotatePassword replicates a password rotation delta via Raft (forwarding to leader if follower).
func (s *RaftServer) ExecuteOrForwardAuthRotatePassword(username, newHash string) error {
	return s.router.ExecuteOrForwardAuthRotatePassword(username, newHash)
}

// Revision returns the current applied state machine revision.
func (s *RaftServer) Revision() uint64 { return s.kv.Revision() }

// CommitIndex returns the highest committed Raft log index.
func (s *RaftServer) CommitIndex() uint64 { return s.node.CommitIndex() }

// LatencyMetrics returns average commit latency, max commit latency, total commits,
// and average apply latency, max apply latency, and total applies.
func (s *RaftServer) LatencyMetrics() (avgCommit, maxCommit time.Duration, totalCommits uint64, avgApply, maxApply time.Duration, totalApplies uint64) {
	avgCommit, maxCommit, totalCommits = s.proposals.commitMetrics()

	totalApplies = s.totalApplies.Load()
	if totalApplies > 0 {
		avgApply = time.Duration(s.applyLatencyNs.Load() / totalApplies)
	}
	maxApply = time.Duration(s.maxApplyNs.Load())

	return avgCommit, maxCommit, totalCommits, avgApply, maxApply, totalApplies
}

// Stop gracefully shuts down the server, node loop, staging files, watcher hub, and transports.
func (s *RaftServer) Stop() {
	s.closeStopCh()
	s.node.Stop()
	_ = s.transport.Close()
	s.wg.Wait()
	s.snapRecv.close()
	s.kv.Close()
}
