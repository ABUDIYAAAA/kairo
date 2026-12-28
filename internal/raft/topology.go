package raft

import (
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
	"github.com/ABUDIYAAAA/kairo/internal/transport"
)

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

// ClusterDirectory owns peer membership addresses (both internal Raft RPC and
// advertised HTTP client addresses), per-peer outbound RPC sender loops,
// peer liveness tracking, lock-free ServerMeta snapshots, and ClusterEvent pub/sub.
type ClusterDirectory struct {
	id         int
	addr       string
	clientAddr string
	node       *Node
	transport  transport.Transport
	stopCh     <-chan struct{}
	wg         *sync.WaitGroup

	mu               sync.Mutex
	peers            map[int]string // PeerID -> internal Raft RPC address
	clientPeers      map[int]string // PeerID -> advertised HTTP client address
	peerChans        map[int]chan Message
	peerHealth       map[int]bool
	eventSubscribers map[chan ClusterEvent]struct{}

	meta atomic.Pointer[ServerMeta]
}

func newClusterDirectory(
	id int,
	addr string,
	clientAddr string,
	initialPeers map[int]string,
	initialClientPeers map[int]string,
	node *Node,
	tr transport.Transport,
	stopCh <-chan struct{},
	wg *sync.WaitGroup,
) *ClusterDirectory {
	peers := make(map[int]string, len(initialPeers))
	health := make(map[int]bool, len(initialPeers))
	for pid, paddr := range initialPeers {
		peers[pid] = paddr
		health[pid] = true
	}
	cPeers := make(map[int]string, len(initialClientPeers))
	for pid, caddr := range initialClientPeers {
		if caddr != "" && pid != id {
			cPeers[pid] = caddr
		}
	}

	d := &ClusterDirectory{
		id:               id,
		addr:             addr,
		clientAddr:       clientAddr,
		node:             node,
		transport:        tr,
		stopCh:           stopCh,
		wg:               wg,
		peers:            peers,
		clientPeers:      cPeers,
		peerChans:        make(map[int]chan Message, len(peers)),
		peerHealth:       health,
		eventSubscribers: make(map[chan ClusterEvent]struct{}),
	}

	d.RefreshMeta()

	for pid, paddr := range peers {
		ch := make(chan Message, 8192)
		d.peerChans[pid] = ch
		d.wg.Add(1)
		go d.peerSender(pid, paddr, ch)
	}

	return d
}

// RefreshMeta atomically publishes an updated ServerMeta snapshot for lock-free middleware reads.
// ActivePeersHeader strictly emits advertised HTTP client addresses (never internal Raft RPC ports).
func (d *ClusterDirectory) RefreshMeta() {
	d.mu.Lock()
	var b strings.Builder
	wrote := false
	if d.clientAddr != "" {
		b.WriteString(strconv.Itoa(d.id))
		b.WriteByte('=')
		b.WriteString(d.clientAddr)
		wrote = true
	}
	for id, caddr := range d.clientPeers {
		if caddr == "" {
			continue
		}
		if h, ok := d.peerHealth[id]; !ok || h {
			if wrote {
				b.WriteByte(',')
			}
			b.WriteString(strconv.Itoa(id))
			b.WriteByte('=')
			b.WriteString(caddr)
			wrote = true
		}
	}
	header := b.String()
	d.mu.Unlock()

	d.meta.Store(&ServerMeta{
		NodeID:            d.id,
		Role:              d.node.Role(),
		Term:              d.node.Term(),
		LeaderID:          d.node.Lead(),
		ConfRev:           d.node.ConfRev(),
		ActivePeersHeader: header,
	})
}

// Meta returns a lock-free snapshot of node metadata for HTTP/binary middleware.
func (d *ClusterDirectory) Meta() *ServerMeta {
	return d.meta.Load()
}

// ActivePeersHeader returns a precomputed comma-separated list of active peers (lock-free, zero-alloc).
func (d *ClusterDirectory) ActivePeersHeader() string {
	return d.meta.Load().ActivePeersHeader
}

// PeerAddr returns the configured Raft RPC address for peerID.
func (d *ClusterDirectory) PeerAddr(peerID int) (string, bool) {
	d.mu.Lock()
	addr, ok := d.peers[peerID]
	d.mu.Unlock()
	return addr, ok
}

// Send enqueues an outbound Raft protocol message to the target peer's dedicated sender goroutine.
func (d *ClusterDirectory) Send(msg Message) {
	d.mu.Lock()
	ch, ok := d.peerChans[msg.To]
	d.mu.Unlock()
	if ok {
		select {
		case ch <- msg:
		default:
			// Queue full or peer backlogged; drop to avoid blocking the Ready loop
		}
	}
}

// ApplyConfChange updates peer routing tables, spawns or tears down peer senders,
// refreshes metadata, and broadcasts a conf_change event.
func (d *ClusterDirectory) ApplyConfChange(cc storage.ConfChange) {
	d.mu.Lock()
	switch cc.Type {
	case storage.ConfAddLearner:
		d.peers[cc.NodeID] = cc.Addr
		if cc.ClientAddr != "" && cc.NodeID != d.id {
			d.clientPeers[cc.NodeID] = cc.ClientAddr
		}
		d.peerHealth[cc.NodeID] = true
		if cc.NodeID != d.id {
			if _, exists := d.peerChans[cc.NodeID]; !exists {
				ch := make(chan Message, 8192)
				d.peerChans[cc.NodeID] = ch
				d.wg.Add(1)
				go d.peerSender(cc.NodeID, cc.Addr, ch)
			}
		}
		slog.Info("added learner to cluster", slog.Int("node_id", cc.NodeID), slog.String("addr", cc.Addr), slog.String("client_addr", cc.ClientAddr))

	case storage.ConfPromoteVoter:
		slog.Info("promoted learner to voter", slog.Int("node_id", cc.NodeID))

	case storage.ConfRemoveNode:
		if ch, exists := d.peerChans[cc.NodeID]; exists {
			close(ch)
			delete(d.peerChans, cc.NodeID)
		}
		delete(d.peers, cc.NodeID)
		delete(d.clientPeers, cc.NodeID)
		delete(d.peerHealth, cc.NodeID)

		if cc.NodeID == d.id {
			slog.Info("node removed from cluster", slog.Int("node_id", d.id))
		}
	}

	clientPeersCopy := make(map[string]string, len(d.clientPeers)+1)
	for id, caddr := range d.clientPeers {
		if caddr != "" {
			clientPeersCopy[strconv.Itoa(id)] = caddr
		}
	}
	if d.clientAddr != "" {
		clientPeersCopy[strconv.Itoa(d.id)] = d.clientAddr
	}
	d.mu.Unlock()

	d.RefreshMeta()
	d.Broadcast(ClusterEvent{
		Type:     "conf_change",
		NodeID:   cc.NodeID,
		Addr:     cc.ClientAddr,
		LeaderID: d.node.Lead(),
		Term:     d.node.Term(),
		ConfRev:  d.node.ConfRev(),
		Peers:    clientPeersCopy,
	})
}

// SyncFromConfState reconciles the peer routing tables and sender goroutines
// against a snapshot's ConfState (voters, learners, and peer/client addresses).
func (d *ClusterDirectory) SyncFromConfState(cs storage.ConfState) {
	if len(cs.Voters) == 0 && len(cs.Learners) == 0 && len(cs.Peers) == 0 && len(cs.ClientPeers) == 0 {
		return
	}

	activeMembers := make(map[int]bool, len(cs.Voters)+len(cs.Learners))
	for _, v := range cs.Voters {
		activeMembers[v] = true
	}
	for _, l := range cs.Learners {
		activeMembers[l] = true
	}

	d.mu.Lock()
	// Remove peers that are no longer in the active membership when Voters/Learners are specified.
	if len(activeMembers) > 0 {
		for pid := range d.peers {
			if !activeMembers[pid] {
				if ch, exists := d.peerChans[pid]; exists {
					close(ch)
					delete(d.peerChans, pid)
				}
				delete(d.peers, pid)
				delete(d.clientPeers, pid)
				delete(d.peerHealth, pid)
			}
		}
	}

	// Add or update peer RPC addresses and spawn missing peer senders.
	for pid, addr := range cs.Peers {
		if pid == d.id || addr == "" {
			continue
		}
		if len(activeMembers) > 0 && !activeMembers[pid] {
			continue
		}
		oldAddr, existed := d.peers[pid]
		d.peers[pid] = addr
		if !existed {
			d.peerHealth[pid] = true
		}
		if existed && oldAddr != addr {
			if ch, ok := d.peerChans[pid]; ok {
				close(ch)
				delete(d.peerChans, pid)
			}
		}
		if _, exists := d.peerChans[pid]; !exists {
			ch := make(chan Message, 8192)
			d.peerChans[pid] = ch
			d.wg.Add(1)
			go d.peerSender(pid, addr, ch)
		}
	}

	// Add or update advertised client addresses.
	for pid, caddr := range cs.ClientPeers {
		if pid == d.id || caddr == "" {
			continue
		}
		if len(activeMembers) > 0 && !activeMembers[pid] {
			continue
		}
		d.clientPeers[pid] = caddr
	}
	d.mu.Unlock()

	d.RefreshMeta()
}

// UpdatePeerLiveness updates a peer's observed liveness and emits a peer_health event on transitions.
func (d *ClusterDirectory) UpdatePeerLiveness(peerID int, healthy bool) {
	d.mu.Lock()
	old, exists := d.peerHealth[peerID]
	if exists && old == healthy {
		d.mu.Unlock()
		return
	}
	d.peerHealth[peerID] = healthy
	caddr := d.clientPeers[peerID]
	d.mu.Unlock()

	d.RefreshMeta()
	d.Broadcast(ClusterEvent{
		Type:     "peer_health",
		NodeID:   peerID,
		Addr:     caddr,
		Healthy:  healthy,
		LeaderID: d.node.Lead(),
		Term:     d.node.Term(),
		ConfRev:  d.node.ConfRev(),
	})
}

// Broadcast fans out a ClusterEvent non-blockingly to all active subscribers.
func (d *ClusterDirectory) Broadcast(ev ClusterEvent) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for ch := range d.eventSubscribers {
		select {
		case ch <- ev:
		default:
		}
	}
}

// SubscribeClusterEvents registers a listener for real-time cluster membership and health events.
func (d *ClusterDirectory) SubscribeClusterEvents() (<-chan ClusterEvent, func()) {
	d.mu.Lock()
	defer d.mu.Unlock()
	ch := make(chan ClusterEvent, 128)
	d.eventSubscribers[ch] = struct{}{}
	unsub := func() {
		d.mu.Lock()
		delete(d.eventSubscribers, ch)
		d.mu.Unlock()
	}
	return ch, unsub
}

// PeerHealth returns a snapshot of peer liveness based on leader heartbeats.
func (d *ClusterDirectory) PeerHealth() map[int]bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	res := make(map[int]bool, len(d.peers)+1)
	res[d.id] = true
	for id := range d.peers {
		if h, ok := d.peerHealth[id]; ok {
			res[id] = h
		} else {
			res[id] = true
		}
	}
	return res
}

// PeersCopy returns a snapshot of all known node ID -> Raft RPC address mappings including self.
func (d *ClusterDirectory) PeersCopy() map[int]string {
	d.mu.Lock()
	defer d.mu.Unlock()
	peersCopy := make(map[int]string, len(d.peers)+1)
	for id, addr := range d.peers {
		peersCopy[id] = addr
	}
	peersCopy[d.id] = d.addr
	return peersCopy
}

// ClientPeersCopy returns a snapshot of all known node ID -> advertised HTTP client address mappings.
func (d *ClusterDirectory) ClientPeersCopy() map[int]string {
	d.mu.Lock()
	defer d.mu.Unlock()
	res := make(map[int]string, len(d.clientPeers)+1)
	for id, caddr := range d.clientPeers {
		if caddr != "" {
			res[id] = caddr
		}
	}
	if d.clientAddr != "" {
		res[d.id] = d.clientAddr
	}
	return res
}

type orderedAppendTransport interface {
	EnqueueAppendEntries(addr string, args *transport.AppendEntriesArgs) (<-chan transport.AppendEntriesAsyncResult, error)
}

func (d *ClusterDirectory) peerSender(_ int, addr string, ch chan Message) {
	defer d.wg.Done()
	sem := make(chan struct{}, maxPeerInflightRPCs)
	var inflightWG sync.WaitGroup
	defer inflightWG.Wait()

	orderedTr, supportsOrderedPipeline := d.transport.(orderedAppendTransport)

	for {
		select {
		case <-d.stopCh:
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

			// Ordered pipelining for AppendEntries: enqueue frames strictly in FIFO order on
			// this single peerSender goroutine, while awaiting up to maxPeerInflightRPCs replies
			// concurrently. Eliminates out-of-order TCP arrival thrashing.
			if m.Type == MsgApp && supportsOrderedPipeline {
				select {
				case sem <- struct{}{}:
				case <-d.stopCh:
					return
				}
				args := transport.AppendEntriesArgs{
					Term:         m.Term,
					LeaderId:     m.From,
					PrevLogIndex: m.Index,
					PrevLogTerm:  m.LogTerm,
					Entries:      m.Entries,
					LeaderCommit: m.Commit,
				}
				sentAt := monoNow()
				resCh, enqErr := orderedTr.EnqueueAppendEntries(addr, &args)
				if enqErr != nil {
					<-sem
					d.UpdatePeerLiveness(m.To, false)
					continue
				}
				inflightWG.Add(1)
				go func(msg Message, started int64, ch <-chan transport.AppendEntriesAsyncResult) {
					defer func() {
						<-sem
						inflightWG.Done()
					}()
					res := <-ch
					if res.Err == nil {
						d.UpdatePeerLiveness(msg.To, true)
						_ = d.node.Step(Message{
							Type:   MsgAppResp,
							From:   msg.To,
							To:     msg.From,
							Term:   res.Reply.Term,
							Reject: !res.Reply.Success,
							Index:  res.Reply.MatchIndex,
							SentAt: started,
						})
					} else {
						d.UpdatePeerLiveness(msg.To, false)
					}
				}(m, sentAt, resCh)
			} else {
				d.sendRPC(m, addr)
			}
		}
	}
}

func (d *ClusterDirectory) sendRPC(m Message, addr string) {
	switch m.Type {
	case MsgVote, MsgPreVote:
		args := transport.RequestVoteArgs{
			Term:         m.Term,
			CandidateId:  m.From,
			LastLogIndex: m.Index,
			LastLogTerm:  m.LogTerm,
			PreVote:      m.Type == MsgPreVote,
			Force:        m.Force,
		}
		var reply transport.RequestVoteReply
		if err := d.transport.RequestVote(addr, &args, &reply); err == nil {
			if reply.VoteGranted {
				action := "received vote"
				if m.Type == MsgPreVote {
					action = "received pre-vote"
				}
				slog.Info(action,
					slog.Int("node_id", d.id),
					slog.Int("from_peer", m.To),
					slog.Uint64("term", reply.Term),
				)
			} else {
				slog.Debug("peer rejected vote",
					slog.Int("node_id", d.id),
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
			_ = d.node.Step(Message{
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
		sentAt := monoNow()
		if err := d.transport.AppendEntries(addr, &args, &reply); err == nil {
			d.UpdatePeerLiveness(m.To, true)
			_ = d.node.Step(Message{
				Type:   MsgAppResp,
				From:   m.To,
				To:     m.From,
				Term:   reply.Term,
				Reject: !reply.Success,
				Index:  reply.MatchIndex,
				SentAt: sentAt,
			})
		} else {
			d.UpdatePeerLiveness(m.To, false)
		}

	case MsgSnap:
		if m.Snapshot == nil {
			return
		}
		cs := m.Snapshot.Metadata.ConfState
		if len(cs.Peers) == 0 {
			cs.Peers = d.PeersCopy()
		}
		if len(cs.ClientPeers) == 0 {
			cs.ClientPeers = d.ClientPeersCopy()
		}

		const snapshotChunkSize = 1 << 20 // 1 MB per InstallSnapshot chunk
		total := len(m.Snapshot.Data)
		var reply transport.InstallSnapshotReply
		for offset := 0; ; offset += snapshotChunkSize {
			end := offset + snapshotChunkSize
			if end > total {
				end = total
			}
			done := end >= total
			args := transport.InstallSnapshotArgs{
				Term:              m.Term,
				LeaderId:          m.From,
				LastIncludedIndex: m.Snapshot.Metadata.LastIncludedIndex,
				LastIncludedTerm:  m.Snapshot.Metadata.LastIncludedTerm,
				Data:              m.Snapshot.Data[offset:end],
				Offset:            uint64(offset),
				Done:              done,
				Chunked:           true,
			}
			if offset == 0 || done {
				args.ConfState = cs
			}
			if err := d.transport.InstallSnapshot(addr, &args, &reply); err != nil {
				d.UpdatePeerLiveness(m.To, false)
				return
			}
			d.UpdatePeerLiveness(m.To, true)
			if reply.Term > m.Term {
				_ = d.node.Step(Message{
					Type:   MsgSnapResp,
					From:   m.To,
					To:     m.From,
					Term:   reply.Term,
					Reject: true,
				})
				return
			}
			if done {
				break
			}
		}

		_ = d.node.Step(Message{
			Type: MsgSnapResp,
			From: m.To,
			To:   m.From,
			Term: reply.Term,
		})

	case MsgTimeoutNow:
		var reply transport.ClientForwardReply
		_ = d.transport.ClientForward(addr, &transport.ClientForwardArgs{
			Op:     "TIMEOUT_NOW",
			SeqNum: m.Term,
		}, &reply)
	}
}
