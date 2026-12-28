package wire

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/metrics"
	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
)

const (
	tcpBufSize         = 256 * 1024
	writeChanCap       = 4096
	defaultHandshakeTO = 5 * time.Second
	defaultMaxConns    = 10000
	defaultMaxInflight = 1024
)

type outFrame struct {
	reqID   uint64
	status  byte
	payload []byte
	// Zero-alloc fast path for StatusOK item responses (avoids EncodeItemResp allocation)
	hasItem    bool
	itemVal    string
	itemVer    uint64
	itemModRev uint64
}

type watchBackend interface {
	Watch(ctx context.Context, key string, prefix bool, sinceRev uint64) (<-chan state.WatchEvent, []state.WatchEvent, func(), error)
	Revision() uint64
}

type peerAddrBackend interface {
	ClientPeers() map[int]string
}

type clientDedupBackend interface {
	ExecuteOrForwardPutWithClient(clientID string, seqNum uint64, key, value string, expectedVersion *uint64) (state.Item, error)
	ExecuteOrForwardDeleteWithClient(clientID string, seqNum uint64, key string) (state.Item, error)
}

type linearizableScanBackend interface {
	ExecuteOrForwardLinearizableScanPrefix(prefix string) (map[string]state.Item, uint64, error)
}

type atomicBatchBackend interface {
	ExecuteOrForwardBatchWrite(ops []state.Command) ([]state.Item, error)
}

type rangeBackend interface {
	Range(opts state.RangeOptions) state.RangeResult
	ExecuteOrForwardLinearizableRange(opts state.RangeOptions) (state.RangeResult, error)
}

type txnBackend interface {
	ExecuteOrForwardTxn(clientID string, seqNum uint64, txn *state.TxnCommand) (state.TxnResult, error)
}

type leaseLookupBackend interface {
	LeaseTTL(leaseID uint64) (state.LeaseInfo, bool)
}

type leaseBackend interface {
	ExecuteOrForwardPutWithOptions(clientID string, seqNum uint64, key, value string, expectedVersion *uint64, ttlMs int64, leaseID uint64) (state.Item, error)
	ExecuteOrForwardLeaseGrantWithOwner(ttlMs int64, owner string) (state.LeaseInfo, error)
	ExecuteOrForwardLeaseKeepAliveWithOwner(leaseID uint64, callerOwner string) (state.LeaseInfo, error)
	ExecuteOrForwardLeaseRevokeWithOwner(leaseID uint64, callerOwner string) error
}

// KVBackend defines the narrow seam required by the binary TCP wire server.
// Decouples wire framing and connection multiplexing from the full RaftServer surface.
type KVBackend interface {
	Leader() int
	Get(key string) (state.Item, error)
	TryFastLinearizableGet(key string) (state.Item, bool, error)
	ExecuteOrForwardLinearizableGet(key string) (state.Item, error)
	ExecuteOrForwardPut(key, value string, expectedVersion *uint64) (state.Item, error)
	ExecuteOrForwardDelete(key string) (state.Item, error)
}

type connAuthMeta struct {
	user        string
	fingerprint string
}

// Server serves Kairo's multiplexed, pipelined binary client protocol over TCP (optionally TLS 1.3).
type Server struct {
	mu          sync.Mutex
	listener    net.Listener
	rs          KVBackend
	authMgr     *auth.Manager
	handshakeTO time.Duration
	maxConns    int
	maxInflight int
	conns       map[net.Conn]*connAuthMeta
	quit        chan struct{}
	wg          sync.WaitGroup
}

// NewServer starts a multiplexed binary client TCP server bound to addr.
func NewServer(addr string, rs KVBackend, authMgr *auth.Manager) (*Server, error) {
	return NewServerWithTLS(addr, rs, authMgr, nil)
}

// NewServerWithTLS starts a multiplexed binary client TCP server (optionally wrapped in TLS 1.3).
func NewServerWithTLS(addr string, rs KVBackend, authMgr *auth.Manager, tlsCfg *tls.Config) (*Server, error) {
	if authMgr == nil {
		authMgr = auth.NewStaticManager(auth.DefaultUsername, auth.DefaultPassword)
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("wire: failed to listen on %s: %w", addr, err)
	}
	if tlsCfg != nil {
		ln = tls.NewListener(ln, tlsCfg)
	}
	s := &Server{
		listener:    ln,
		rs:          rs,
		authMgr:     authMgr,
		handshakeTO: defaultHandshakeTO,
		maxConns:    defaultMaxConns,
		maxInflight: defaultMaxInflight,
		conns:       make(map[net.Conn]*connAuthMeta),
		quit:        make(chan struct{}),
	}
	authMgr.OnAuthChange(s.kickRevokedConns)
	s.wg.Add(1)
	go s.serve()
	return s, nil
}

// NewHandlerServer creates a wire.Server without its own TCP listener,
// intended for use with MuxListener via ServeConn.
func NewHandlerServer(rs KVBackend, authMgr *auth.Manager) *Server {
	if authMgr == nil {
		authMgr = auth.NewStaticManager(auth.DefaultUsername, auth.DefaultPassword)
	}
	s := &Server{
		rs:          rs,
		authMgr:     authMgr,
		handshakeTO: defaultHandshakeTO,
		maxConns:    defaultMaxConns,
		maxInflight: defaultMaxInflight,
		conns:       make(map[net.Conn]*connAuthMeta),
		quit:        make(chan struct{}),
	}
	authMgr.OnAuthChange(s.kickRevokedConns)
	return s
}

// ServeConn serves a single binary client connection (e.g. dispatched by MuxListener).
func (s *Server) ServeConn(conn net.Conn) {
	if !s.tryTrackConn(conn) {
		_ = conn.Close()
		return
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
		_ = tc.SetReadBuffer(tcpBufSize)
		_ = tc.SetWriteBuffer(tcpBufSize)
	}
	s.wg.Add(1)
	defer s.wg.Done()
	defer func() {
		s.trackConn(conn, false)
		_ = conn.Close()
	}()
	s.serveConn(conn)
}

// Addr returns the bound listener address.
func (s *Server) Addr() string {
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *Server) serve() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.quit:
				return
			default:
				continue
			}
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
			_ = tc.SetReadBuffer(tcpBufSize)
			_ = tc.SetWriteBuffer(tcpBufSize)
		}
		if !s.tryTrackConn(conn) {
			_ = conn.Close()
			continue
		}
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer func() {
				s.trackConn(c, false)
				_ = c.Close()
			}()
			s.serveConn(c)
		}(conn)
	}
}

func (s *Server) serveConn(c net.Conn) {
	remoteAddr := ""
	if c.RemoteAddr() != nil {
		remoteAddr = c.RemoteAddr().String()
	}
	isTrustedProxy := s.authMgr.IsTrustedProxy(remoteAddr)
	if !isTrustedProxy && s.authMgr.IsRateLimited(remoteAddr) {
		return
	}

	br := bufio.NewReaderSize(c, tcpBufSize)
	bw := bufio.NewWriterSize(c, tcpBufSize)

	// 1. Once-per-connection authentication handshake under strict deadline (blocks slowloris)
	_ = c.SetDeadline(time.Now().Add(s.handshakeTO))
	user, pass, err := ReadHandshake(br)
	if err != nil {
		return
	}
	principal, authErr := s.authMgr.VerifyUserStrict(user, pass)
	if errors.Is(authErr, auth.ErrAuthSaturated) {
		_ = WriteHandshakeReply(bw, StatusError, 0)
		_ = bw.Flush()
		return
	}
	if principal == nil {
		if !isTrustedProxy {
			s.authMgr.RecordAuthFailure(remoteAddr, "krp1", user)
		}
		_ = WriteHandshakeReply(bw, StatusUnauthorized, 0)
		_ = bw.Flush()
		return
	}
	if fp, ok := s.authMgr.UserFingerprint(user); ok {
		s.setConnAuth(c, user, fp)
	}
	leaderID := 0
	if s.rs != nil {
		leaderID = s.rs.Leader()
	}
	if err := WriteHandshakeReply(bw, StatusOK, leaderID); err != nil {
		return
	}
	if err := bw.Flush(); err != nil {
		return
	}
	_ = c.SetDeadline(time.Time{})

	writeCh := make(chan outFrame, writeChanCap)
	connDone := make(chan struct{})

	writeOne := func(f outFrame) error {
		if f.hasItem {
			return WriteItemFrame(bw, f.reqID, f.itemVal, f.itemVer, f.itemModRev)
		}
		return WriteFrame(bw, f.reqID, f.status, f.payload)
	}

	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for {
			select {
			case <-connDone:
				return
			case f := <-writeCh:
				if err := writeOne(f); err != nil {
					_ = c.Close()
					return
				}
				// Coalesce queued response frames before flushing TCP socket
				for i := 0; i < 128; i++ {
					select {
					case nf := <-writeCh:
						if err := writeOne(nf); err != nil {
							_ = c.Close()
							return
						}
					default:
						i = 128
					}
				}
				if err := bw.Flush(); err != nil {
					_ = c.Close()
					return
				}
			}
		}
	}()

	var (
		watchSeq  atomic.Uint64
		watchesMu sync.Mutex
		watches   = make(map[uint64]context.CancelFunc)
		handlerWG sync.WaitGroup
		sem       = make(chan struct{}, s.maxInflight)
		scratch   = make([]byte, 0, 512)
	)

	stopAllWatches := func() {
		watchesMu.Lock()
		for id, cancel := range watches {
			cancel()
			delete(watches, id)
		}
		watchesMu.Unlock()
	}

readLoop:
	for {
		reqID, opCode, payload, nextScratch, err := ReadFrameInto(br, scratch)
		scratch = nextScratch
		if err != nil {
			break
		}
		metrics.KRP1RequestsTotal.Add(1)

		// Ultra-fast inline path for Ping and zero-RTT Leader Lease GET / stale GET (zero goroutine spawn, zero resp alloc!)
		if opCode == OpPing {
			select {
			case writeCh <- outFrame{reqID: reqID, status: StatusOK}:
			case <-connDone:
			}
			continue
		}
		if opCode == OpGet && s.rs != nil {
			key, stale, decErr := DecodeGetReq(payload)
			if decErr != nil {
				select {
				case writeCh <- outFrame{reqID: reqID, status: StatusError, payload: []byte(decErr.Error())}:
				case <-connDone:
				}
				continue
			}
			if !principal.CanRead(key) {
				select {
				case writeCh <- outFrame{reqID: reqID, status: StatusUnauthorized, payload: []byte("forbidden: read not permitted for key")}:
				case <-connDone:
				}
				continue
			}
			if stale {
				item, getErr := s.rs.Get(key)
				if getErr == nil {
					select {
					case writeCh <- outFrame{reqID: reqID, status: StatusOK, hasItem: true, itemVal: item.Value, itemVer: item.Version, itemModRev: item.ModRevision}:
					case <-connDone:
					}
				} else {
					st, respPayload := s.encodeItemOrErr(item, getErr)
					select {
					case writeCh <- outFrame{reqID: reqID, status: st, payload: respPayload}:
					case <-connDone:
					}
				}
				continue
			}
			if item, ok, getErr := s.rs.TryFastLinearizableGet(key); ok {
				if getErr == nil {
					select {
					case writeCh <- outFrame{reqID: reqID, status: StatusOK, hasItem: true, itemVal: item.Value, itemVer: item.Version, itemModRev: item.ModRevision}:
					case <-connDone:
					}
				} else {
					st, respPayload := s.encodeItemOrErr(item, getErr)
					select {
					case writeCh <- outFrame{reqID: reqID, status: st, payload: respPayload}:
					case <-connDone:
					}
				}
				continue
			}
		}

		// Copy payload off reusable scratch buffer before handing to a goroutine
		var dataCopy []byte
		if len(payload) > 0 {
			dataCopy = make([]byte, len(payload))
			copy(dataCopy, payload)
		}

		if opCode == OpWatch {
			select {
			case sem <- struct{}{}:
			case <-connDone:
				break
			}
			handlerWG.Add(1)
			go func(id uint64, data []byte) {
				defer func() {
					<-sem
					handlerWG.Done()
				}()
				s.handleWatch(principal, id, data, writeCh, connDone, &watchSeq, &watchesMu, watches)
			}(reqID, dataCopy)
			continue
		}
		if opCode == OpUnwatch {
			wid, decErr := DecodeWatchID(dataCopy)
			if decErr != nil {
				select {
				case writeCh <- outFrame{reqID: reqID, status: StatusError, payload: []byte(decErr.Error())}:
				case <-connDone:
				}
				continue
			}
			watchesMu.Lock()
			if cancel, ok := watches[wid]; ok {
				cancel()
				delete(watches, wid)
			}
			watchesMu.Unlock()
			select {
			case writeCh <- outFrame{reqID: reqID, status: StatusOK}:
			case <-connDone:
			}
			continue
		}

		select {
		case sem <- struct{}{}:
		case <-connDone:
			break readLoop
		}
		handlerWG.Add(1)
		go func(id uint64, op byte, data []byte) {
			defer func() {
				<-sem
				handlerWG.Done()
			}()
			st, respPayload := s.dispatch(principal, op, data)
			select {
			case writeCh <- outFrame{reqID: id, status: st, payload: respPayload}:
			case <-connDone:
			}
		}(reqID, opCode, dataCopy)
	}

	stopAllWatches()
	close(connDone)
	handlerWG.Wait()
	writerWG.Wait()
}

func watchEventTypeToWire(t state.WatchEventType) byte {
	switch t {
	case state.EventPut:
		return WatchEventPut
	case state.EventDelete:
		return WatchEventDelete
	case state.EventProgress:
		return WatchEventProgress
	default:
		return WatchEventError
	}
}

func (s *Server) handleWatch(
	principal *auth.User,
	reqID uint64,
	data []byte,
	writeCh chan outFrame,
	connDone chan struct{},
	watchSeq *atomic.Uint64,
	watchesMu *sync.Mutex,
	watches map[uint64]context.CancelFunc,
) {
	wb, ok := s.rs.(watchBackend)
	if !ok || s.rs == nil {
		select {
		case writeCh <- outFrame{reqID: reqID, status: StatusError, payload: []byte("watch unsupported")}:
		case <-connDone:
		}
		return
	}
	key, prefix, progress, sinceRev, err := DecodeWatchReq(data)
	if err != nil {
		select {
		case writeCh <- outFrame{reqID: reqID, status: StatusError, payload: []byte(err.Error())}:
		case <-connDone:
		}
		return
	}
	if !principal.CanRead(key) {
		select {
		case writeCh <- outFrame{reqID: reqID, status: StatusUnauthorized, payload: []byte("forbidden: watch not permitted for key")}:
		case <-connDone:
		}
		return
	}

	wctx, cancel := context.WithCancel(context.Background())
	eventsCh, replayed, unsub, err := wb.Watch(wctx, key, prefix, sinceRev)
	if err != nil {
		cancel()
		st := StatusError
		var msg []byte
		switch {
		case errors.Is(err, state.ErrCompacted):
			st = StatusCompacted
		case errors.Is(err, state.ErrMaxWatchersLimit):
			st = StatusMaxWatchers
		default:
			msg = []byte(err.Error())
		}
		select {
		case writeCh <- outFrame{reqID: reqID, status: st, payload: msg}:
		case <-connDone:
		}
		return
	}
	defer unsub()

	wid := watchSeq.Add(1)
	watchesMu.Lock()
	select {
	case <-connDone:
		watchesMu.Unlock()
		cancel()
		return
	default:
		watches[wid] = cancel
	}
	watchesMu.Unlock()
	defer func() {
		watchesMu.Lock()
		delete(watches, wid)
		watchesMu.Unlock()
		cancel()
	}()

	// Acknowledge watch creation with assigned watchID
	select {
	case writeCh <- outFrame{reqID: reqID, status: StatusOK, payload: EncodeWatchID(wid)}:
	case <-connDone:
		return
	}

	sendEv := func(ev state.WatchEvent) bool {
		payload := EncodeWatchEvent(WireWatchEvent{
			WatchID:     wid,
			EventType:   watchEventTypeToWire(ev.Type),
			Key:         ev.Key,
			Value:       ev.Value,
			PrevValue:   ev.PrevValue,
			Version:     ev.Version,
			ModRevision: ev.ModRevision,
		})
		select {
		case writeCh <- outFrame{reqID: 0, status: StatusWatchEvent, payload: payload}:
			return true
		case <-connDone:
			return false
		case <-wctx.Done():
			return false
		}
	}

	for _, ev := range replayed {
		if !sendEv(ev) {
			return
		}
	}

	var progTicker *time.Ticker
	var progCh <-chan time.Time
	if progress {
		progTicker = time.NewTicker(15 * time.Second)
		defer progTicker.Stop()
		progCh = progTicker.C
	}

	for {
		select {
		case <-connDone:
			return
		case <-wctx.Done():
			return
		case <-progCh:
			if !sendEv(state.WatchEvent{Type: state.EventProgress, ModRevision: wb.Revision()}) {
				return
			}
		case ev, ok := <-eventsCh:
			if !ok {
				return
			}
			if !sendEv(ev) {
				return
			}
			if ev.Type == state.EventError {
				return
			}
		}
	}
}

func (s *Server) encodeNotLeader() (byte, []byte) {
	if s.rs == nil {
		return StatusNotLeader, nil
	}
	leaderID := s.rs.Leader()
	if leaderID <= 0 {
		return StatusNotLeader, nil
	}
	var addr string
	if pb, ok := s.rs.(peerAddrBackend); ok {
		if peers := pb.ClientPeers(); peers != nil {
			addr = peers[leaderID]
		}
	}
	if addr == "" {
		return StatusNotLeader, nil
	}
	return StatusNotLeader, EncodeRedirect(leaderID, addr)
}

func (s *Server) encodeItemOrErr(item state.Item, err error) (byte, []byte) {
	if err == nil {
		return StatusOK, EncodeItemResp(item.Value, item.Version, item.ModRevision)
	}
	switch {
	case errors.Is(err, state.ErrKeyNotFound):
		return StatusNotFound, nil
	case errors.Is(err, raft.ErrNotLeader):
		return s.encodeNotLeader()
	case errors.Is(err, state.ErrVersionMismatch):
		return StatusVersionMismatch, nil
	case errors.Is(err, state.ErrMemoryLimitExceeded):
		return StatusMemoryLimit, nil
	default:
		return StatusError, []byte(err.Error())
	}
}

func (s *Server) dispatch(principal *auth.User, opCode byte, data []byte) (byte, []byte) {
	if s.rs == nil {
		return StatusError, []byte("raft server unavailable")
	}
	switch opCode {
	case OpGet:
		key, stale, err := DecodeGetReq(data)
		if err != nil {
			return StatusError, []byte(err.Error())
		}
		if !principal.CanRead(key) {
			return StatusUnauthorized, []byte("forbidden: read not permitted for key")
		}
		var item state.Item
		if stale {
			item, err = s.rs.Get(key)
		} else {
			item, err = s.rs.ExecuteOrForwardLinearizableGet(key)
		}
		return s.encodeItemOrErr(item, err)

	case OpPut:
		key, val, expVer, clientID, seqNum, ttlMs, leaseID, err := DecodePutReqFull(data)
		if err != nil {
			return StatusError, []byte(err.Error())
		}
		if !principal.CanWrite(key) {
			return StatusUnauthorized, []byte("forbidden: write not permitted for key")
		}
		if leaseID != 0 && !principal.CanAdmin() {
			if lb, ok := s.rs.(leaseLookupBackend); ok {
				info, found := lb.LeaseTTL(leaseID)
				if !found {
					return StatusNotFound, []byte(state.ErrLeaseNotFound.Error())
				}
				if info.Owner != principal.Username {
					return StatusUnauthorized, []byte("forbidden: lease owned by another user")
				}
			}
		}
		var item state.Item
		if ttlMs > 0 || leaseID != 0 {
			if lb, ok := s.rs.(leaseBackend); ok {
				item, err = lb.ExecuteOrForwardPutWithOptions(clientID, seqNum, key, val, expVer, ttlMs, leaseID)
				return s.encodeItemOrErr(item, err)
			}
			return StatusError, []byte("TTL/lease unsupported")
		}
		if clientID != "" && seqNum > 0 {
			if db, ok := s.rs.(clientDedupBackend); ok {
				item, err = db.ExecuteOrForwardPutWithClient(clientID, seqNum, key, val, expVer)
				return s.encodeItemOrErr(item, err)
			}
		}
		item, err = s.rs.ExecuteOrForwardPut(key, val, expVer)
		return s.encodeItemOrErr(item, err)

	case OpLeaseGrant:
		if !principal.CanWriteAny() {
			return StatusUnauthorized, []byte("forbidden: lease grant requires readwrite or admin role")
		}
		lb, ok := s.rs.(leaseBackend)
		if !ok {
			return StatusError, []byte("leases unsupported")
		}
		ttlMs, err := DecodeLeaseGrantReq(data)
		if err != nil || ttlMs <= 0 {
			return StatusError, []byte("invalid lease ttl_ms")
		}
		info, err := lb.ExecuteOrForwardLeaseGrantWithOwner(ttlMs, principal.Username)
		if err != nil {
			return s.encodeItemOrErr(state.Item{}, err)
		}
		return StatusOK, EncodeLeaseResp(info.ID, info.TTLMs, info.ExpiresAt)

	case OpLeaseKeepAlive:
		if !principal.CanWriteAny() {
			return StatusUnauthorized, []byte("forbidden: lease keepalive requires readwrite or admin role")
		}
		lb, ok := s.rs.(leaseBackend)
		if !ok {
			return StatusError, []byte("leases unsupported")
		}
		lid, err := DecodeLeaseIDReq(data)
		if err != nil || lid == 0 {
			return StatusError, []byte("invalid lease_id")
		}
		caller := ""
		if !principal.CanAdmin() {
			caller = principal.Username
		}
		info, err := lb.ExecuteOrForwardLeaseKeepAliveWithOwner(lid, caller)
		if err != nil {
			if errors.Is(err, state.ErrLeaseNotFound) {
				return StatusNotFound, []byte(err.Error())
			}
			if errors.Is(err, state.ErrLeaseForbidden) {
				return StatusUnauthorized, []byte(err.Error())
			}
			return s.encodeItemOrErr(state.Item{}, err)
		}
		return StatusOK, EncodeLeaseResp(info.ID, info.TTLMs, info.ExpiresAt)

	case OpLeaseRevoke:
		if !principal.CanWriteAny() {
			return StatusUnauthorized, []byte("forbidden: lease revoke requires readwrite or admin role")
		}
		lb, ok := s.rs.(leaseBackend)
		if !ok {
			return StatusError, []byte("leases unsupported")
		}
		lid, err := DecodeLeaseIDReq(data)
		if err != nil || lid == 0 {
			return StatusError, []byte("invalid lease_id")
		}
		caller := ""
		if !principal.CanAdmin() {
			caller = principal.Username
		}
		if err := lb.ExecuteOrForwardLeaseRevokeWithOwner(lid, caller); err != nil {
			if errors.Is(err, state.ErrLeaseNotFound) {
				return StatusNotFound, []byte(err.Error())
			}
			if errors.Is(err, state.ErrLeaseForbidden) {
				return StatusUnauthorized, []byte(err.Error())
			}
			return s.encodeItemOrErr(state.Item{}, err)
		}
		return StatusOK, nil

	case OpDelete:
		key, clientID, seqNum, err := DecodeDeleteReqWithClient(data)
		if err != nil {
			return StatusError, []byte(err.Error())
		}
		if !principal.CanWrite(key) {
			return StatusUnauthorized, []byte("forbidden: delete not permitted for key")
		}
		var item state.Item
		if clientID != "" && seqNum > 0 {
			if db, ok := s.rs.(clientDedupBackend); ok {
				item, err = db.ExecuteOrForwardDeleteWithClient(clientID, seqNum, key)
				return s.encodeItemOrErr(item, err)
			}
		}
		item, err = s.rs.ExecuteOrForwardDelete(key)
		return s.encodeItemOrErr(item, err)

	case OpScanPrefix:
		prefix, stale, err := DecodeScanReqWithStale(data)
		if err != nil {
			return StatusError, []byte(err.Error())
		}
		if !principal.CanRead(prefix) {
			return StatusUnauthorized, []byte("forbidden: scan not permitted for prefix")
		}
		var items map[string]state.Item
		if !stale {
			if ls, ok := s.rs.(linearizableScanBackend); ok {
				var scanErr error
				items, _, scanErr = ls.ExecuteOrForwardLinearizableScanPrefix(prefix)
				if scanErr != nil {
					return s.encodeItemOrErr(state.Item{}, scanErr)
				}
			} else if scanner, ok := s.rs.(interface {
				ScanPrefix(prefix string) map[string]state.Item
			}); ok {
				items = scanner.ScanPrefix(prefix)
			} else {
				return StatusError, []byte("prefix scan unsupported")
			}
		} else {
			scanner, ok := s.rs.(interface {
				ScanPrefix(prefix string) map[string]state.Item
			})
			if !ok {
				return StatusError, []byte("prefix scan unsupported")
			}
			items = scanner.ScanPrefix(prefix)
		}
		entries := make([]ScanEntry, 0, len(items))
		for k, it := range items {
			if !principal.CanRead(k) {
				continue
			}
			entries = append(entries, ScanEntry{
				Key:         k,
				Value:       it.Value,
				Version:     it.Version,
				ModRevision: it.ModRevision,
			})
		}
		return StatusOK, EncodeScanResp(entries)

	case OpRange:
		req, err := DecodeRangeReq(data)
		if err != nil {
			return StatusError, []byte(err.Error())
		}
		if req.StartKey != "" && !principal.CanRead(req.StartKey) {
			return StatusUnauthorized, []byte("forbidden: range scan not permitted")
		}
		rb, ok := s.rs.(rangeBackend)
		if !ok {
			return StatusError, []byte("range queries unsupported")
		}
		ropts := state.RangeOptions{
			StartKey: req.StartKey,
			EndKey:   req.EndKey,
			Cursor:   req.Cursor,
			Limit:    int(req.Limit),
			KeysOnly: req.KeysOnly,
			Filter:   principal.CanRead,
		}
		var res state.RangeResult
		if req.Stale {
			res = rb.Range(ropts)
		} else {
			res, err = rb.ExecuteOrForwardLinearizableRange(ropts)
			if err != nil {
				return s.encodeItemOrErr(state.Item{}, err)
			}
		}
		entries := make([]ScanEntry, 0, len(res.Entries))
		for _, e := range res.Entries {
			if !principal.CanRead(e.Key) {
				continue
			}
			entries = append(entries, ScanEntry{
				Key:         e.Key,
				Value:       e.Item.Value,
				Version:     e.Item.Version,
				ModRevision: e.Item.ModRevision,
			})
		}
		return StatusOK, EncodeRangeResp(RangeResp{
			Entries:     entries,
			ModRevision: res.Revision,
			More:        res.More,
			NextCursor:  res.NextCursor,
		})

	case OpTxn:
		tb, ok := s.rs.(txnBackend)
		if !ok {
			return StatusError, []byte("transactions not supported by backend")
		}
		req, err := DecodeTxnReq(data)
		if err != nil {
			return StatusError, []byte(err.Error())
		}
		txnCmd, rbacErr := wireTxnToState(req, principal, s.rs)
		if rbacErr != nil {
			if errors.Is(rbacErr, errWireForbidden) {
				return StatusUnauthorized, []byte(rbacErr.Error())
			}
			return StatusError, []byte(rbacErr.Error())
		}
		res, txnErr := tb.ExecuteOrForwardTxn(req.ClientID, req.SeqNum, txnCmd)
		if txnErr != nil {
			return s.encodeItemOrErr(state.Item{}, txnErr)
		}
		out := TxnResp{
			Succeeded: res.Succeeded,
			Revision:  res.Revision,
			Results:   make([]WireTxnOpResp, len(res.Results)),
		}
		for i, r := range res.Results {
			var opCode byte
			switch r.Op {
			case state.OpGet:
				opCode = TxnOpGet
			case state.OpPut:
				opCode = TxnOpPut
			case state.OpDelete:
				opCode = TxnOpDelete
			}
			out.Results[i] = WireTxnOpResp{
				Op:          opCode,
				Key:         r.Key,
				Found:       r.Found,
				Value:       r.Item.Value,
				Version:     r.Item.Version,
				ModRevision: r.Item.ModRevision,
			}
		}
		return StatusOK, EncodeTxnResp(out)

	case OpBatch:
		reqs, err := DecodeBatchReq(data)
		if err != nil {
			return StatusError, []byte(err.Error())
		}
		// All-write batches execute atomically (all-or-nothing) in a single Raft log entry.
		if ab, ok := s.rs.(atomicBatchBackend); ok && isAllWriteBatch(reqs) {
			ops := make([]state.Command, len(reqs))
			for i, r := range reqs {
				switch r.OpCode {
				case OpPut:
					key, val, expVer, cid, seq, decErr := DecodePutReqWithClient(r.Payload)
					if decErr != nil {
						return StatusError, []byte(decErr.Error())
					}
					if !principal.CanWrite(key) {
						return StatusUnauthorized, []byte("forbidden: write not permitted for key")
					}
					ops[i] = state.Command{
						Op:              state.OpPut,
						Key:             key,
						Value:           val,
						ClientID:        cid,
						SequenceNum:     seq,
						ExpectedVersion: expVer,
					}
				case OpDelete:
					key, cid, seq, decErr := DecodeDeleteReqWithClient(r.Payload)
					if decErr != nil {
						return StatusError, []byte(decErr.Error())
					}
					if !principal.CanWrite(key) {
						return StatusUnauthorized, []byte("forbidden: delete not permitted for key")
					}
					ops[i] = state.Command{
						Op:          state.OpDelete,
						Key:         key,
						ClientID:    cid,
						SequenceNum: seq,
					}
				}
			}
			items, batchErr := ab.ExecuteOrForwardBatchWrite(ops)
			if batchErr != nil {
				return s.encodeItemOrErr(state.Item{}, batchErr)
			}
			resps := make([]BatchSubResp, len(items))
			for i, it := range items {
				resps[i] = BatchSubResp{
					Status:  StatusOK,
					Payload: EncodeItemResp(it.Value, it.Version, it.ModRevision),
				}
			}
			return StatusOK, EncodeBatchResp(resps)
		}

		resps := make([]BatchSubResp, len(reqs))
		for i, r := range reqs {
			if r.OpCode == OpBatch || r.OpCode == OpWatch || r.OpCode == OpUnwatch {
				resps[i] = BatchSubResp{Status: StatusError, Payload: []byte("nested batch/watch unsupported")}
				continue
			}
			st, respPayload := s.dispatch(principal, r.OpCode, r.Payload)
			resps[i] = BatchSubResp{Status: st, Payload: respPayload}
		}
		return StatusOK, EncodeBatchResp(resps)

	default:
		return StatusError, []byte(fmt.Sprintf("unknown opcode %d", opCode))
	}
}

// isAllWriteBatch returns true when a non-empty batch contains only write ops (OpPut/OpDelete)
// so it can execute atomically (all-or-nothing) in a single Raft log entry.
func isAllWriteBatch(reqs []BatchSubReq) bool {
	if len(reqs) == 0 {
		return false
	}
	for _, r := range reqs {
		if r.OpCode != OpPut && r.OpCode != OpDelete {
			return false
		}
	}
	return true
}

func (s *Server) tryTrackConn(c net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.quit:
		return false
	default:
	}
	if len(s.conns) >= s.maxConns {
		return false
	}
	s.conns[c] = &connAuthMeta{}
	metrics.KRP1ActiveConns.Add(1)
	return true
}

var errWireForbidden = errors.New("forbidden")

func wireTxnToState(req TxnReq, principal *auth.User, rs KVBackend) (*state.TxnCommand, error) {
	cmps := make([]state.TxnCompare, len(req.If))
	for i, c := range req.If {
		if !principal.CanRead(c.Key) {
			return nil, fmt.Errorf("%w: read not permitted for key %s", errWireForbidden, c.Key)
		}
		var target state.TxnCompareTarget
		switch c.Target {
		case TxnTargetVersion:
			target = state.CompareVersion
		case TxnTargetModRevision:
			target = state.CompareModRevision
		case TxnTargetValue:
			target = state.CompareValue
		case TxnTargetExists:
			target = state.CompareExists
		case TxnTargetLease:
			target = state.CompareLease
		default:
			return nil, fmt.Errorf("invalid txn compare target %d", c.Target)
		}
		var op state.TxnCompareOp
		switch c.Op {
		case TxnCmpEq:
			op = state.CompareEq
		case TxnCmpNe:
			op = state.CompareNe
		case TxnCmpLt:
			op = state.CompareLt
		case TxnCmpLe:
			op = state.CompareLe
		case TxnCmpGt:
			op = state.CompareGt
		case TxnCmpGe:
			op = state.CompareGe
		default:
			return nil, fmt.Errorf("invalid txn compare op %d", c.Op)
		}
		cmps[i] = state.TxnCompare{
			Key:         c.Key,
			Target:      target,
			Op:          op,
			Version:     c.Version,
			ModRevision: c.ModRevision,
			Value:       c.Value,
			Exists:      c.Exists,
			LeaseID:     c.LeaseID,
		}
	}

	convertOps := func(in []WireTxnOp) ([]state.TxnOp, error) {
		out := make([]state.TxnOp, len(in))
		for i, o := range in {
			var opType state.OpType
			switch o.Op {
			case TxnOpGet:
				if !principal.CanRead(o.Key) {
					return nil, fmt.Errorf("%w: read not permitted for key %s", errWireForbidden, o.Key)
				}
				opType = state.OpGet
			case TxnOpPut:
				if !principal.CanWrite(o.Key) {
					return nil, fmt.Errorf("%w: write not permitted for key %s", errWireForbidden, o.Key)
				}
				if o.LeaseID != 0 && !principal.CanAdmin() {
					if lb, ok := rs.(leaseLookupBackend); ok {
						info, found := lb.LeaseTTL(o.LeaseID)
						if !found || info.Owner != principal.Username {
							return nil, fmt.Errorf("%w: lease %d not owned by %s", errWireForbidden, o.LeaseID, principal.Username)
						}
					}
				}
				opType = state.OpPut
			case TxnOpDelete:
				if !principal.CanWrite(o.Key) {
					return nil, fmt.Errorf("%w: delete not permitted for key %s", errWireForbidden, o.Key)
				}
				opType = state.OpDelete
			default:
				return nil, fmt.Errorf("invalid txn op %d", o.Op)
			}
			out[i] = state.TxnOp{
				Op:              opType,
				Key:             o.Key,
				Value:           o.Value,
				ExpectedVersion: o.ExpectedVersion,
				TTLMs:           o.TTLMs,
				LeaseID:         o.LeaseID,
			}
		}
		return out, nil
	}

	thenOps, err := convertOps(req.Then)
	if err != nil {
		return nil, err
	}
	elseOps, err := convertOps(req.Else)
	if err != nil {
		return nil, err
	}
	return &state.TxnCommand{If: cmps, Then: thenOps, Else: elseOps}, nil
}

func (s *Server) setConnAuth(c net.Conn, user, fingerprint string) {
	s.mu.Lock()
	if meta, ok := s.conns[c]; ok {
		meta.user = user
		meta.fingerprint = fingerprint
	}
	s.mu.Unlock()
}

func (s *Server) kickRevokedConns() {
	type target struct {
		conn net.Conn
		user string
		fp   string
	}
	s.mu.Lock()
	snapshot := make([]target, 0, len(s.conns))
	for c, meta := range s.conns {
		if meta != nil && meta.user != "" {
			snapshot = append(snapshot, target{conn: c, user: meta.user, fp: meta.fingerprint})
		}
	}
	s.mu.Unlock()

	for _, t := range snapshot {
		curFP, ok := s.authMgr.UserFingerprint(t.user)
		if !ok || curFP != t.fp {
			_ = t.conn.Close()
		}
	}
}

func (s *Server) trackConn(c net.Conn, add bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if add {
		s.conns[c] = &connAuthMeta{}
		metrics.KRP1ActiveConns.Add(1)
	} else if _, ok := s.conns[c]; ok {
		delete(s.conns, c)
		metrics.KRP1ActiveConns.Add(-1)
	}
}

// Close shuts down the binary server and all active client connections.
func (s *Server) Close() error {
	s.mu.Lock()
	select {
	case <-s.quit:
		s.mu.Unlock()
		return nil
	default:
		close(s.quit)
	}
	var err error
	if s.listener != nil {
		err = s.listener.Close()
	}
	for c := range s.conns {
		_ = c.Close()
		delete(s.conns, c)
	}
	s.mu.Unlock()
	s.wg.Wait()
	return err
}
