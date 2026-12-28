package proxy

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/wire"
)

const (
	wireTCPBufSize      = 256 * 1024
	wireWriteChanCap    = 4096
	wireConnsPerBackend = 4
	wirePendingShards   = 16
	wireHandshakeTO     = 5 * time.Second
	wireMaxClientConns  = 10000
)

type wireOutFrame struct {
	reqID   uint64
	status  byte
	payload []byte
}

type upstreamPending struct {
	onResp func(status byte, payload []byte, err error)
}

type upstreamPendingShard struct {
	mu      sync.Mutex
	pending map[uint64]upstreamPending
	_       [40]byte // cache-line padding to prevent false sharing
}

type upstreamWireConn struct {
	addr    string
	conn    net.Conn
	writeCh chan wireOutFrame
	done    chan struct{}
	closed  atomic.Bool

	seq    atomic.Uint64
	shards [wirePendingShards]upstreamPendingShard

	watchMu sync.RWMutex
	watches map[uint64]func(payload []byte, closed bool)
}

func dialUpstreamWireConn(addr, user, pass string, timeout time.Duration, tlsCfg *tls.Config) (*upstreamWireConn, error) {
	var conn net.Conn
	var err error
	if tlsCfg != nil {
		d := &net.Dialer{Timeout: timeout}
		conn, err = tls.DialWithDialer(d, "tcp", addr, tlsCfg)
	} else {
		conn, err = net.DialTimeout("tcp", addr, timeout)
	}
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
		_ = tc.SetReadBuffer(wireTCPBufSize)
		_ = tc.SetWriteBuffer(wireTCPBufSize)
	}

	_ = conn.SetDeadline(time.Now().Add(timeout))
	if err := wire.WriteHandshake(conn, user, pass); err != nil {
		_ = conn.Close()
		return nil, err
	}
	status, _, err := wire.ReadHandshakeReply(conn)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if status != wire.StatusOK {
		_ = conn.Close()
		if status == wire.StatusUnauthorized {
			return nil, errUpstreamUnauthorized
		}
		return nil, errors.New("proxy: upstream binary handshake failed")
	}
	_ = conn.SetDeadline(time.Time{})

	uc := &upstreamWireConn{
		addr:    addr,
		conn:    conn,
		writeCh: make(chan wireOutFrame, wireWriteChanCap),
		done:    make(chan struct{}),
		watches: make(map[uint64]func(payload []byte, closed bool)),
	}
	for i := range uc.shards {
		uc.shards[i].pending = make(map[uint64]upstreamPending, 64)
	}
	go uc.writeLoop()
	go uc.readLoop()
	return uc, nil
}

func (uc *upstreamWireConn) writeLoop() {
	bw := bufio.NewWriterSize(uc.conn, wireTCPBufSize)
	for {
		select {
		case <-uc.done:
			return
		case f := <-uc.writeCh:
			if err := wire.WriteFrame(bw, f.reqID, f.status, f.payload); err != nil {
				uc.closeWithErr(err)
				return
			}
			for i := 0; i < 128; i++ {
				select {
				case nf := <-uc.writeCh:
					if err := wire.WriteFrame(bw, nf.reqID, nf.status, nf.payload); err != nil {
						uc.closeWithErr(err)
						return
					}
				default:
					i = 128
				}
			}
			if err := bw.Flush(); err != nil {
				uc.closeWithErr(err)
				return
			}
		}
	}
}

func (uc *upstreamWireConn) readLoop() {
	br := bufio.NewReaderSize(uc.conn, wireTCPBufSize)
	for {
		reqID, status, payload, err := wire.ReadFrame(br)
		if err != nil {
			uc.closeWithErr(err)
			return
		}
		if status == wire.StatusWatchEvent && len(payload) >= 8 {
			wid := binary.LittleEndian.Uint64(payload[:8])
			uc.watchMu.RLock()
			cb := uc.watches[wid]
			uc.watchMu.RUnlock()
			if cb != nil {
				cb(payload, false)
			}
			continue
		}
		sh := &uc.shards[reqID&(wirePendingShards-1)]
		sh.mu.Lock()
		p, ok := sh.pending[reqID]
		if ok {
			delete(sh.pending, reqID)
		}
		sh.mu.Unlock()
		if ok && p.onResp != nil {
			p.onResp(status, payload, nil)
		}
	}
}

func (uc *upstreamWireConn) registerWatch(upWatchID uint64, cb func(payload []byte, closed bool)) {
	uc.watchMu.Lock()
	uc.watches[upWatchID] = cb
	uc.watchMu.Unlock()
}

func (uc *upstreamWireConn) unregisterWatch(upWatchID uint64) {
	uc.watchMu.Lock()
	delete(uc.watches, upWatchID)
	uc.watchMu.Unlock()
}

func (uc *upstreamWireConn) sendAsync(opCode byte, payload []byte, onResp func(byte, []byte, error)) bool {
	if uc.closed.Load() {
		return false
	}
	reqID := uc.seq.Add(1)
	sh := &uc.shards[reqID&(wirePendingShards-1)]
	sh.mu.Lock()
	if uc.closed.Load() {
		sh.mu.Unlock()
		return false
	}
	sh.pending[reqID] = upstreamPending{onResp: onResp}
	sh.mu.Unlock()

	select {
	case uc.writeCh <- wireOutFrame{reqID: reqID, status: opCode, payload: payload}:
		return true
	case <-uc.done:
		sh.mu.Lock()
		delete(sh.pending, reqID)
		sh.mu.Unlock()
		return false
	}
}

func (uc *upstreamWireConn) closeWithErr(err error) {
	if !uc.closed.CompareAndSwap(false, true) {
		return
	}
	close(uc.done)
	_ = uc.conn.Close()

	for i := range uc.shards {
		sh := &uc.shards[i]
		sh.mu.Lock()
		pending := sh.pending
		sh.pending = nil
		sh.mu.Unlock()
		for _, p := range pending {
			if p.onResp != nil {
				p.onResp(wire.StatusError, nil, err)
			}
		}
	}

	uc.watchMu.Lock()
	watches := uc.watches
	uc.watches = nil
	uc.watchMu.Unlock()
	for _, cb := range watches {
		if cb != nil {
			cb(nil, true)
		}
	}
}

func (uc *upstreamWireConn) Close() error {
	uc.closeWithErr(errors.New("proxy: upstream connection closed"))
	return nil
}

type upstreamConnPool struct {
	addr   string
	slots  []atomic.Pointer[upstreamWireConn]
	rr     atomic.Uint64
	dialMu sync.Mutex
}

func newUpstreamConnPool(addr string, poolSize int) *upstreamConnPool {
	if poolSize <= 0 {
		poolSize = wireConnsPerBackend
	}
	return &upstreamConnPool{
		addr:  addr,
		slots: make([]atomic.Pointer[upstreamWireConn], poolSize),
	}
}

func (p *upstreamConnPool) getFast() *upstreamWireConn {
	n := uint64(len(p.slots))
	idx := int(p.rr.Add(1) % n)
	if c := p.slots[idx].Load(); c != nil && !c.closed.Load() {
		return c
	}
	for i := range p.slots {
		if c := p.slots[i].Load(); c != nil && !c.closed.Load() {
			return c
		}
	}
	return nil
}

func (p *upstreamConnPool) getOrDial(user, pass string, timeout time.Duration, tlsCfg *tls.Config) (*upstreamWireConn, error) {
	n := uint64(len(p.slots))
	idx := int(p.rr.Add(1) % n)
	if c := p.slots[idx].Load(); c != nil && !c.closed.Load() {
		return c, nil
	}
	p.dialMu.Lock()
	defer p.dialMu.Unlock()
	if c := p.slots[idx].Load(); c != nil && !c.closed.Load() {
		return c, nil
	}
	c, err := dialUpstreamWireConn(p.addr, user, pass, timeout, tlsCfg)
	if err != nil {
		return nil, err
	}
	p.slots[idx].Store(c)
	return c, nil
}

func (p *upstreamConnPool) isIdle() bool {
	for i := range p.slots {
		if c := p.slots[i].Load(); c != nil && !c.closed.Load() {
			return false
		}
	}
	return true
}

func (p *upstreamConnPool) attachConn(c *upstreamWireConn) {
	for i := range p.slots {
		if cur := p.slots[i].Load(); cur == nil || cur.closed.Load() {
			if p.slots[i].CompareAndSwap(cur, c) {
				return
			}
		}
	}
	// All slots already have live connections; close the extra handshake probe connection cleanly.
	_ = c.Close()
}

func (p *upstreamConnPool) closeAll() {
	for i := range p.slots {
		if c := p.slots[i].Swap(nil); c != nil {
			_ = c.Close()
		}
	}
}

type proxiedWatch struct {
	mu         sync.Mutex
	node       *Node
	uc         *upstreamWireConn
	upWatchID  uint64
	key        string
	prefix     bool
	progress   bool
	lastModRev atomic.Uint64
	closed     atomic.Bool
}

var errUpstreamUnauthorized = errors.New("proxy: upstream binary handshake unauthorized")

type upstreamPoolKey struct {
	addr string
	user string
	pass string
}

type clientSink struct {
	writeCh  chan wireOutFrame
	connDone chan struct{}
	closeFn  func()
	user     string
	pass     string
}

const (
	slowClientWriteTimeout = 2 * time.Second
	maxUpstreamCredPools   = 256
)

// WireProxy is a zero-decode multiplexed KRP1 binary proxy that routes client frames
// to backend Kairo nodes using ClusterTracker's lock-free topology snapshot.
type WireProxy struct {
	tracker          *ClusterTracker
	authMgr          *auth.Manager
	user             string
	pass             string
	dialTimeout      time.Duration
	upstreamPoolSize int
	slowClientTO     time.Duration
	upstreamTLS      *tls.Config

	upMu      sync.RWMutex
	upstreams map[upstreamPoolKey]*upstreamConnPool

	connMu sync.Mutex
	conns  map[net.Conn]struct{}
	quit   chan struct{}
	wg     sync.WaitGroup
}

// NewWireProxy creates a new binary KRP1 proxy backed by tracker.
func NewWireProxy(tracker *ClusterTracker, creds ...string) *WireProxy {
	user := auth.DefaultUsername
	pass := auth.DefaultPassword
	if len(creds) > 0 && creds[0] != "" {
		user = creds[0]
	}
	if len(creds) > 1 && creds[1] != "" {
		pass = creds[1]
	}
	return &WireProxy{
		tracker:          tracker,
		authMgr:          auth.NewStaticManager(user, pass),
		user:             user,
		pass:             pass,
		dialTimeout:      1 * time.Second,
		upstreamPoolSize: wireConnsPerBackend,
		slowClientTO:     slowClientWriteTimeout,
		upstreams:        make(map[upstreamPoolKey]*upstreamConnPool),
		conns:            make(map[net.Conn]struct{}),
		quit:             make(chan struct{}),
	}
}

// SetPoolConfig configures the per-backend upstream connection pool size, dial timeout,
// and slow-client write backpressure timeout.
func (wp *WireProxy) SetPoolConfig(poolSize int, dialTimeout, slowClientTimeout time.Duration) {
	wp.upMu.Lock()
	defer wp.upMu.Unlock()
	if poolSize > 0 {
		wp.upstreamPoolSize = poolSize
	}
	if dialTimeout > 0 {
		wp.dialTimeout = dialTimeout
	}
	if slowClientTimeout > 0 {
		wp.slowClientTO = slowClientTimeout
	}
}

func (wp *WireProxy) evictIdlePoolLocked() bool {
	for k, old := range wp.upstreams {
		if old.isIdle() {
			old.closeAll()
			delete(wp.upstreams, k)
			return true
		}
	}
	return false
}

func (wp *WireProxy) getOrCreatePoolWithConn(addr, user, pass string, uc *upstreamWireConn) *upstreamConnPool {
	key := upstreamPoolKey{addr: addr, user: user, pass: pass}
	wp.upMu.RLock()
	p, ok := wp.upstreams[key]
	wp.upMu.RUnlock()
	if ok {
		if uc != nil {
			p.attachConn(uc)
		}
		return p
	}
	wp.upMu.Lock()
	defer wp.upMu.Unlock()
	if p, ok := wp.upstreams[key]; ok {
		if uc != nil {
			p.attachConn(uc)
		}
		return p
	}
	if len(wp.upstreams) >= maxUpstreamCredPools {
		if !wp.evictIdlePoolLocked() {
			// All pools are actively in use; do not kill live users' pools.
			if uc != nil {
				_ = uc.Close()
			}
			return nil
		}
	}
	p = newUpstreamConnPool(addr, wp.upstreamPoolSize)
	if uc != nil {
		p.attachConn(uc)
	}
	wp.upstreams[key] = p
	return p
}

func (wp *WireProxy) getPool(addr, user, pass string) *upstreamConnPool {
	return wp.getOrCreatePoolWithConn(addr, user, pass, nil)
}

func (wp *WireProxy) evictPool(addr, user, pass string) {
	key := upstreamPoolKey{addr: addr, user: user, pass: pass}
	wp.upMu.Lock()
	if p, ok := wp.upstreams[key]; ok {
		p.closeAll()
		delete(wp.upstreams, key)
	}
	wp.upMu.Unlock()
}

// ServeConn serves a single multiplexed KRP1 binary client connection.
func (wp *WireProxy) ServeConn(conn net.Conn) {
	select {
	case <-wp.quit:
		_ = conn.Close()
		return
	default:
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
		_ = tc.SetReadBuffer(wireTCPBufSize)
		_ = tc.SetWriteBuffer(wireTCPBufSize)
	}

	wp.connMu.Lock()
	select {
	case <-wp.quit:
		wp.connMu.Unlock()
		_ = conn.Close()
		return
	default:
	}
	if len(wp.conns) >= wireMaxClientConns {
		wp.connMu.Unlock()
		_ = conn.Close()
		return
	}
	wp.conns[conn] = struct{}{}
	wp.connMu.Unlock()

	wp.wg.Add(1)
	defer wp.wg.Done()
	defer func() {
		wp.connMu.Lock()
		delete(wp.conns, conn)
		wp.connMu.Unlock()
		_ = conn.Close()
	}()

	wp.serveConn(conn)
}

func (wp *WireProxy) deliverReply(sink *clientSink, f wireOutFrame) {
	select {
	case sink.writeCh <- f:
		return
	case <-sink.connDone:
		return
	default:
	}

	// Bounded backpressure: wait up to slowClientWriteTimeout for the slow client to drain,
	// then disconnect cleanly rather than spawning unbounded goroutines.
	to := wp.slowClientTO
	if to <= 0 {
		to = slowClientWriteTimeout
	}
	timer := time.NewTimer(to)
	defer timer.Stop()
	select {
	case sink.writeCh <- f:
	case <-sink.connDone:
	case <-timer.C:
		if sink.closeFn != nil {
			sink.closeFn()
		}
	}
}

func (wp *WireProxy) pickNode(opCode byte, payload []byte) (*Node, bool) {
	switch opCode {
	case wire.OpGet:
		stale := len(payload) > 0 && (payload[0]&wire.GetFlagStale) != 0
		if stale {
			return wp.tracker.PickForStaleRead(), false
		}
		return wp.tracker.PickForLinearRead(), false
	case wire.OpScanPrefix:
		if _, stale, err := wire.DecodeScanReqWithStale(payload); err == nil && stale {
			return wp.tracker.PickForStaleRead(), false
		}
		return wp.tracker.PickForLinearRead(), false
	case wire.OpRange:
		if len(payload) > 0 && (payload[0]&wire.RangeFlagStale) != 0 {
			return wp.tracker.PickForStaleRead(), false
		}
		return wp.tracker.PickForLinearRead(), false
	case wire.OpPut, wire.OpDelete, wire.OpBatch, wire.OpTxn,
		wire.OpLeaseGrant, wire.OpLeaseKeepAlive, wire.OpLeaseRevoke:
		return wp.tracker.Leader(), true
	default:
		return wp.tracker.Leader(), false
	}
}

func (wp *WireProxy) serveConn(c net.Conn) {
	remoteAddr := ""
	if c.RemoteAddr() != nil {
		remoteAddr = c.RemoteAddr().String()
	}
	if wp.authMgr.IsRateLimited(remoteAddr) {
		return
	}

	br := bufio.NewReaderSize(c, wireTCPBufSize)
	bw := bufio.NewWriterSize(c, wireTCPBufSize)

	_ = c.SetDeadline(time.Now().Add(wireHandshakeTO))
	user, pass, err := wire.ReadHandshake(br)
	if err != nil {
		return
	}

	// Always verify new KRP1 client credentials directly via a fresh upstream handshake BEFORE
	// inserting into wp.upstreams. This guarantees:
	// 1. Revoked/rotated users cannot bypass auth using a previously pooled upstream connection.
	// 2. Bogus/unauthenticated logins never insert pool entries or evict legitimate users' pools.
	authNode := wp.tracker.Leader()
	if authNode == nil {
		authNode = wp.tracker.PickForLinearRead()
	}
	if authNode == nil {
		authNode = wp.tracker.PickForStaleRead()
	}
	authed := false
	if authNode != nil {
		if uc, dialErr := dialUpstreamWireConn(authNode.URL.Host, user, pass, wp.dialTimeout, wp.upstreamTLS); dialErr == nil {
			authed = true
			wp.getOrCreatePoolWithConn(authNode.URL.Host, user, pass, uc)
		} else if errors.Is(dialErr, errUpstreamUnauthorized) {
			wp.evictPool(authNode.URL.Host, user, pass)
			wp.authMgr.RecordAuthFailure(remoteAddr, "proxy-krp1", user)
			_ = wire.WriteHandshakeReply(bw, wire.StatusUnauthorized, 0)
			_ = bw.Flush()
			return
		}
	}
	if !authed {
		if _, ok := wp.authMgr.VerifyUser(user, pass); !ok {
			wp.authMgr.RecordAuthFailure(remoteAddr, "proxy-krp1", user)
			_ = wire.WriteHandshakeReply(bw, wire.StatusUnauthorized, 0)
			_ = bw.Flush()
			return
		}
	}
	leaderID := 0
	if leader := wp.tracker.Leader(); leader != nil {
		leaderID = leader.GetID()
	}
	if err := wire.WriteHandshakeReply(bw, wire.StatusOK, leaderID); err != nil {
		return
	}
	if err := bw.Flush(); err != nil {
		return
	}
	_ = c.SetDeadline(time.Time{})

	writeCh := make(chan wireOutFrame, wireWriteChanCap)
	connDone := make(chan struct{})

	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for {
			select {
			case <-connDone:
				return
			case f := <-writeCh:
				if err := wire.WriteFrame(bw, f.reqID, f.status, f.payload); err != nil {
					_ = c.Close()
					return
				}
				for i := 0; i < 128; i++ {
					select {
					case nf := <-writeCh:
						if err := wire.WriteFrame(bw, nf.reqID, nf.status, nf.payload); err != nil {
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

	var closeOnce sync.Once
	sink := &clientSink{
		writeCh:  writeCh,
		connDone: connDone,
		user:     user,
		pass:     pass,
		closeFn: func() {
			closeOnce.Do(func() {
				_ = c.Close()
			})
		},
	}

	var (
		watchSeq  atomic.Uint64
		watchesMu sync.Mutex
		watches   = make(map[uint64]*proxiedWatch)
	)

	cleanupWatch := func(_ uint64, pw *proxiedWatch) {
		pw.closed.Store(true)
		pw.mu.Lock()
		uc := pw.uc
		node := pw.node
		upID := pw.upWatchID
		pw.uc = nil
		pw.node = nil
		pw.mu.Unlock()
		if uc != nil {
			uc.unregisterWatch(upID)
			_ = uc.sendAsync(wire.OpUnwatch, wire.EncodeWatchID(upID), nil)
		}
		if node != nil {
			node.ActiveWatches.Add(-1)
		}
	}

	for {
		reqID, opCode, payload, err := wire.ReadFrame(br)
		if err != nil {
			break
		}

		if opCode == wire.OpPing {
			wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusOK})
			continue
		}

		if opCode == wire.OpWatch {
			go wp.proxyWatch(sink, reqID, payload, &watchSeq, &watchesMu, watches)
			continue
		}

		if opCode == wire.OpUnwatch {
			cid, decErr := wire.DecodeWatchID(payload)
			if decErr != nil {
				wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusError, payload: []byte(decErr.Error())})
				continue
			}
			watchesMu.Lock()
			pw, ok := watches[cid]
			if ok {
				delete(watches, cid)
			}
			watchesMu.Unlock()
			if ok {
				cleanupWatch(cid, pw)
			}
			wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusOK})
			continue
		}

		node, isMutation := wp.pickNode(opCode, payload)
		if node == nil {
			go wp.forwardWithDialOrFailover(sink, reqID, opCode, payload, nil, isMutation)
			continue
		}

		node.TotalRequests.Add(1)
		pool := wp.getPool(node.URL.Host, sink.user, sink.pass)
		var uc *upstreamWireConn
		if pool != nil {
			uc = pool.getFast()
		}
		if uc == nil {
			go wp.forwardWithDialOrFailover(sink, reqID, opCode, payload, node, isMutation)
			continue
		}

		sent := uc.sendAsync(opCode, payload, func(st byte, respPayload []byte, sendErr error) {
			if sendErr == nil && st != wire.StatusNotLeader {
				wp.deliverReply(sink, wireOutFrame{
					reqID:   reqID,
					status:  st,
					payload: respPayload,
				})
				return
			}
			go wp.retryFailover(sink, reqID, opCode, payload, node.GetID(), respPayload, isMutation)
		})
		if !sent {
			go wp.forwardWithDialOrFailover(sink, reqID, opCode, payload, node, isMutation)
		}
	}

	watchesMu.Lock()
	for cid, pw := range watches {
		delete(watches, cid)
		cleanupWatch(cid, pw)
	}
	watchesMu.Unlock()

	close(connDone)
	writerWG.Wait()
}

func (wp *WireProxy) attachUpstreamWatch(
	sink *clientSink,
	clientWatchID uint64,
	pw *proxiedWatch,
	node *Node,
	uc *upstreamWireConn,
	upWatchID uint64,
	watchesMu *sync.Mutex,
	watches map[uint64]*proxiedWatch,
) {
	uc.registerWatch(upWatchID, func(evPayload []byte, closed bool) {
		if closed {
			if pw.closed.Load() {
				return
			}
			pw.mu.Lock()
			if pw.node == node {
				node.ActiveWatches.Add(-1)
				pw.node = nil
				pw.uc = nil
			}
			pw.mu.Unlock()
			// Transparently fail over to another healthy node using lastModRev instead of dropping the client's watch.
			go wp.failoverWatch(sink, clientWatchID, pw, node.GetID(), watchesMu, watches)
			return
		}
		if wev, decErr := wire.DecodeWatchEvent(evPayload); decErr == nil {
			for {
				cur := pw.lastModRev.Load()
				if wev.ModRevision <= cur || pw.lastModRev.CompareAndSwap(cur, wev.ModRevision) {
					break
				}
			}
		}
		// Rewrite the leading 8-byte watchID from upstream ID to client ID
		rewritten := make([]byte, len(evPayload))
		copy(rewritten, evPayload)
		binary.LittleEndian.PutUint64(rewritten[:8], clientWatchID)
		wp.deliverReply(sink, wireOutFrame{reqID: 0, status: wire.StatusWatchEvent, payload: rewritten})
	})
}

func (wp *WireProxy) failoverWatch(
	sink *clientSink,
	clientWatchID uint64,
	pw *proxiedWatch,
	failedNodeID int,
	watchesMu *sync.Mutex,
	watches map[uint64]*proxiedWatch,
) {
	const maxWatchFailoverAttempts = 5
	for attempt := 0; attempt < maxWatchFailoverAttempts; attempt++ {
		select {
		case <-sink.connDone:
			return
		default:
		}
		if pw.closed.Load() {
			return
		}

		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		wp.tracker.Refresh(ctx)
		cancel()

		node := wp.tracker.PickForWatch()
		if node != nil && node.GetID() == failedNodeID {
			if leader := wp.tracker.Leader(); leader != nil && leader.GetID() != failedNodeID {
				node = leader
			}
		}
		if node == nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}

		pool := wp.getPool(node.URL.Host, sink.user, sink.pass)
		if pool == nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		uc, err := pool.getOrDial(sink.user, sink.pass, wp.dialTimeout, wp.upstreamTLS)
		if err != nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}

		resubPayload := wire.EncodeWatchReq(pw.key, pw.prefix, pw.progress, pw.lastModRev.Load())
		respCh := make(chan struct {
			st      byte
			payload []byte
			err     error
		}, 1)
		if !uc.sendAsync(wire.OpWatch, resubPayload, func(st byte, p []byte, e error) {
			respCh <- struct {
				st      byte
				payload []byte
				err     error
			}{st: st, payload: p, err: e}
		}) {
			time.Sleep(100 * time.Millisecond)
			continue
		}

		select {
		case <-sink.connDone:
			return
		case res := <-respCh:
			if res.err != nil {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			if res.st == wire.StatusCompacted {
				watchesMu.Lock()
				delete(watches, clientWatchID)
				watchesMu.Unlock()
				pw.closed.Store(true)
				errPayload := wire.EncodeWatchEvent(wire.WireWatchEvent{
					WatchID:   clientWatchID,
					EventType: wire.WatchEventError,
					Value:     "requested revision has been compacted",
				})
				wp.deliverReply(sink, wireOutFrame{reqID: 0, status: wire.StatusWatchEvent, payload: errPayload})
				return
			}
			if res.st != wire.StatusOK {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			upWatchID, decErr := wire.DecodeWatchID(res.payload)
			if decErr != nil {
				time.Sleep(100 * time.Millisecond)
				continue
			}

			if pw.closed.Load() {
				_ = uc.sendAsync(wire.OpUnwatch, wire.EncodeWatchID(upWatchID), nil)
				return
			}
			pw.mu.Lock()
			pw.node = node
			pw.uc = uc
			pw.upWatchID = upWatchID
			node.ActiveWatches.Add(1)
			pw.mu.Unlock()

			wp.attachUpstreamWatch(sink, clientWatchID, pw, node, uc, upWatchID, watchesMu, watches)
			return
		}
	}

	// All failover attempts exhausted: notify client and clean up.
	watchesMu.Lock()
	delete(watches, clientWatchID)
	watchesMu.Unlock()
	pw.closed.Store(true)
	errPayload := wire.EncodeWatchEvent(wire.WireWatchEvent{
		WatchID:   clientWatchID,
		EventType: wire.WatchEventError,
		Value:     "upstream watch failed after failover attempts",
	})
	wp.deliverReply(sink, wireOutFrame{reqID: 0, status: wire.StatusWatchEvent, payload: errPayload})
}

func (wp *WireProxy) proxyWatch(
	sink *clientSink,
	reqID uint64,
	payload []byte,
	watchSeq *atomic.Uint64,
	watchesMu *sync.Mutex,
	watches map[uint64]*proxiedWatch,
) {
	wKey, wPrefix, wProgress, wSinceRev, decReqErr := wire.DecodeWatchReq(payload)
	if decReqErr != nil {
		wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusError, payload: []byte(decReqErr.Error())})
		return
	}

	node := wp.tracker.PickForWatch()
	if node == nil {
		wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusNotLeader})
		return
	}
	node.TotalRequests.Add(1)
	pool := wp.getPool(node.URL.Host, sink.user, sink.pass)
	if pool == nil {
		wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusError, payload: []byte("proxy upstream pool capacity reached")})
		return
	}
	uc, err := pool.getOrDial(sink.user, sink.pass, wp.dialTimeout, wp.upstreamTLS)
	if err != nil {
		wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusError, payload: []byte(err.Error())})
		return
	}

	clientWatchID := watchSeq.Add(1)
	respCh := make(chan struct {
		st      byte
		payload []byte
		err     error
	}, 1)

	sent := uc.sendAsync(wire.OpWatch, payload, func(st byte, p []byte, e error) {
		respCh <- struct {
			st      byte
			payload []byte
			err     error
		}{st: st, payload: p, err: e}
	})
	if !sent {
		wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusError, payload: []byte("upstream watch send failed")})
		return
	}

	select {
	case <-sink.connDone:
		return
	case res := <-respCh:
		if res.err != nil {
			wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusError, payload: []byte(res.err.Error())})
			return
		}
		if res.st != wire.StatusOK {
			wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: res.st, payload: res.payload})
			return
		}
		upWatchID, decErr := wire.DecodeWatchID(res.payload)
		if decErr != nil {
			wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusError, payload: []byte(decErr.Error())})
			return
		}

		pw := &proxiedWatch{
			node:      node,
			uc:        uc,
			upWatchID: upWatchID,
			key:       wKey,
			prefix:    wPrefix,
			progress:  wProgress,
		}
		pw.lastModRev.Store(wSinceRev)

		watchesMu.Lock()
		select {
		case <-sink.connDone:
			watchesMu.Unlock()
			_ = uc.sendAsync(wire.OpUnwatch, wire.EncodeWatchID(upWatchID), nil)
			return
		default:
			watches[clientWatchID] = pw
			node.ActiveWatches.Add(1)
		}
		watchesMu.Unlock()

		wp.attachUpstreamWatch(sink, clientWatchID, pw, node, uc, upWatchID, watchesMu, watches)
		wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusOK, payload: wire.EncodeWatchID(clientWatchID)})
	}
}

func (wp *WireProxy) forwardWithDialOrFailover(
	sink *clientSink,
	reqID uint64,
	opCode byte,
	payload []byte,
	node *Node,
	isMutation bool,
) {
	if node == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		wp.tracker.Refresh(ctx)
		cancel()
		node, _ = wp.pickNode(opCode, payload)
		if node == nil {
			wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusNotLeader})
			return
		}
		node.TotalRequests.Add(1)
	}

	pool := wp.getPool(node.URL.Host, sink.user, sink.pass)
	if pool == nil {
		wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusError, payload: []byte("proxy upstream pool capacity reached")})
		return
	}
	uc, err := pool.getOrDial(sink.user, sink.pass, wp.dialTimeout, wp.upstreamTLS)
	if err != nil {
		wp.retryFailover(sink, reqID, opCode, payload, node.GetID(), nil, isMutation)
		return
	}

	sent := uc.sendAsync(opCode, payload, func(st byte, respPayload []byte, sendErr error) {
		if sendErr == nil && st != wire.StatusNotLeader {
			wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: st, payload: respPayload})
			return
		}
		go wp.retryFailover(sink, reqID, opCode, payload, node.GetID(), respPayload, isMutation)
	})
	if !sent {
		wp.retryFailover(sink, reqID, opCode, payload, node.GetID(), nil, isMutation)
	}
}

func (wp *WireProxy) retryFailover(
	sink *clientSink,
	reqID uint64,
	opCode byte,
	payload []byte,
	oldNodeID int,
	redirectPayload []byte,
	isMutation bool,
) {
	select {
	case <-sink.connDone:
		return
	default:
	}

	var target *Node
	// Fast 1-RTT redirect if upstream included MOVED leader info in StatusNotLeader
	if redirID, redirAddr, ok := wire.DecodeRedirect(redirectPayload); ok && redirID > 0 && redirID != oldNodeID {
		for _, n := range wp.tracker.Nodes() {
			if n.GetID() == redirID || (redirAddr != "" && n.URL.Host == redirAddr) {
				target = n
				break
			}
		}
	}

	if target == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		wp.tracker.Refresh(ctx)
		cancel()

		if isMutation {
			target = wp.tracker.Leader()
		} else {
			target, _ = wp.pickNode(opCode, payload)
		}
	}
	if target == nil {
		wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusNotLeader})
		return
	}

	if target.GetID() == oldNodeID && !isMutation {
		if alt := wp.tracker.Leader(); alt != nil && alt.GetID() != oldNodeID {
			target = alt
		}
	}

	target.TotalRequests.Add(1)
	pool := wp.getPool(target.URL.Host, sink.user, sink.pass)
	if pool == nil {
		wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusNotLeader})
		return
	}
	uc, err := pool.getOrDial(sink.user, sink.pass, wp.dialTimeout, wp.upstreamTLS)
	if err != nil {
		wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusNotLeader})
		return
	}

	sent := uc.sendAsync(opCode, payload, func(st byte, respPayload []byte, sendErr error) {
		if sendErr != nil {
			wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusNotLeader})
			return
		}
		wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: st, payload: respPayload})
	})
	if !sent {
		wp.deliverReply(sink, wireOutFrame{reqID: reqID, status: wire.StatusNotLeader})
	}
}

// Close closes all active client and upstream binary connections.
func (wp *WireProxy) Close() error {
	wp.connMu.Lock()
	select {
	case <-wp.quit:
		wp.connMu.Unlock()
		return nil
	default:
		close(wp.quit)
	}
	for c := range wp.conns {
		_ = c.Close()
		delete(wp.conns, c)
	}
	wp.connMu.Unlock()

	wp.upMu.Lock()
	for addr, pool := range wp.upstreams {
		pool.closeAll()
		delete(wp.upstreams, addr)
	}
	wp.upMu.Unlock()

	wp.wg.Wait()
	return nil
}
