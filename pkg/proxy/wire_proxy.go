package proxy

import (
	"bufio"
	"context"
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
)

type wireOutFrame struct {
	reqID   uint64
	status  byte
	payload []byte
}

type upstreamPending struct {
	onResp func(status byte, payload []byte, err error)
}

type upstreamWireConn struct {
	addr    string
	conn    net.Conn
	writeCh chan wireOutFrame
	done    chan struct{}
	closed  atomic.Bool

	seq     atomic.Uint64
	mu      sync.Mutex
	pending map[uint64]upstreamPending
}

func dialUpstreamWireConn(addr, user, pass string, timeout time.Duration) (*upstreamWireConn, error) {
	conn, err := net.DialTimeout("tcp", addr, timeout)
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
		return nil, errors.New("proxy: upstream binary handshake unauthorized")
	}
	_ = conn.SetDeadline(time.Time{})

	uc := &upstreamWireConn{
		addr:    addr,
		conn:    conn,
		writeCh: make(chan wireOutFrame, wireWriteChanCap),
		done:    make(chan struct{}),
		pending: make(map[uint64]upstreamPending, 256),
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
		uc.mu.Lock()
		p, ok := uc.pending[reqID]
		if ok {
			delete(uc.pending, reqID)
		}
		uc.mu.Unlock()
		if ok && p.onResp != nil {
			p.onResp(status, payload, nil)
		}
	}
}

func (uc *upstreamWireConn) sendAsync(opCode byte, payload []byte, onResp func(byte, []byte, error)) bool {
	if uc.closed.Load() {
		return false
	}
	reqID := uc.seq.Add(1)
	uc.mu.Lock()
	if uc.closed.Load() {
		uc.mu.Unlock()
		return false
	}
	uc.pending[reqID] = upstreamPending{onResp: onResp}
	uc.mu.Unlock()

	select {
	case uc.writeCh <- wireOutFrame{reqID: reqID, status: opCode, payload: payload}:
		return true
	case <-uc.done:
		uc.mu.Lock()
		delete(uc.pending, reqID)
		uc.mu.Unlock()
		return false
	}
}

func (uc *upstreamWireConn) closeWithErr(err error) {
	if !uc.closed.CompareAndSwap(false, true) {
		return
	}
	close(uc.done)
	_ = uc.conn.Close()

	uc.mu.Lock()
	pending := uc.pending
	uc.pending = nil
	uc.mu.Unlock()

	for _, p := range pending {
		if p.onResp != nil {
			p.onResp(wire.StatusError, nil, err)
		}
	}
}

func (uc *upstreamWireConn) Close() error {
	uc.closeWithErr(errors.New("proxy: upstream connection closed"))
	return nil
}

type upstreamConnPool struct {
	addr   string
	slots  [wireConnsPerBackend]atomic.Pointer[upstreamWireConn]
	rr     atomic.Uint64
	dialMu sync.Mutex
}

func (p *upstreamConnPool) getFast() *upstreamWireConn {
	idx := int(p.rr.Add(1) % wireConnsPerBackend)
	if c := p.slots[idx].Load(); c != nil && !c.closed.Load() {
		return c
	}
	for i := 0; i < wireConnsPerBackend; i++ {
		if c := p.slots[i].Load(); c != nil && !c.closed.Load() {
			return c
		}
	}
	return nil
}

func (p *upstreamConnPool) getOrDial(user, pass string, timeout time.Duration) (*upstreamWireConn, error) {
	idx := int(p.rr.Add(1) % wireConnsPerBackend)
	if c := p.slots[idx].Load(); c != nil && !c.closed.Load() {
		return c, nil
	}
	p.dialMu.Lock()
	defer p.dialMu.Unlock()
	if c := p.slots[idx].Load(); c != nil && !c.closed.Load() {
		return c, nil
	}
	c, err := dialUpstreamWireConn(p.addr, user, pass, timeout)
	if err != nil {
		return nil, err
	}
	p.slots[idx].Store(c)
	return c, nil
}

func (p *upstreamConnPool) closeAll() {
	for i := 0; i < wireConnsPerBackend; i++ {
		if c := p.slots[i].Swap(nil); c != nil {
			_ = c.Close()
		}
	}
}

// WireProxy is a zero-decode multiplexed KRP1 binary proxy that routes client frames
// to backend Kairo nodes using ClusterTracker's lock-free topology snapshot.
type WireProxy struct {
	tracker     *ClusterTracker
	authMgr     *auth.Manager
	user        string
	pass        string
	dialTimeout time.Duration

	upMu      sync.RWMutex
	upstreams map[string]*upstreamConnPool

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
		tracker:     tracker,
		authMgr:     auth.NewStaticManager(user, pass),
		user:        user,
		pass:        pass,
		dialTimeout: 1 * time.Second,
		upstreams:   make(map[string]*upstreamConnPool),
		conns:       make(map[net.Conn]struct{}),
		quit:        make(chan struct{}),
	}
}

func (wp *WireProxy) getPool(addr string) *upstreamConnPool {
	wp.upMu.RLock()
	p, ok := wp.upstreams[addr]
	wp.upMu.RUnlock()
	if ok {
		return p
	}
	wp.upMu.Lock()
	defer wp.upMu.Unlock()
	if p, ok := wp.upstreams[addr]; ok {
		return p
	}
	p = &upstreamConnPool{addr: addr}
	wp.upstreams[addr] = p
	return p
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

func (wp *WireProxy) deliverReply(writeCh chan wireOutFrame, connDone chan struct{}, f wireOutFrame) {
	select {
	case writeCh <- f:
	case <-connDone:
	default:
		go func() {
			select {
			case writeCh <- f:
			case <-connDone:
			}
		}()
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
		return wp.tracker.PickForLinearRead(), false
	case wire.OpPut, wire.OpDelete:
		return wp.tracker.Leader(), true
	default:
		return wp.tracker.Leader(), false
	}
}

func (wp *WireProxy) serveConn(c net.Conn) {
	br := bufio.NewReaderSize(c, wireTCPBufSize)
	bw := bufio.NewWriterSize(c, wireTCPBufSize)

	user, pass, err := wire.ReadHandshake(br)
	if err != nil {
		return
	}
	if !wp.authMgr.Verify(user, pass) {
		_ = wire.WriteHandshakeReply(bw, wire.StatusUnauthorized, 0)
		_ = bw.Flush()
		return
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

	for {
		reqID, opCode, payload, err := wire.ReadFrame(br)
		if err != nil {
			break
		}

		if opCode == wire.OpPing {
			wp.deliverReply(writeCh, connDone, wireOutFrame{reqID: reqID, status: wire.StatusOK})
			continue
		}

		node, isMutation := wp.pickNode(opCode, payload)
		if node == nil {
			go wp.forwardWithDialOrFailover(writeCh, connDone, reqID, opCode, payload, nil, isMutation)
			continue
		}

		node.TotalRequests.Add(1)
		pool := wp.getPool(node.URL.Host)
		uc := pool.getFast()
		if uc == nil {
			go wp.forwardWithDialOrFailover(writeCh, connDone, reqID, opCode, payload, node, isMutation)
			continue
		}

		sent := uc.sendAsync(opCode, payload, func(st byte, respPayload []byte, sendErr error) {
			if sendErr == nil && st != wire.StatusNotLeader {
				wp.deliverReply(writeCh, connDone, wireOutFrame{
					reqID:   reqID,
					status:  st,
					payload: respPayload,
				})
				return
			}
			go wp.retryFailover(writeCh, connDone, reqID, opCode, payload, node.GetID(), isMutation)
		})
		if !sent {
			go wp.forwardWithDialOrFailover(writeCh, connDone, reqID, opCode, payload, node, isMutation)
		}
	}

	close(connDone)
	writerWG.Wait()
}

func (wp *WireProxy) forwardWithDialOrFailover(
	writeCh chan wireOutFrame,
	connDone chan struct{},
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
			wp.deliverReply(writeCh, connDone, wireOutFrame{reqID: reqID, status: wire.StatusNotLeader})
			return
		}
		node.TotalRequests.Add(1)
	}

	pool := wp.getPool(node.URL.Host)
	uc, err := pool.getOrDial(wp.user, wp.pass, wp.dialTimeout)
	if err != nil {
		wp.retryFailover(writeCh, connDone, reqID, opCode, payload, node.GetID(), isMutation)
		return
	}

	sent := uc.sendAsync(opCode, payload, func(st byte, respPayload []byte, sendErr error) {
		if sendErr == nil && st != wire.StatusNotLeader {
			wp.deliverReply(writeCh, connDone, wireOutFrame{reqID: reqID, status: st, payload: respPayload})
			return
		}
		go wp.retryFailover(writeCh, connDone, reqID, opCode, payload, node.GetID(), isMutation)
	})
	if !sent {
		wp.retryFailover(writeCh, connDone, reqID, opCode, payload, node.GetID(), isMutation)
	}
}

func (wp *WireProxy) retryFailover(
	writeCh chan wireOutFrame,
	connDone chan struct{},
	reqID uint64,
	opCode byte,
	payload []byte,
	oldNodeID int,
	isMutation bool,
) {
	select {
	case <-connDone:
		return
	default:
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	wp.tracker.Refresh(ctx)
	cancel()

	var target *Node
	if isMutation {
		target = wp.tracker.Leader()
	} else {
		target, _ = wp.pickNode(opCode, payload)
	}
	if target == nil {
		wp.deliverReply(writeCh, connDone, wireOutFrame{reqID: reqID, status: wire.StatusNotLeader})
		return
	}

	// Avoid retrying on the exact same failed node if another node isn't available
	if target.GetID() == oldNodeID && !isMutation {
		if alt := wp.tracker.Leader(); alt != nil && alt.GetID() != oldNodeID {
			target = alt
		}
	}

	target.TotalRequests.Add(1)
	pool := wp.getPool(target.URL.Host)
	uc, err := pool.getOrDial(wp.user, wp.pass, wp.dialTimeout)
	if err != nil {
		wp.deliverReply(writeCh, connDone, wireOutFrame{reqID: reqID, status: wire.StatusNotLeader})
		return
	}

	sent := uc.sendAsync(opCode, payload, func(st byte, respPayload []byte, sendErr error) {
		if sendErr != nil {
			wp.deliverReply(writeCh, connDone, wireOutFrame{reqID: reqID, status: wire.StatusNotLeader})
			return
		}
		wp.deliverReply(writeCh, connDone, wireOutFrame{reqID: reqID, status: st, payload: respPayload})
	})
	if !sent {
		wp.deliverReply(writeCh, connDone, wireOutFrame{reqID: reqID, status: wire.StatusNotLeader})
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
