package client

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/wire"
)

const (
	binTCPBufSize       = 256 * 1024
	binWriteChanCap     = 4096
	binConnsPerEndpoint = 4
)

var (
	errNotBinaryServer = errors.New("kairo: endpoint does not speak KRP1 binary protocol")
	errBinUnauthorized = errors.New("kairo: binary handshake unauthorized")
)

var respChanPool = sync.Pool{
	New: func() any {
		return make(chan binRespFrame, 1)
	},
}

type binOutFrame struct {
	reqID   uint64
	opCode  byte
	payload []byte
}

type binRespFrame struct {
	status  byte
	payload []byte
	err     error
}

type binConn struct {
	addr    string
	conn    net.Conn
	writeCh chan binOutFrame
	done    chan struct{}
	closed  atomic.Bool

	seq     atomic.Uint64
	mu      sync.Mutex
	pending map[uint64]chan binRespFrame
}

func dialBinConn(ctx context.Context, addr, user, pass string, timeout time.Duration) (*binConn, error) {
	d := net.Dialer{Timeout: timeout}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
		_ = tc.SetReadBuffer(binTCPBufSize)
		_ = tc.SetWriteBuffer(binTCPBufSize)
	}

	_ = conn.SetDeadline(time.Now().Add(timeout))
	if err := wire.WriteHandshake(conn, user, pass); err != nil {
		_ = conn.Close()
		return nil, err
	}
	status, _, err := wire.ReadHandshakeReply(conn)
	if err != nil {
		_ = conn.Close()
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, errNotBinaryServer
		}
		return nil, err
	}
	if status == wire.StatusUnauthorized {
		_ = conn.Close()
		return nil, errBinUnauthorized
	}
	if status != wire.StatusOK {
		_ = conn.Close()
		return nil, errNotBinaryServer
	}
	_ = conn.SetDeadline(time.Time{})

	bc := &binConn{
		addr:    addr,
		conn:    conn,
		writeCh: make(chan binOutFrame, binWriteChanCap),
		done:    make(chan struct{}),
		pending: make(map[uint64]chan binRespFrame, 256),
	}
	go bc.writeLoop()
	go bc.readLoop()
	return bc, nil
}

func (bc *binConn) writeLoop() {
	bw := bufio.NewWriterSize(bc.conn, binTCPBufSize)
	for {
		select {
		case <-bc.done:
			return
		case f := <-bc.writeCh:
			if err := wire.WriteFrame(bw, f.reqID, f.opCode, f.payload); err != nil {
				bc.closeWithErr(err)
				return
			}
			for i := 0; i < 128; i++ {
				select {
				case nf := <-bc.writeCh:
					if err := wire.WriteFrame(bw, nf.reqID, nf.opCode, nf.payload); err != nil {
						bc.closeWithErr(err)
						return
					}
				default:
					i = 128
				}
			}
			if err := bw.Flush(); err != nil {
				bc.closeWithErr(err)
				return
			}
		}
	}
}

func (bc *binConn) readLoop() {
	br := bufio.NewReaderSize(bc.conn, binTCPBufSize)
	for {
		reqID, status, payload, err := wire.ReadFrame(br)
		if err != nil {
			bc.closeWithErr(err)
			return
		}
		bc.mu.Lock()
		ch, ok := bc.pending[reqID]
		if ok {
			delete(bc.pending, reqID)
		}
		bc.mu.Unlock()
		if ok {
			ch <- binRespFrame{status: status, payload: payload}
		}
	}
}

func (bc *binConn) closeWithErr(err error) {
	if !bc.closed.CompareAndSwap(false, true) {
		return
	}
	close(bc.done)
	_ = bc.conn.Close()

	bc.mu.Lock()
	for id, ch := range bc.pending {
		delete(bc.pending, id)
		ch <- binRespFrame{err: err}
	}
	bc.mu.Unlock()
}

func (bc *binConn) Close() error {
	bc.closeWithErr(ErrClientClosed)
	return nil
}

func (bc *binConn) call(ctx context.Context, opCode byte, payload []byte, timeout time.Duration) (byte, []byte, error) {
	if bc.closed.Load() {
		return 0, nil, ErrClientClosed
	}

	reqID := bc.seq.Add(1)
	ch := respChanPool.Get().(chan binRespFrame)
	// Ensure channel is empty before reuse
	select {
	case <-ch:
	default:
	}

	bc.mu.Lock()
	if bc.closed.Load() {
		bc.mu.Unlock()
		respChanPool.Put(ch)
		return 0, nil, ErrClientClosed
	}
	bc.pending[reqID] = ch
	bc.mu.Unlock()

	select {
	case bc.writeCh <- binOutFrame{reqID: reqID, opCode: opCode, payload: payload}:
	case <-bc.done:
		return 0, nil, ErrClientClosed
	case <-ctx.Done():
		bc.mu.Lock()
		_, stillPending := bc.pending[reqID]
		if stillPending {
			delete(bc.pending, reqID)
		}
		bc.mu.Unlock()
		if stillPending {
			respChanPool.Put(ch)
		}
		return 0, nil, ctx.Err()
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case resp := <-ch:
		respChanPool.Put(ch)
		return resp.status, resp.payload, resp.err
	case <-ctx.Done():
		bc.mu.Lock()
		_, stillPending := bc.pending[reqID]
		if stillPending {
			delete(bc.pending, reqID)
		}
		bc.mu.Unlock()
		if stillPending {
			respChanPool.Put(ch)
		}
		return 0, nil, ctx.Err()
	case <-timer.C:
		bc.mu.Lock()
		_, stillPending := bc.pending[reqID]
		if stillPending {
			delete(bc.pending, reqID)
		}
		bc.mu.Unlock()
		if stillPending {
			respChanPool.Put(ch)
		}
		return 0, nil, fmt.Errorf("kairo binary rpc timed out after %v", timeout)
	}
}

type endpointBinGroup struct {
	addr   string
	slots  [binConnsPerEndpoint]atomic.Pointer[binConn]
	rr     atomic.Uint64
	dialMu sync.Mutex
}

type binaryPool struct {
	mu                sync.Mutex
	endpoints         []string
	groups            []*endpointBinGroup
	user              string
	pass              string
	dialTO            time.Duration
	reqTO             time.Duration
	retryAttempts     int
	retryBackoff      time.Duration
	stats             *clientStats
	allowHTTPFallback bool
	unsupported       atomic.Bool
	idx               atomic.Uint64
	closed            atomic.Bool
}

func newBinaryPool(
	endpoints []string,
	user, pass string,
	dialTO, reqTO time.Duration,
	retryAttempts int,
	retryBackoff time.Duration,
	stats *clientStats,
	allowHTTPFallback bool,
) *binaryPool {
	if retryAttempts <= 0 {
		retryAttempts = 1
	}
	groups := make([]*endpointBinGroup, len(endpoints))
	for i, ep := range endpoints {
		groups[i] = &endpointBinGroup{addr: ep}
	}
	return &binaryPool{
		endpoints:         endpoints,
		groups:            groups,
		user:              user,
		pass:              pass,
		dialTO:            dialTO,
		reqTO:             reqTO,
		retryAttempts:     retryAttempts,
		retryBackoff:      retryBackoff,
		stats:             stats,
		allowHTTPFallback: allowHTTPFallback,
	}
}

func (p *binaryPool) isUnsupported() bool {
	return p.unsupported.Load()
}

func (p *binaryPool) getConn(ctx context.Context, g *endpointBinGroup) (*binConn, int, error) {
	if p.closed.Load() {
		return nil, -1, ErrClientClosed
	}
	slot := int(g.rr.Add(1) % binConnsPerEndpoint)
	if bc := g.slots[slot].Load(); bc != nil && !bc.closed.Load() {
		return bc, slot, nil
	}

	g.dialMu.Lock()
	defer g.dialMu.Unlock()
	if p.closed.Load() {
		return nil, -1, ErrClientClosed
	}
	if bc := g.slots[slot].Load(); bc != nil && !bc.closed.Load() {
		return bc, slot, nil
	}
	bc, err := dialBinConn(ctx, g.addr, p.user, p.pass, p.dialTO)
	if err != nil {
		return nil, -1, err
	}
	g.slots[slot].Store(bc)
	return bc, slot, nil
}

func (p *binaryPool) evict(g *endpointBinGroup, slot int, bc *binConn) {
	if slot >= 0 && slot < binConnsPerEndpoint {
		if g.slots[slot].CompareAndSwap(bc, nil) {
			_ = bc.Close()
		}
	}
}

func (p *binaryPool) do(ctx context.Context, opCode byte, payload []byte) (byte, []byte, error) {
	if p.stats != nil {
		p.stats.totalOperations.Add(1)
	}

	var lastErr error
	n := len(p.groups)
	attempts := p.retryAttempts
	if n > attempts {
		attempts = n
	}
	start := int(p.idx.Load())

	for attempt := 0; attempt < attempts; attempt++ {
		if p.stats != nil {
			p.stats.rawHTTPAttempts.Add(1)
		}
		if err := ctx.Err(); err != nil {
			if p.stats != nil {
				p.stats.finalFailures.Add(1)
			}
			return 0, nil, err
		}

		g := p.groups[(start+attempt)%n]
		bc, slot, err := p.getConn(ctx, g)
		if err != nil {
			if errors.Is(err, errNotBinaryServer) && p.allowHTTPFallback {
				p.unsupported.Store(true)
				// Roll back stats so HTTP fallback records the op cleanly
				if p.stats != nil {
					p.stats.totalOperations.Add(^uint64(0))
					p.stats.rawHTTPAttempts.Add(^uint64(0))
				}
				return 0, nil, errNotBinaryServer
			}
			if errors.Is(err, errBinUnauthorized) {
				if p.stats != nil {
					p.stats.finalFailures.Add(1)
				}
				return 0, nil, fmt.Errorf("kairo: authentication failed: %w", err)
			}
			if errors.Is(err, ErrClientClosed) || ctx.Err() != nil {
				if p.stats != nil {
					p.stats.finalFailures.Add(1)
				}
				return 0, nil, err
			}
			p.idx.Add(1)
			if p.stats != nil {
				p.stats.absorbedFailures.Add(1)
				p.stats.networkDropErrors.Add(1)
			}
			lastErr = err
			if attempt+1 < attempts && p.retryBackoff > 0 && attempt+1 >= n {
				if !sleepCtx(ctx, p.retryBackoff*time.Duration(1<<(attempt+1-n))) {
					if p.stats != nil {
						p.stats.finalFailures.Add(1)
					}
					return 0, nil, ctx.Err()
				}
			}
			continue
		}

		st, resp, err := bc.call(ctx, opCode, payload, p.reqTO)
		if err != nil {
			p.evict(g, slot, bc)
			if ctx.Err() != nil {
				if p.stats != nil {
					p.stats.finalFailures.Add(1)
				}
				return 0, nil, err
			}
			p.idx.Add(1)
			if p.stats != nil {
				p.stats.absorbedFailures.Add(1)
				p.stats.networkDropErrors.Add(1)
			}
			lastErr = err
			if attempt+1 < attempts && p.retryBackoff > 0 && attempt+1 >= n {
				if !sleepCtx(ctx, p.retryBackoff*time.Duration(1<<(attempt+1-n))) {
					if p.stats != nil {
						p.stats.finalFailures.Add(1)
					}
					return 0, nil, ctx.Err()
				}
			}
			continue
		}

		if st == wire.StatusNotLeader && attempt+1 < attempts {
			p.idx.Add(1)
			if p.stats != nil {
				p.stats.absorbedFailures.Add(1)
				p.stats.leaderElectionErrors.Add(1)
			}
			lastErr = ErrNoLeader
			if p.retryBackoff > 0 && attempt+1 >= n {
				if !sleepCtx(ctx, p.retryBackoff*time.Duration(1<<(attempt+1-n))) {
					if p.stats != nil {
						p.stats.finalFailures.Add(1)
					}
					return 0, nil, ctx.Err()
				}
			}
			continue
		}

		if attempt > 0 && p.stats != nil {
			p.stats.retriedOperations.Add(1)
		}
		return st, resp, nil
	}

	if lastErr == nil {
		lastErr = ErrNoLeader
	}
	if p.stats != nil {
		p.stats.finalFailures.Add(1)
	}
	return 0, nil, lastErr
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (p *binaryPool) Close() error {
	if !p.closed.CompareAndSwap(false, true) {
		return nil
	}
	for _, g := range p.groups {
		for i := 0; i < binConnsPerEndpoint; i++ {
			if bc := g.slots[i].Swap(nil); bc != nil {
				_ = bc.Close()
			}
		}
	}
	return nil
}
