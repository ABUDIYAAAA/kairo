package client

import (
	"bufio"
	"context"
	"crypto/tls"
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
	binPendingShards    = 16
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

var timerPool = sync.Pool{
	New: func() any {
		t := time.NewTimer(time.Hour)
		if !t.Stop() {
			<-t.C
		}
		return t
	},
}

func acquireTimer(d time.Duration) *time.Timer {
	t := timerPool.Get().(*time.Timer)
	t.Reset(d)
	return t
}

func releaseTimer(t *time.Timer) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	timerPool.Put(t)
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

type binPendingShard struct {
	mu      sync.Mutex
	pending map[uint64]chan binRespFrame
	_       [40]byte // cache-line padding
}

type binConn struct {
	addr    string
	conn    net.Conn
	writeCh chan binOutFrame
	done    chan struct{}
	closed  atomic.Bool

	seq    atomic.Uint64
	shards [binPendingShards]binPendingShard

	watchMu sync.RWMutex
	watches map[uint64]chan wire.WireWatchEvent
}

func dialBinConn(ctx context.Context, addr, user, pass string, timeout time.Duration, tlsCfg *tls.Config) (*binConn, error) {
	d := net.Dialer{Timeout: timeout}
	var conn net.Conn
	var err error
	if tlsCfg != nil {
		td := &tls.Dialer{NetDialer: &d, Config: tlsCfg}
		conn, err = td.DialContext(ctx, "tcp", addr)
	} else {
		conn, err = d.DialContext(ctx, "tcp", addr)
	}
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
		watches: make(map[uint64]chan wire.WireWatchEvent),
	}
	for i := range bc.shards {
		bc.shards[i].pending = make(map[uint64]chan binRespFrame, 64)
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
		if status == wire.StatusWatchEvent {
			ev, decErr := wire.DecodeWatchEvent(payload)
			if decErr == nil {
				bc.watchMu.RLock()
				wch := bc.watches[ev.WatchID]
				bc.watchMu.RUnlock()
				if wch != nil {
					select {
					case wch <- ev:
					default:
						// Slow consumer: non-blocking drop avoided by sending error or blocking briefly
						go func(c chan wire.WireWatchEvent, e wire.WireWatchEvent) {
							select {
							case c <- e:
							case <-bc.done:
							}
						}(wch, ev)
					}
				}
			}
			continue
		}
		sh := &bc.shards[reqID&(binPendingShards-1)]
		sh.mu.Lock()
		ch, ok := sh.pending[reqID]
		if ok {
			delete(sh.pending, reqID)
		}
		sh.mu.Unlock()
		if ok {
			ch <- binRespFrame{status: status, payload: payload}
		}
	}
}

func (bc *binConn) registerWatch(watchID uint64) chan wire.WireWatchEvent {
	ch := make(chan wire.WireWatchEvent, 128)
	bc.watchMu.Lock()
	if bc.closed.Load() {
		bc.watchMu.Unlock()
		close(ch)
		return ch
	}
	bc.watches[watchID] = ch
	bc.watchMu.Unlock()
	return ch
}

func (bc *binConn) unregisterWatch(watchID uint64) {
	bc.watchMu.Lock()
	delete(bc.watches, watchID)
	bc.watchMu.Unlock()
}

func (bc *binConn) closeWithErr(err error) {
	if !bc.closed.CompareAndSwap(false, true) {
		return
	}
	close(bc.done)
	_ = bc.conn.Close()

	for i := range bc.shards {
		sh := &bc.shards[i]
		sh.mu.Lock()
		for id, ch := range sh.pending {
			delete(sh.pending, id)
			ch <- binRespFrame{err: err}
		}
		sh.mu.Unlock()
	}

	bc.watchMu.Lock()
	for id, wch := range bc.watches {
		delete(bc.watches, id)
		close(wch)
	}
	bc.watchMu.Unlock()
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
	select {
	case <-ch:
	default:
	}

	sh := &bc.shards[reqID&(binPendingShards-1)]
	sh.mu.Lock()
	if bc.closed.Load() {
		sh.mu.Unlock()
		respChanPool.Put(ch)
		return 0, nil, ErrClientClosed
	}
	sh.pending[reqID] = ch
	sh.mu.Unlock()

	select {
	case bc.writeCh <- binOutFrame{reqID: reqID, opCode: opCode, payload: payload}:
	case <-bc.done:
		sh.mu.Lock()
		_, stillPending := sh.pending[reqID]
		if stillPending {
			delete(sh.pending, reqID)
		}
		sh.mu.Unlock()
		if stillPending {
			respChanPool.Put(ch)
		}
		return 0, nil, ErrClientClosed
	case <-ctx.Done():
		sh.mu.Lock()
		_, stillPending := sh.pending[reqID]
		if stillPending {
			delete(sh.pending, reqID)
		}
		sh.mu.Unlock()
		if stillPending {
			respChanPool.Put(ch)
		}
		return 0, nil, ctx.Err()
	}

	timer := acquireTimer(timeout)
	defer releaseTimer(timer)

	select {
	case resp := <-ch:
		respChanPool.Put(ch)
		return resp.status, resp.payload, resp.err
	case <-ctx.Done():
		sh.mu.Lock()
		_, stillPending := sh.pending[reqID]
		if stillPending {
			delete(sh.pending, reqID)
		}
		sh.mu.Unlock()
		if stillPending {
			respChanPool.Put(ch)
		}
		return 0, nil, ctx.Err()
	case <-timer.C:
		sh.mu.Lock()
		_, stillPending := sh.pending[reqID]
		if stillPending {
			delete(sh.pending, reqID)
		}
		sh.mu.Unlock()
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
	mu                sync.RWMutex
	endpoints         []string
	groups            []*endpointBinGroup
	addrToIdx         map[string]int
	user              string
	pass              string
	dialTO            time.Duration
	reqTO             time.Duration
	retryAttempts     int
	retryBackoff      time.Duration
	stats             *clientStats
	allowHTTPFallback bool
	tlsConfig         *tls.Config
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
	tlsCfg *tls.Config,
) *binaryPool {
	if retryAttempts <= 0 {
		retryAttempts = 1
	}
	groups := make([]*endpointBinGroup, len(endpoints))
	addrToIdx := make(map[string]int, len(endpoints))
	for i, ep := range endpoints {
		groups[i] = &endpointBinGroup{addr: ep}
		addrToIdx[ep] = i
	}
	return &binaryPool{
		endpoints:         endpoints,
		groups:            groups,
		addrToIdx:         addrToIdx,
		user:              user,
		pass:              pass,
		dialTO:            dialTO,
		reqTO:             reqTO,
		retryAttempts:     retryAttempts,
		retryBackoff:      retryBackoff,
		stats:             stats,
		allowHTTPFallback: allowHTTPFallback,
		tlsConfig:         tlsCfg,
	}
}

func (p *binaryPool) isUnsupported() bool {
	return p.unsupported.Load()
}

func (p *binaryPool) getOrAddRedirectGroup(addr string) (*endpointBinGroup, int) {
	if addr == "" {
		return nil, -1
	}
	p.mu.RLock()
	idx, ok := p.addrToIdx[addr]
	var g *endpointBinGroup
	if ok {
		g = p.groups[idx]
	}
	p.mu.RUnlock()
	if ok {
		return g, idx
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if idx, ok := p.addrToIdx[addr]; ok {
		return p.groups[idx], idx
	}
	g = &endpointBinGroup{addr: addr}
	idx = len(p.groups)
	p.groups = append(p.groups, g)
	p.endpoints = append(p.endpoints, addr)
	p.addrToIdx[addr] = idx
	return g, idx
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
	bc, err := dialBinConn(ctx, g.addr, p.user, p.pass, p.dialTO, p.tlsConfig)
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

func (p *binaryPool) openWatch(
	ctx context.Context,
	key string,
	prefix, progress bool,
	sinceRev uint64,
) (uint64, *binConn, chan wire.WireWatchEvent, byte, error) {
	p.mu.RLock()
	groups := p.groups
	p.mu.RUnlock()

	n := len(groups)
	if n == 0 {
		return 0, nil, nil, 0, ErrNoHealthyEndpoints
	}

	reqPayload := wire.EncodeWatchReq(key, prefix, progress, sinceRev)
	start := int(p.idx.Load())
	var lastErr error

	for attempt := 0; attempt < n; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, nil, nil, 0, err
		}
		g := groups[(start+attempt)%n]
		bc, slot, err := p.getConn(ctx, g)
		if err != nil {
			if errors.Is(err, errNotBinaryServer) && p.allowHTTPFallback {
				p.unsupported.Store(true)
				return 0, nil, nil, 0, errNotBinaryServer
			}
			if errors.Is(err, errBinUnauthorized) {
				return 0, nil, nil, wire.StatusUnauthorized, fmt.Errorf("kairo: authentication failed: %w", err)
			}
			lastErr = err
			continue
		}

		st, resp, callErr := bc.call(ctx, wire.OpWatch, reqPayload, p.reqTO)
		if callErr != nil {
			p.evict(g, slot, bc)
			lastErr = callErr
			continue
		}
		if st == wire.StatusOK {
			wid, decErr := wire.DecodeWatchID(resp)
			if decErr != nil {
				return 0, nil, nil, wire.StatusError, decErr
			}
			wch := bc.registerWatch(wid)
			return wid, bc, wch, wire.StatusOK, nil
		}
		if st == wire.StatusCompacted || st == wire.StatusMaxWatchers || st == wire.StatusUnauthorized {
			return 0, nil, nil, st, nil
		}
		if st == wire.StatusError && string(resp) == "watch unsupported" && p.allowHTTPFallback {
			return 0, nil, nil, st, errNotBinaryServer
		}
		lastErr = fmt.Errorf("kairo: binary watch failed (status=%d): %s", st, string(resp))
	}

	if lastErr == nil {
		lastErr = ErrNoHealthyEndpoints
	}
	return 0, nil, nil, wire.StatusError, lastErr
}

func (p *binaryPool) do(ctx context.Context, opCode byte, payload []byte) (byte, []byte, error) {
	if p.stats != nil {
		p.stats.totalOperations.Add(1)
	}

	p.mu.RLock()
	groups := p.groups
	p.mu.RUnlock()

	var lastErr error
	n := len(groups)
	attempts := p.retryAttempts
	if n > attempts {
		attempts = n
	}
	start := int(p.idx.Load())
	var nextOverride *endpointBinGroup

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

		var g *endpointBinGroup
		if nextOverride != nil {
			g = nextOverride
			nextOverride = nil
		} else {
			g = groups[(start+attempt)%n]
		}

		bc, slot, err := p.getConn(ctx, g)
		if err != nil {
			if errors.Is(err, errNotBinaryServer) && p.allowHTTPFallback {
				p.unsupported.Store(true)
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
			if _, redirAddr, ok := wire.DecodeRedirect(resp); ok && redirAddr != "" {
				if rg, rIdx := p.getOrAddRedirectGroup(redirAddr); rg != nil {
					p.idx.Store(uint64(rIdx))
					nextOverride = rg
				}
			} else {
				p.idx.Add(1)
			}
			if p.stats != nil {
				p.stats.absorbedFailures.Add(1)
				p.stats.leaderElectionErrors.Add(1)
			}
			lastErr = ErrNoLeader
			if nextOverride == nil && p.retryBackoff > 0 && attempt+1 >= n {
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
	t := acquireTimer(d)
	defer releaseTimer(t)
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
	p.mu.RLock()
	groups := p.groups
	p.mu.RUnlock()
	for _, g := range groups {
		for i := 0; i < binConnsPerEndpoint; i++ {
			if bc := g.slots[i].Swap(nil); bc != nil {
				_ = bc.Close()
			}
		}
	}
	return nil
}
