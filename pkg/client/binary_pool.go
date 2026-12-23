package client

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/wire"
)

const (
	binTCPBufSize   = 256 * 1024
	binWriteChanCap = 2048
)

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

func dialBinConn(addr, user, pass string, timeout time.Duration) (*binConn, error) {
	conn, err := net.DialTimeout("tcp", addr, timeout)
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
		return nil, err
	}
	if status != wire.StatusOK {
		_ = conn.Close()
		return nil, errors.New("kairo: binary handshake unauthorized")
	}
	_ = conn.SetDeadline(time.Time{})

	bc := &binConn{
		addr:    addr,
		conn:    conn,
		writeCh: make(chan binOutFrame, binWriteChanCap),
		done:    make(chan struct{}),
		pending: make(map[uint64]chan binRespFrame),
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
		return 0, nil, errors.New("binary connection closed")
	}

	reqID := bc.seq.Add(1)
	ch := make(chan binRespFrame, 1)

	bc.mu.Lock()
	if bc.closed.Load() {
		bc.mu.Unlock()
		return 0, nil, errors.New("binary connection closed")
	}
	bc.pending[reqID] = ch
	bc.mu.Unlock()

	select {
	case bc.writeCh <- binOutFrame{reqID: reqID, opCode: opCode, payload: payload}:
	case <-bc.done:
		return 0, nil, errors.New("binary connection closed")
	case <-ctx.Done():
		bc.mu.Lock()
		delete(bc.pending, reqID)
		bc.mu.Unlock()
		return 0, nil, ctx.Err()
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case resp := <-ch:
		return resp.status, resp.payload, resp.err
	case <-ctx.Done():
		bc.mu.Lock()
		delete(bc.pending, reqID)
		bc.mu.Unlock()
		return 0, nil, ctx.Err()
	case <-timer.C:
		bc.mu.Lock()
		delete(bc.pending, reqID)
		bc.mu.Unlock()
		return 0, nil, fmt.Errorf("kairo binary rpc timed out after %v", timeout)
	}
}

type binaryPool struct {
	mu        sync.Mutex
	endpoints []string
	user      string
	pass      string
	dialTO    time.Duration
	reqTO     time.Duration
	conns     map[string]*binConn
	idx       atomic.Uint64
	closed    bool
}

func newBinaryPool(endpoints []string, user, pass string, dialTO, reqTO time.Duration) *binaryPool {
	return &binaryPool{
		endpoints: endpoints,
		user:      user,
		pass:      pass,
		dialTO:    dialTO,
		reqTO:     reqTO,
		conns:     make(map[string]*binConn, len(endpoints)),
	}
}

func (p *binaryPool) getConn(addr string) (*binConn, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, ErrClientClosed
	}
	if bc, ok := p.conns[addr]; ok && !bc.closed.Load() {
		p.mu.Unlock()
		return bc, nil
	}
	p.mu.Unlock()

	bc, err := dialBinConn(addr, p.user, p.pass, p.dialTO)
	if err != nil {
		return nil, err
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		_ = bc.Close()
		return nil, ErrClientClosed
	}
	if existing, ok := p.conns[addr]; ok && !existing.closed.Load() {
		_ = bc.Close()
		return existing, nil
	}
	p.conns[addr] = bc
	return bc, nil
}

func (p *binaryPool) evict(addr string, bc *binConn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cur, ok := p.conns[addr]; ok && cur == bc {
		delete(p.conns, addr)
		_ = bc.Close()
	}
}

func (p *binaryPool) do(ctx context.Context, opCode byte, payload []byte) (byte, []byte, error) {
	var lastErr error
	n := len(p.endpoints)
	start := int(p.idx.Load()) % n

	for attempt := 0; attempt < n; attempt++ {
		addr := p.endpoints[(start+attempt)%n]
		bc, err := p.getConn(addr)
		if err != nil {
			lastErr = err
			continue
		}
		st, resp, err := bc.call(ctx, opCode, payload, p.reqTO)
		if err != nil {
			p.evict(addr, bc)
			lastErr = err
			continue
		}
		if st == wire.StatusNotLeader && n > 1 {
			p.idx.Add(1)
			lastErr = ErrNoLeader
			continue
		}
		return st, resp, nil
	}
	if lastErr == nil {
		lastErr = ErrNoLeader
	}
	return 0, nil, lastErr
}

func (p *binaryPool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for addr, bc := range p.conns {
		_ = bc.Close()
		delete(p.conns, addr)
	}
	return nil
}
