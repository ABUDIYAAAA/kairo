package wire

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
)

const (
	tcpBufSize   = 256 * 1024
	writeChanCap = 2048
)

type outFrame struct {
	reqID   uint64
	status  byte
	payload []byte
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

// Server serves Kairo's multiplexed, pipelined binary client protocol over TCP.
type Server struct {
	mu       sync.Mutex
	listener net.Listener
	rs       KVBackend
	authMgr  *auth.Manager
	conns    map[net.Conn]struct{}
	quit     chan struct{}
	wg       sync.WaitGroup
}

// NewServer starts a multiplexed binary client TCP server bound to addr.
func NewServer(addr string, rs KVBackend, authMgr *auth.Manager) (*Server, error) {
	if authMgr == nil {
		authMgr = auth.NewStaticManager(auth.DefaultUsername, auth.DefaultPassword)
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("wire: failed to listen on %s: %w", addr, err)
	}
	s := &Server{
		listener: ln,
		rs:       rs,
		authMgr:  authMgr,
		conns:    make(map[net.Conn]struct{}),
		quit:     make(chan struct{}),
	}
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
	return &Server{
		rs:      rs,
		authMgr: authMgr,
		conns:   make(map[net.Conn]struct{}),
		quit:    make(chan struct{}),
	}
}

// ServeConn serves a single binary client connection (e.g. dispatched by MuxListener).
func (s *Server) ServeConn(conn net.Conn) {
	select {
	case <-s.quit:
		_ = conn.Close()
		return
	default:
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
		_ = tc.SetReadBuffer(tcpBufSize)
		_ = tc.SetWriteBuffer(tcpBufSize)
	}
	s.trackConn(conn, true)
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
		s.trackConn(conn, true)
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
	br := bufio.NewReaderSize(c, tcpBufSize)
	bw := bufio.NewWriterSize(c, tcpBufSize)

	// 1. Once-per-connection authentication handshake
	user, pass, err := ReadHandshake(br)
	if err != nil {
		return
	}
	if !s.authMgr.Verify(user, pass) {
		_ = WriteHandshakeReply(bw, StatusUnauthorized, 0)
		_ = bw.Flush()
		return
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

	writeCh := make(chan outFrame, writeChanCap)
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
				if err := WriteFrame(bw, f.reqID, f.status, f.payload); err != nil {
					_ = c.Close()
					return
				}
				// Coalesce queued response frames before flushing TCP socket
				for i := 0; i < 128; i++ {
					select {
					case nf := <-writeCh:
						if err := WriteFrame(bw, nf.reqID, nf.status, nf.payload); err != nil {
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

	var handlerWG sync.WaitGroup
	for {
		reqID, opCode, payload, err := ReadFrame(br)
		if err != nil {
			break
		}

		// Ultra-fast inline path for Ping and zero-RTT Leader Lease GET / stale GET (zero goroutine spawn!)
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
			if stale {
				item, getErr := s.rs.Get(key)
				st, respPayload := encodeItemOrErr(item, getErr)
				select {
				case writeCh <- outFrame{reqID: reqID, status: st, payload: respPayload}:
				case <-connDone:
				}
				continue
			}
			if item, ok, getErr := s.rs.TryFastLinearizableGet(key); ok {
				st, respPayload := encodeItemOrErr(item, getErr)
				select {
				case writeCh <- outFrame{reqID: reqID, status: st, payload: respPayload}:
				case <-connDone:
				}
				continue
			}
		}

		handlerWG.Add(1)
		go func(id uint64, op byte, data []byte) {
			defer handlerWG.Done()
			st, respPayload := s.dispatch(op, data)
			select {
			case writeCh <- outFrame{reqID: id, status: st, payload: respPayload}:
			case <-connDone:
			}
		}(reqID, opCode, payload)
	}

	close(connDone)
	handlerWG.Wait()
	writerWG.Wait()
}

func encodeItemOrErr(item state.Item, err error) (byte, []byte) {
	if err == nil {
		return StatusOK, EncodeItemResp(item.Value, item.Version, item.ModRevision)
	}
	switch {
	case errors.Is(err, state.ErrKeyNotFound):
		return StatusNotFound, nil
	case errors.Is(err, raft.ErrNotLeader):
		return StatusNotLeader, nil
	case errors.Is(err, state.ErrVersionMismatch):
		return StatusVersionMismatch, nil
	case errors.Is(err, state.ErrMemoryLimitExceeded):
		return StatusMemoryLimit, nil
	default:
		return StatusError, []byte(err.Error())
	}
}

func (s *Server) dispatch(opCode byte, data []byte) (byte, []byte) {
	if s.rs == nil {
		return StatusError, []byte("raft server unavailable")
	}
	switch opCode {
	case OpGet:
		key, stale, err := DecodeGetReq(data)
		if err != nil {
			return StatusError, []byte(err.Error())
		}
		var item state.Item
		if stale {
			item, err = s.rs.Get(key)
		} else {
			item, err = s.rs.ExecuteOrForwardLinearizableGet(key)
		}
		return encodeItemOrErr(item, err)

	case OpPut:
		key, val, expVer, err := DecodePutReq(data)
		if err != nil {
			return StatusError, []byte(err.Error())
		}
		item, err := s.rs.ExecuteOrForwardPut(key, val, expVer)
		return encodeItemOrErr(item, err)

	case OpDelete:
		key, err := DecodeDeleteReq(data)
		if err != nil {
			return StatusError, []byte(err.Error())
		}
		item, err := s.rs.ExecuteOrForwardDelete(key)
		return encodeItemOrErr(item, err)

	case OpScanPrefix:
		prefix, err := DecodeScanReq(data)
		if err != nil {
			return StatusError, []byte(err.Error())
		}
		scanner, ok := s.rs.(interface {
			ScanPrefix(prefix string) map[string]state.Item
		})
		if !ok {
			return StatusError, []byte("prefix scan unsupported")
		}
		items := scanner.ScanPrefix(prefix)
		entries := make([]ScanEntry, 0, len(items))
		for k, it := range items {
			entries = append(entries, ScanEntry{
				Key:         k,
				Value:       it.Value,
				Version:     it.Version,
				ModRevision: it.ModRevision,
			})
		}
		return StatusOK, EncodeScanResp(entries)

	default:
		return StatusError, []byte(fmt.Sprintf("unknown opcode %d", opCode))
	}
}

func (s *Server) trackConn(c net.Conn, add bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if add {
		s.conns[c] = struct{}{}
	} else {
		delete(s.conns, c)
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
