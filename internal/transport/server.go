package transport

import (
	"bufio"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	tcpBufferSize       = 256 * 1024
	writeChanCap        = 1024
	defaultMaxConns     = 4096
	maxInflightPerConn  = 1024
	handshakeTimeout    = 5 * time.Second
	snapshotRPCTimeout  = 30 * time.Second
)

// Options configures authentication, mTLS, and DoS limits for Raft peer transport.
type Options struct {
	ClusterSecret string
	TLSConfig     *tls.Config
	MaxConns      int
}

type outFrame struct {
	msgType byte
	reqID   uint64
	payload []byte
}

type respFrame struct {
	payload []byte
	err     error
	appErr  bool // true if server returned a valid framed application error (connection still healthy)
}

// Server handles incoming multiplexed binary Raft RPCs over persistent TCP connections.
type Server struct {
	mu            sync.Mutex
	listener      net.Listener
	handler       RaftHandler
	clusterSecret string
	maxConns      int
	conns         map[net.Conn]struct{}
	quit          chan struct{}
	wg            sync.WaitGroup
}

// NewServer starts a multiplexed binary TCP RPC server bound to addr for the given Raft handler.
func NewServer(addr string, handler RaftHandler) (*Server, error) {
	return NewServerWithOptions(addr, handler, Options{})
}

// NewServerWithOptions starts a hardened Raft RPC server with optional cluster-secret auth and mTLS 1.3.
func NewServerWithOptions(addr string, handler RaftHandler, opts Options) (*Server, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("failed to listen on %s: %w", addr, err)
	}
	if opts.TLSConfig != nil {
		listener = tls.NewListener(listener, opts.TLSConfig)
	}
	maxConns := opts.MaxConns
	if maxConns <= 0 {
		maxConns = defaultMaxConns
	}

	s := &Server{
		listener:      listener,
		handler:       handler,
		clusterSecret: opts.ClusterSecret,
		maxConns:      maxConns,
		conns:         make(map[net.Conn]struct{}),
		quit:          make(chan struct{}),
	}

	s.wg.Add(1)
	go s.serve()

	return s, nil
}

func tuneTCPConn(c net.Conn) {
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
		_ = tc.SetReadBuffer(tcpBufferSize)
		_ = tc.SetWriteBuffer(tcpBufferSize)
	}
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

		tuneTCPConn(conn)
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
	// Enforce TLS handshake + KRT1 cluster-secret challenge-response under a strict timeout
	if s.clusterSecret != "" {
		_ = c.SetDeadline(time.Now().Add(handshakeTimeout))
		if err := performServerPeerHandshake(c, s.clusterSecret); err != nil {
			return
		}
		_ = c.SetDeadline(time.Time{})
	}

	br := bufio.NewReaderSize(c, tcpBufferSize)
	bw := bufio.NewWriterSize(c, tcpBufferSize)
	writeCh := make(chan outFrame, writeChanCap)
	connDone := make(chan struct{})
	sem := make(chan struct{}, maxInflightPerConn)

	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for {
			select {
			case <-connDone:
				return
			case f, ok := <-writeCh:
				if !ok {
					return
				}
				if err := writeFrame(bw, f.msgType, f.reqID, f.payload); err != nil {
					_ = c.Close()
					return
				}
				// Drain queued response frames before flushing TCP socket
				for i := 0; i < 64; i++ {
					select {
					case nf, ok := <-writeCh:
						if !ok {
							_ = bw.Flush()
							return
						}
						if err := writeFrame(bw, nf.msgType, nf.reqID, nf.payload); err != nil {
							_ = c.Close()
							return
						}
					default:
						i = 64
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
readLoop:
	for {
		msgType, reqID, payload, err := readFrame(br)
		if err != nil {
			break
		}

		select {
		case sem <- struct{}{}:
		case <-connDone:
			break readLoop
		}

		handlerWG.Add(1)
		go func(mType byte, id uint64, data []byte) {
			defer func() {
				<-sem
				handlerWG.Done()
			}()
			respType, respPayload := s.dispatch(mType, data)
			select {
			case writeCh <- outFrame{msgType: respType, reqID: id, payload: respPayload}:
			case <-connDone:
			}
		}(msgType, reqID, payload)
	}

	close(connDone)
	handlerWG.Wait()
	writerWG.Wait()
}

func (s *Server) dispatch(msgType byte, data []byte) (byte, []byte) {
	switch msgType {
	case msgAppendEntries:
		var args AppendEntriesArgs
		if err := decodeAppendEntriesArgs(data, &args); err != nil {
			return msgType | msgErrorFlag, []byte(err.Error())
		}
		var reply AppendEntriesReply
		if err := s.handler.AppendEntries(&args, &reply); err != nil {
			return msgType | msgErrorFlag, []byte(err.Error())
		}
		return msgType, encodeAppendEntriesReply(&reply)

	case msgRequestVote:
		var args RequestVoteArgs
		if err := decodeRequestVoteArgs(data, &args); err != nil {
			return msgType | msgErrorFlag, []byte(err.Error())
		}
		var reply RequestVoteReply
		if err := s.handler.RequestVote(&args, &reply); err != nil {
			return msgType | msgErrorFlag, []byte(err.Error())
		}
		return msgType, encodeRequestVoteReply(&reply)

	case msgInstallSnapshot:
		var args InstallSnapshotArgs
		if err := decodeInstallSnapshotArgs(data, &args); err != nil {
			return msgType | msgErrorFlag, []byte(err.Error())
		}
		var reply InstallSnapshotReply
		if err := s.handler.InstallSnapshot(&args, &reply); err != nil {
			return msgType | msgErrorFlag, []byte(err.Error())
		}
		return msgType, encodeInstallSnapshotReply(&reply)

	case msgClientForward:
		var args ClientForwardArgs
		if err := decodeClientForwardArgs(data, &args); err != nil {
			return msgType | msgErrorFlag, []byte(err.Error())
		}
		var reply ClientForwardReply
		if err := s.handler.ClientForward(&args, &reply); err != nil {
			return msgType | msgErrorFlag, []byte(err.Error())
		}
		return msgType, encodeClientForwardReply(&reply)

	default:
		return msgType | msgErrorFlag, []byte(fmt.Sprintf("unknown msg type: %d", msgType))
	}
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
	s.conns[c] = struct{}{}
	return true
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

// Close gracefully stops the RPC server and closes all active client connections.
func (s *Server) Close() error {
	s.mu.Lock()
	select {
	case <-s.quit:
		s.mu.Unlock()
		return nil
	default:
		close(s.quit)
	}

	err := s.listener.Close()
	for c := range s.conns {
		_ = c.Close()
		delete(s.conns, c)
	}
	s.mu.Unlock()

	s.wg.Wait()
	return err
}

// peerConn is a multiplexed, pipelined bidirectional binary TCP connection to a single peer.
type peerConn struct {
	addr    string
	conn    net.Conn
	writeCh chan outFrame
	done    chan struct{}
	closed  atomic.Bool

	seq     atomic.Uint64
	mu      sync.Mutex
	pending map[uint64]chan respFrame
}

func dialPeerConn(addr string, timeout time.Duration, clusterSecret string, tlsCfg *tls.Config) (*peerConn, error) {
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
	tuneTCPConn(conn)

	if clusterSecret != "" {
		_ = conn.SetDeadline(time.Now().Add(handshakeTimeout))
		if err := performClientPeerHandshake(conn, clusterSecret); err != nil {
			_ = conn.Close()
			return nil, err
		}
		_ = conn.SetDeadline(time.Time{})
	}

	pc := &peerConn{
		addr:    addr,
		conn:    conn,
		writeCh: make(chan outFrame, writeChanCap),
		done:    make(chan struct{}),
		pending: make(map[uint64]chan respFrame),
	}
	go pc.writeLoop()
	go pc.readLoop()
	return pc, nil
}

func (pc *peerConn) writeLoop() {
	bw := bufio.NewWriterSize(pc.conn, tcpBufferSize)
	for {
		select {
		case <-pc.done:
			return
		case f := <-pc.writeCh:
			if err := writeFrame(bw, f.msgType, f.reqID, f.payload); err != nil {
				pc.closeWithError(err)
				return
			}
			// Batch-drain queued outbound requests before flushing
			for i := 0; i < 64; i++ {
				select {
				case nf := <-pc.writeCh:
					if err := writeFrame(bw, nf.msgType, nf.reqID, nf.payload); err != nil {
						pc.closeWithError(err)
						return
					}
				default:
					i = 64
				}
			}
			if err := bw.Flush(); err != nil {
				pc.closeWithError(err)
				return
			}
		}
	}
}

func (pc *peerConn) readLoop() {
	br := bufio.NewReaderSize(pc.conn, tcpBufferSize)
	for {
		msgType, reqID, payload, err := readFrame(br)
		if err != nil {
			pc.closeWithError(err)
			return
		}

		pc.mu.Lock()
		ch, ok := pc.pending[reqID]
		if ok {
			delete(pc.pending, reqID)
		}
		pc.mu.Unlock()

		if ok {
			if msgType&msgErrorFlag != 0 {
				ch <- respFrame{err: errors.New(string(payload)), appErr: true}
			} else {
				ch <- respFrame{payload: payload}
			}
		}
	}
}

func (pc *peerConn) closeWithError(err error) {
	if !pc.closed.CompareAndSwap(false, true) {
		return
	}
	close(pc.done)
	_ = pc.conn.Close()

	pc.mu.Lock()
	for id, ch := range pc.pending {
		delete(pc.pending, id)
		ch <- respFrame{err: err}
	}
	pc.mu.Unlock()
}

func (pc *peerConn) Close() error {
	pc.closeWithError(errors.New("transport connection closed"))
	return nil
}

var timerPool = sync.Pool{
	New: func() any {
		t := time.NewTimer(time.Hour)
		if !t.Stop() {
			select {
			case <-t.C:
			default:
			}
		}
		return t
	},
}

func (pc *peerConn) enqueue(msgType byte, payload []byte) (uint64, chan respFrame, error) {
	if pc.closed.Load() {
		return 0, nil, errors.New("connection closed")
	}

	reqID := pc.seq.Add(1)
	ch := make(chan respFrame, 1)

	pc.mu.Lock()
	if pc.closed.Load() {
		pc.mu.Unlock()
		return 0, nil, errors.New("connection closed")
	}
	pc.pending[reqID] = ch
	pc.mu.Unlock()

	select {
	case pc.writeCh <- outFrame{msgType: msgType, reqID: reqID, payload: payload}:
		return reqID, ch, nil
	case <-pc.done:
		pc.mu.Lock()
		delete(pc.pending, reqID)
		pc.mu.Unlock()
		return 0, nil, errors.New("connection closed")
	}
}

func (pc *peerConn) waitResp(reqID uint64, ch chan respFrame, timeout time.Duration) ([]byte, bool, error) {
	t := timerPool.Get().(*time.Timer)
	t.Reset(timeout)
	defer func() {
		if !t.Stop() {
			select {
			case <-t.C:
			default:
			}
		}
		timerPool.Put(t)
	}()

	select {
	case resp := <-ch:
		return resp.payload, resp.appErr, resp.err
	case <-t.C:
		pc.mu.Lock()
		delete(pc.pending, reqID)
		pc.mu.Unlock()
		return nil, false, fmt.Errorf("rpc timed out after %v", timeout)
	}
}

func (pc *peerConn) call(msgType byte, payload []byte, timeout time.Duration) ([]byte, bool, error) {
	reqID, ch, err := pc.enqueue(msgType, payload)
	if err != nil {
		return nil, false, err
	}
	return pc.waitResp(reqID, ch, timeout)
}

// Client provides pooled, multiplexed, pipelined binary TCP connections with automatic reconnection
// to peer Raft nodes, using separate lanes for Raft consensus vs ClientForward traffic.
type Client struct {
	mu            sync.Mutex
	timeout       time.Duration
	clusterSecret string
	tlsConfig     *tls.Config
	clients       map[string]*peerConn // Raft consensus lane
	fwdClients    map[string]*peerConn // ClientForward lane (prevents HOL blocking)
	closed        bool
}

// NewClient creates a new pooled binary transport client.
func NewClient(timeout time.Duration) *Client {
	return NewClientWithOptions(timeout, Options{})
}

// NewClientWithOptions creates a hardened Raft peer client with optional cluster-secret auth and mTLS 1.3.
func NewClientWithOptions(timeout time.Duration, opts Options) *Client {
	return &Client{
		timeout:       timeout,
		clusterSecret: opts.ClusterSecret,
		tlsConfig:     opts.TLSConfig,
		clients:       make(map[string]*peerConn),
		fwdClients:    make(map[string]*peerConn),
	}
}

// RequestVote sends a RequestVote RPC to the peer at addr.
func (c *Client) RequestVote(addr string, args *RequestVoteArgs, reply *RequestVoteReply) error {
	resp, err := c.call(addr, false, msgRequestVote, encodeRequestVoteArgs(args))
	if err != nil {
		return err
	}
	return decodeRequestVoteReply(resp, reply)
}

// AppendEntriesAsyncResult holds the outcome of an ordered pipelined AppendEntries RPC.
type AppendEntriesAsyncResult struct {
	Reply AppendEntriesReply
	Err   error
}

// EnqueueAppendEntries synchronously writes an AppendEntries frame onto the peer's single TCP
// write queue in strict FIFO order, then awaits the reply asynchronously on the returned channel.
// This preserves pipelined throughput while completely eliminating out-of-order TCP frame races.
func (c *Client) EnqueueAppendEntries(addr string, args *AppendEntriesArgs) (<-chan AppendEntriesAsyncResult, error) {
	pc, err := c.getOrCreateClient(addr, false)
	if err != nil {
		return nil, err
	}
	reqID, ch, err := pc.enqueue(msgAppendEntries, encodeAppendEntriesArgs(args))
	if err != nil {
		c.removeClient(addr, false, pc)
		return nil, err
	}

	resCh := make(chan AppendEntriesAsyncResult, 1)
	go func() {
		resp, isAppErr, waitErr := pc.waitResp(reqID, ch, c.timeout)
		if waitErr != nil {
			if !isAppErr {
				c.removeClient(addr, false, pc)
			}
			resCh <- AppendEntriesAsyncResult{Err: waitErr}
			return
		}
		var reply AppendEntriesReply
		if decErr := decodeAppendEntriesReply(resp, &reply); decErr != nil {
			resCh <- AppendEntriesAsyncResult{Err: decErr}
			return
		}
		resCh <- AppendEntriesAsyncResult{Reply: reply}
	}()
	return resCh, nil
}

// AppendEntries sends an AppendEntries RPC to the peer at addr.
func (c *Client) AppendEntries(addr string, args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	resp, err := c.call(addr, false, msgAppendEntries, encodeAppendEntriesArgs(args))
	if err != nil {
		return err
	}
	return decodeAppendEntriesReply(resp, reply)
}

// InstallSnapshot sends an InstallSnapshot RPC (chunk or full snapshot) to the peer at addr
// using a dedicated 30s per-chunk timeout rather than the short heartbeat timeout.
func (c *Client) InstallSnapshot(addr string, args *InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	to := c.timeout
	if to < snapshotRPCTimeout {
		to = snapshotRPCTimeout
	}
	resp, err := c.callWithTimeout(addr, false, msgInstallSnapshot, encodeInstallSnapshotArgs(args), to)
	if err != nil {
		return err
	}
	return decodeInstallSnapshotReply(resp, reply)
}

// ClientForward transparently proxies a client operation to the cluster leader at addr
// over a dedicated non-consensus lane.
func (c *Client) ClientForward(addr string, args *ClientForwardArgs, reply *ClientForwardReply) error {
	resp, err := c.call(addr, true, msgClientForward, encodeClientForwardArgs(args))
	if err != nil {
		return err
	}
	return decodeClientForwardReply(resp, reply)
}

func (c *Client) getOrCreateClient(addr string, isForward bool) (*peerConn, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, errors.New("transport client is closed")
	}

	pool := c.clients
	if isForward {
		pool = c.fwdClients
	}

	if pc, ok := pool[addr]; ok {
		if !pc.closed.Load() {
			c.mu.Unlock()
			return pc, nil
		}
		delete(pool, addr)
	}
	c.mu.Unlock()

	pc, err := dialPeerConn(addr, c.timeout, c.clusterSecret, c.tlsConfig)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		_ = pc.Close()
		return nil, errors.New("transport client is closed")
	}

	if existing, ok := pool[addr]; ok && !existing.closed.Load() {
		_ = pc.Close()
		return existing, nil
	}

	pool[addr] = pc
	return pc, nil
}

func (c *Client) removeClient(addr string, isForward bool, failed *peerConn) {
	c.mu.Lock()
	defer c.mu.Unlock()

	pool := c.clients
	if isForward {
		pool = c.fwdClients
	}

	if current, ok := pool[addr]; ok && current == failed {
		delete(pool, addr)
		_ = failed.Close()
	}
}

func (c *Client) call(addr string, isForward bool, msgType byte, payload []byte) ([]byte, error) {
	return c.callWithTimeout(addr, isForward, msgType, payload, c.timeout)
}

func (c *Client) callWithTimeout(addr string, isForward bool, msgType byte, payload []byte, timeout time.Duration) ([]byte, error) {
	pc, err := c.getOrCreateClient(addr, isForward)
	if err != nil {
		return nil, err
	}

	resp, isAppErr, err := pc.call(msgType, payload, timeout)
	if err != nil {
		if !isAppErr {
			c.removeClient(addr, isForward, pc)
		}
		return nil, err
	}
	return resp, nil
}

// Close closes all pooled connections.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.closed = true
	for addr, pc := range c.clients {
		_ = pc.Close()
		delete(c.clients, addr)
	}
	for addr, pc := range c.fwdClients {
		_ = pc.Close()
		delete(c.fwdClients, addr)
	}
	return nil
}
