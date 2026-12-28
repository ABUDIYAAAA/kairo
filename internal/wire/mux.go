package wire

import (
	"bytes"
	"crypto/tls"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultMuxSniffTimeout = 5 * time.Second
	defaultMuxMaxConns     = 10000
)

type prefixConn struct {
	net.Conn
	r io.Reader
}

func (c *prefixConn) Read(p []byte) (int, error) {
	return c.r.Read(p)
}

// MuxListener multiplexes Kairo's binary KRP1 protocol and HTTP/1.1 on a single TCP port
// (optionally over TLS 1.3) by peeking the first 4 bytes of each accepted connection.
// Connections starting with HandshakeMagic ("KRP1") are dispatched to onBinary with the
// handshake read deadline still active (preventing slowloris FD exhaustion);
// all other connections are yielded via Accept() for net/http.
type MuxListener struct {
	inner        net.Listener
	onBinary     func(net.Conn)
	sniffTimeout atomic.Int64
	maxSniffing  int64
	sniffing     atomic.Int64

	httpCh    chan net.Conn
	closeOnce sync.Once
	done      chan struct{}
}

// NewMuxListener wraps ln and begins accepting and demultiplexing incoming connections.
func NewMuxListener(ln net.Listener, onBinary func(net.Conn)) *MuxListener {
	return NewMuxListenerWithTLS(ln, nil, onBinary)
}

// NewMuxListenerWithTLS wraps ln (applying TLS 1.3 if tlsCfg != nil) and multiplexes
// KRP1 binary and HTTPS connections on the same port.
func NewMuxListenerWithTLS(ln net.Listener, tlsCfg *tls.Config, onBinary func(net.Conn)) *MuxListener {
	if tlsCfg != nil {
		ln = tls.NewListener(ln, tlsCfg)
	}
	m := &MuxListener{
		inner:       ln,
		onBinary:    onBinary,
		maxSniffing: defaultMuxMaxConns,
		httpCh:      make(chan net.Conn, 1024),
		done:        make(chan struct{}),
	}
	m.sniffTimeout.Store(int64(defaultMuxSniffTimeout))
	go m.acceptLoop()
	return m
}

// SetSniffTimeout updates the connection magic-sniff read deadline safely.
func (m *MuxListener) SetSniffTimeout(d time.Duration) {
	if d > 0 {
		m.sniffTimeout.Store(int64(d))
	}
}

func (m *MuxListener) acceptLoop() {
	for {
		conn, err := m.inner.Accept()
		if err != nil {
			select {
			case <-m.done:
				return
			default:
				if ne, ok := err.(net.Error); ok && ne.Timeout() {
					continue
				}
				m.closeOnce.Do(func() { close(m.done) })
				return
			}
		}
		if m.sniffing.Add(1) > m.maxSniffing {
			m.sniffing.Add(-1)
			_ = conn.Close()
			continue
		}
		go func(c net.Conn) {
			defer m.sniffing.Add(-1)
			m.sniff(c)
		}(conn)
	}
}

func (m *MuxListener) sniff(conn net.Conn) {
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Duration(m.sniffTimeout.Load())))
	var magic [4]byte
	n, err := io.ReadFull(conn, magic[:])

	if n == 0 && err != nil {
		_ = conn.Close()
		return
	}

	pconn := &prefixConn{
		Conn: conn,
		r:    io.MultiReader(bytes.NewReader(magic[:n]), conn),
	}

	if n == 4 && magic == HandshakeMagic && m.onBinary != nil {
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetReadBuffer(tcpBufSize)
			_ = tc.SetWriteBuffer(tcpBufSize)
		}
		// Keep the handshake read deadline active! wire.Server / WireProxy clears it
		// only after ReadHandshake completes, blocking slowloris stalls after "KRP1".
		m.onBinary(pconn)
		return
	}

	// HTTP connections use http.Server's ReadHeaderTimeout / ReadTimeout.
	_ = conn.SetReadDeadline(time.Time{})

	select {
	case m.httpCh <- pconn:
	case <-m.done:
		_ = conn.Close()
	}
}

// Accept returns the next non-binary (HTTP/HTTPS) connection.
func (m *MuxListener) Accept() (net.Conn, error) {
	select {
	case c := <-m.httpCh:
		return c, nil
	case <-m.done:
		return nil, net.ErrClosed
	}
}

// Close closes the underlying listener and stops accepting connections.
func (m *MuxListener) Close() error {
	var err error
	m.closeOnce.Do(func() {
		close(m.done)
		err = m.inner.Close()
	})
	return err
}

// Addr returns the underlying listener's network address.
func (m *MuxListener) Addr() net.Addr {
	return m.inner.Addr()
}
