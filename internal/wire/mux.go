package wire

import (
	"bytes"
	"io"
	"net"
	"sync"
	"time"
)

type prefixConn struct {
	net.Conn
	r io.Reader
}

func (c *prefixConn) Read(p []byte) (int, error) {
	return c.r.Read(p)
}

// MuxListener multiplexes Kairo's binary KRP1 protocol and HTTP/1.1 on a single TCP port
// by peeking the first 4 bytes of each accepted connection.
// Connections starting with HandshakeMagic ("KRP1") are dispatched to onBinary;
// all other connections are yielded via Accept() for net/http.
type MuxListener struct {
	inner    net.Listener
	onBinary func(net.Conn)

	httpCh    chan net.Conn
	closeOnce sync.Once
	done      chan struct{}
}

// NewMuxListener wraps ln and begins accepting and demultiplexing incoming connections.
func NewMuxListener(ln net.Listener, onBinary func(net.Conn)) *MuxListener {
	m := &MuxListener{
		inner:    ln,
		onBinary: onBinary,
		httpCh:   make(chan net.Conn, 1024),
		done:     make(chan struct{}),
	}
	go m.acceptLoop()
	return m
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
				// Underlying listener closed
				m.closeOnce.Do(func() { close(m.done) })
				return
			}
		}
		go m.sniff(conn)
	}
}

func (m *MuxListener) sniff(conn net.Conn) {
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var magic [4]byte
	n, err := io.ReadFull(conn, magic[:])
	_ = conn.SetReadDeadline(time.Time{})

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
		m.onBinary(pconn)
		return
	}

	select {
	case m.httpCh <- pconn:
	case <-m.done:
		_ = conn.Close()
	}
}

// Accept returns the next non-binary (HTTP) connection.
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
