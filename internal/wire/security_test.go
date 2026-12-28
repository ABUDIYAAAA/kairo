package wire

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"math/big"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/state"
)

func TestWireOversizedFrameRejectedWithoutOOM(t *testing.T) {
	backend := &fakeKVBackend{data: make(map[string]state.Item)}
	authMgr := auth.NewStaticManager("u", "p")
	srv, err := NewServer("127.0.0.1:0", backend, authMgr)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()

	bw := bufio.NewWriter(conn)
	br := bufio.NewReader(conn)
	_ = WriteHandshake(bw, "u", "p")
	_ = bw.Flush()
	if st, _, err := ReadHandshakeReply(br); err != nil || st != StatusOK {
		t.Fatalf("handshake failed: st=%d err=%v", st, err)
	}

	// Send malicious 4 GB frame header
	var hdr [FrameHeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], 0xFFFFFFFF)
	binary.LittleEndian.PutUint64(hdr[4:12], 1)
	hdr[12] = OpPut
	if _, err := conn.Write(hdr[:]); err != nil {
		t.Fatalf("write: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	var b [1]byte
	if _, err := conn.Read(b[:]); err == nil {
		t.Fatalf("expected server to close connection on oversized frame")
	}
}

func TestWireOversizedBatchRejected(t *testing.T) {
	// Craft OpBatch header claiming 100,000 sub-requests (> MaxBatchSize=1000)
	var fakeBatch [4]byte
	binary.LittleEndian.PutUint32(fakeBatch[:], MaxBatchSize+1)
	if _, err := DecodeBatchReq(fakeBatch[:]); err != ErrBatchTooLarge {
		t.Fatalf("expected ErrBatchTooLarge, got %v", err)
	}
}

func TestWireSlowlorisHandshakeTimesOut(t *testing.T) {
	backend := &fakeKVBackend{data: make(map[string]state.Item)}
	authMgr := auth.NewStaticManager("u", "p")
	srv := NewHandlerServer(backend, authMgr)
	srv.handshakeTO = 150 * time.Millisecond
	defer srv.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	mux := NewMuxListener(ln, srv.ServeConn)
	mux.SetSniffTimeout(150 * time.Millisecond)
	defer mux.Close()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Send only "KRP1" magic and stall forever (slowloris attack)
	if _, err := conn.Write(HandshakeMagic[:]); err != nil {
		t.Fatalf("write magic: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var b [1]byte
	if _, err := conn.Read(b[:]); err == nil {
		t.Fatalf("expected stalled slowloris handshake to be closed by server")
	}
}

func TestWireRBACAndPrefixACL(t *testing.T) {
	backend := &fakeKVBackend{data: map[string]state.Item{
		"app/public": {Value: "ok", Version: 1, ModRevision: 1},
		"secret/key": {Value: "top", Version: 1, ModRevision: 2},
	}}
	authMgr := auth.NewStaticManager("admin", "adminpass")
	if err := authMgr.UpsertUser("reader", "readpass", auth.RoleReadOnly, []string{"app/"}); err != nil {
		t.Fatalf("UpsertUser: %v", err)
	}

	srv, err := NewServer("127.0.0.1:0", backend, authMgr)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	bw := bufio.NewWriter(conn)
	br := bufio.NewReader(conn)
	_ = WriteHandshake(bw, "reader", "readpass")
	_ = bw.Flush()
	if st, _, err := ReadHandshakeReply(br); err != nil || st != StatusOK {
		t.Fatalf("reader handshake failed: st=%d err=%v", st, err)
	}

	// Allowed read under app/
	_ = WriteFrame(bw, 1, OpGet, EncodeGetReq("app/public", true))
	// Denied read under secret/
	_ = WriteFrame(bw, 2, OpGet, EncodeGetReq("secret/key", true))
	// Denied write under app/ (readonly role)
	_ = WriteFrame(bw, 3, OpPut, EncodePutReq("app/public", "hacked", nil))
	_ = bw.Flush()

	results := make(map[uint64]byte)
	for i := 0; i < 3; i++ {
		id, st, _, err := ReadFrame(br)
		if err != nil {
			t.Fatalf("ReadFrame %d: %v", i, err)
		}
		results[id] = st
	}
	if results[1] != StatusOK {
		t.Fatalf("expected allowed read to succeed, got status %d", results[1])
	}
	if results[2] != StatusUnauthorized {
		t.Fatalf("expected out-of-prefix read to be rejected (StatusUnauthorized), got %d", results[2])
	}
	if results[3] != StatusUnauthorized {
		t.Fatalf("expected readonly PUT to be rejected (StatusUnauthorized), got %d", results[3])
	}
}

func TestMuxListenerOverTLS13(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	parsedCert, _ := x509.ParseCertificate(der)
	pool := x509.NewCertPool()
	pool.AddCert(parsedCert)

	srvTLS := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	}
	cliTLS := &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    pool,
		ServerName: "127.0.0.1",
	}

	backend := &fakeKVBackend{data: map[string]state.Item{"k": {Value: "tls-ok", Version: 1}}}
	authMgr := auth.NewStaticManager("u", "p")
	wSrv := NewHandlerServer(backend, authMgr)
	defer wSrv.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mux := NewMuxListenerWithTLS(ln, srvTLS, wSrv.ServeConn)
	httpSrv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("https-ok"))
	})}
	go func() { _ = httpSrv.Serve(mux) }()
	defer httpSrv.Close()

	// 1. KRP1 over TLS 1.3
	conn, err := tls.Dial("tcp", ln.Addr().String(), cliTLS)
	if err != nil {
		t.Fatalf("tls.Dial KRP1: %v", err)
	}
	defer conn.Close()
	bw := bufio.NewWriter(conn)
	br := bufio.NewReader(conn)
	_ = WriteHandshake(bw, "u", "p")
	_ = bw.Flush()
	if st, _, err := ReadHandshakeReply(br); err != nil || st != StatusOK {
		t.Fatalf("TLS KRP1 handshake failed: st=%d err=%v", st, err)
	}
	_ = WriteFrame(bw, 1, OpGet, EncodeGetReq("k", true))
	_ = bw.Flush()
	_, st, payload, err := ReadFrame(br)
	if err != nil || st != StatusOK {
		t.Fatalf("TLS KRP1 GET failed: st=%d err=%v", st, err)
	}
	val, _, _, _ := DecodeItemResp(payload)
	if val != "tls-ok" {
		t.Fatalf("expected tls-ok, got %q", val)
	}

	// 2. HTTPS on the exact same port
	httpCli := &http.Client{Transport: &http.Transport{TLSClientConfig: cliTLS}}
	resp, err := httpCli.Get("https://" + ln.Addr().String() + "/healthz")
	if err != nil {
		t.Fatalf("HTTPS GET: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected HTTPS 200, got %d", resp.StatusCode)
	}
}
