package transport

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"net"
	"testing"
	"time"
)

func TestTransportClusterSecretBlocksUnauthenticatedAndForgedRPCs(t *testing.T) {
	port := getFreePort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	handler := &mockRaftHandler{}

	srv, err := NewServerWithOptions(addr, handler, Options{ClusterSecret: "top-secret-raft-key"})
	if err != nil {
		t.Fatalf("NewServerWithOptions: %v", err)
	}
	defer srv.Close()

	// 1. Unauthenticated client (no secret) attempting forged RequestVote(Term: MaxUint64) must fail
	unauthClient := NewClient(300 * time.Millisecond)
	defer unauthClient.Close()
	var voteReply RequestVoteReply
	if err := unauthClient.RequestVote(addr, &RequestVoteArgs{Term: math.MaxUint64, CandidateId: 99}, &voteReply); err == nil {
		t.Fatalf("expected unauthenticated RequestVote to fail")
	}

	// 2. Wrong cluster secret attempting ClientForward PUT must fail
	wrongClient := NewClientWithOptions(300*time.Millisecond, Options{ClusterSecret: "wrong-secret"})
	defer wrongClient.Close()
	var fwdReply ClientForwardReply
	if err := wrongClient.ClientForward(addr, &ClientForwardArgs{Op: "PUT", Key: "pwn", Value: "1"}, &fwdReply); err == nil {
		t.Fatalf("expected wrong cluster secret ClientForward to fail")
	}
	if handler.requestVoteCalls.Load() != 0 {
		t.Fatalf("forged RPC reached Raft handler! calls=%d", handler.requestVoteCalls.Load())
	}

	// 3. Valid cluster secret succeeds
	goodClient := NewClientWithOptions(300*time.Millisecond, Options{ClusterSecret: "top-secret-raft-key"})
	defer goodClient.Close()
	var appReply AppendEntriesReply
	if err := goodClient.AppendEntries(addr, &AppendEntriesArgs{Term: 1, LeaderId: 1}, &appReply); err != nil {
		t.Fatalf("expected authenticated AppendEntries to succeed, got: %v", err)
	}
	if !appReply.Success {
		t.Fatalf("expected Success=true")
	}
}

func TestTransportOversizedFrameRejectedWithoutOOM(t *testing.T) {
	port := getFreePort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	handler := &mockRaftHandler{}

	srv, err := NewServer(addr, handler)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Close()

	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Send malicious header advertising 4 GB payload (0xFFFFFFFF)
	var hdr [frameHeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], 0xFFFFFFFF)
	hdr[4] = msgAppendEntries
	binary.LittleEndian.PutUint64(hdr[5:13], 1)
	if _, err := conn.Write(hdr[:]); err != nil {
		t.Fatalf("write: %v", err)
	}

	// Server must immediately close connection instead of allocating 4 GB
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	var b [1]byte
	if _, err := conn.Read(b[:]); err == nil {
		t.Fatalf("expected server to close connection on oversized frame")
	}
}

func generateTestMTLS(t *testing.T) (serverTLS, validClientTLS, untrustedClientTLS *tls.Config) {
	t.Helper()

	newCA := func() (*x509.Certificate, *ecdsa.PrivateKey, *x509.CertPool) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(1),
			Subject:               pkix.Name{CommonName: "kairo-test-ca"},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(time.Hour),
			IsCA:                  true,
			KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
			BasicConstraintsValid: true,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
		if err != nil {
			t.Fatal(err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		pool := x509.NewCertPool()
		pool.AddCert(cert)
		return cert, key, pool
	}

	signLeaf := func(ca *x509.Certificate, caKey *ecdsa.PrivateKey, cn string) tls.Certificate {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(2),
			Subject:      pkix.Name{CommonName: cn},
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	}

	caCert, caKey, caPool := newCA()
	rogueCA, rogueKey, _ := newCA()

	srvCert := signLeaf(caCert, caKey, "node-1")
	cliCert := signLeaf(caCert, caKey, "node-2")
	rogueCert := signLeaf(rogueCA, rogueKey, "attacker")

	serverTLS = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{srvCert},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	validClientTLS = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cliCert},
		RootCAs:      caPool,
		ServerName:   "127.0.0.1",
	}
	untrustedClientTLS = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{rogueCert},
		RootCAs:      caPool,
		ServerName:   "127.0.0.1",
	}
	return
}

func TestTransportMTLS13(t *testing.T) {
	srvTLS, validTLS, rogueTLS := generateTestMTLS(t)
	port := getFreePort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	handler := &mockRaftHandler{}

	srv, err := NewServerWithOptions(addr, handler, Options{
		ClusterSecret: "mtls-secret",
		TLSConfig:     srvTLS,
	})
	if err != nil {
		t.Fatalf("NewServerWithOptions mTLS: %v", err)
	}
	defer srv.Close()

	// Untrusted client cert must be rejected
	rogueClient := NewClientWithOptions(500*time.Millisecond, Options{
		ClusterSecret: "mtls-secret",
		TLSConfig:     rogueTLS,
	})
	defer rogueClient.Close()
	var reply AppendEntriesReply
	if err := rogueClient.AppendEntries(addr, &AppendEntriesArgs{Term: 1, LeaderId: 2}, &reply); err == nil {
		t.Fatalf("expected untrusted mTLS client to be rejected")
	}

	// Valid mTLS client cert + valid cluster secret succeeds
	goodClient := NewClientWithOptions(500*time.Millisecond, Options{
		ClusterSecret: "mtls-secret",
		TLSConfig:     validTLS,
	})
	defer goodClient.Close()
	if err := goodClient.AppendEntries(addr, &AppendEntriesArgs{Term: 1, LeaderId: 2}, &reply); err != nil {
		t.Fatalf("expected valid mTLS client to succeed, got: %v", err)
	}
	if !reply.Success {
		t.Fatalf("expected Success=true")
	}
}
