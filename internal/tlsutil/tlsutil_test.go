package tlsutil

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeSelfSignedCert(t *testing.T, certPath, keyPath string, serial int64) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: "kairo-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("MarshalECPrivateKey: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatalf("WriteFile cert: %v", err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatalf("WriteFile key: %v", err)
	}
}

func TestCertReloaderHotRotatesCertificate(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")

	writeSelfSignedCert(t, certPath, keyPath, 1001)

	reloader, err := NewCertReloader(certPath, keyPath)
	if err != nil {
		t.Fatalf("NewCertReloader: %v", err)
	}
	c1, err := reloader.GetCertificate(nil)
	if err != nil || c1 == nil {
		t.Fatalf("GetCertificate initial: (%v, %v)", c1, err)
	}
	x1, _ := x509.ParseCertificate(c1.Certificate[0])
	if x1.SerialNumber.Int64() != 1001 {
		t.Fatalf("expected serial 1001, got %d", x1.SerialNumber.Int64())
	}

	// Rotate certificate on disk and reload.
	writeSelfSignedCert(t, certPath, keyPath, 2002)
	ReloadAll()

	c2, err := reloader.GetCertificate(nil)
	if err != nil || c2 == nil {
		t.Fatalf("GetCertificate rotated: (%v, %v)", c2, err)
	}
	x2, _ := x509.ParseCertificate(c2.Certificate[0])
	if x2.SerialNumber.Int64() != 2002 {
		t.Fatalf("expected rotated serial 2002, got %d", x2.SerialNumber.Int64())
	}
}
