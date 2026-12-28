package tlsutil

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const defaultStatIntervalNs = int64(5 * time.Second)

var (
	reloadersMu sync.Mutex
	reloaders   []*CertReloader
)

// ReloadAll forces an immediate certificate reload across all active CertReloaders
// (e.g., invoked on SIGHUP for zero-downtime certificate rotation).
func ReloadAll() {
	reloadersMu.Lock()
	list := append([]*CertReloader(nil), reloaders...)
	reloadersMu.Unlock()
	for _, r := range list {
		if err := r.Reload(); err != nil {
			slog.Warn("tlsutil: certificate reload failed; keeping previous valid certificate",
				slog.String("cert", r.certFile),
				slog.Any("error", err),
			)
		}
	}
}

// CertReloader provides lock-free, zero-downtime TLS/mTLS certificate hot-reload
// via mtime polling (every 5s on handshake) and explicit Reload() / ReloadAll() calls.
type CertReloader struct {
	certFile    string
	keyFile     string
	cert        atomic.Pointer[tls.Certificate]
	lastModNs   atomic.Int64
	lastCheckNs atomic.Int64
	mu          sync.Mutex
}

// NewCertReloader loads the initial keypair and registers it for hot-reload.
func NewCertReloader(certFile, keyFile string) (*CertReloader, error) {
	r := &CertReloader{
		certFile: certFile,
		keyFile:  keyFile,
	}
	if err := r.Reload(); err != nil {
		return nil, err
	}
	reloadersMu.Lock()
	reloaders = append(reloaders, r)
	reloadersMu.Unlock()
	return r, nil
}

func (r *CertReloader) fileModTimeNs() int64 {
	var latest int64
	if st, err := os.Stat(r.certFile); err == nil {
		latest = st.ModTime().UnixNano()
	}
	if st, err := os.Stat(r.keyFile); err == nil {
		if t := st.ModTime().UnixNano(); t > latest {
			latest = t
		}
	}
	return latest
}

// Reload loads the keypair from disk and atomically swaps the active certificate.
// On error, the previously loaded valid certificate remains active.
func (r *CertReloader) Reload() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	c, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		return err
	}
	r.cert.Store(&c)
	r.lastModNs.Store(r.fileModTimeNs())
	r.lastCheckNs.Store(time.Now().UnixNano())
	return nil
}

func (r *CertReloader) maybeReload() {
	now := time.Now().UnixNano()
	prev := r.lastCheckNs.Load()
	if now-prev < defaultStatIntervalNs {
		return
	}
	if !r.lastCheckNs.CompareAndSwap(prev, now) {
		return
	}
	if mod := r.fileModTimeNs(); mod != 0 && mod != r.lastModNs.Load() {
		if err := r.Reload(); err != nil {
			slog.Warn("tlsutil: hot-reload failed; keeping previous certificate",
				slog.String("cert", r.certFile),
				slog.Any("error", err),
			)
		} else {
			slog.Info("tlsutil: hot-reloaded TLS certificate", slog.String("cert", r.certFile))
		}
	}
}

// GetCertificate implements tls.Config.GetCertificate with automatic hot-reload.
func (r *CertReloader) GetCertificate(_ *tls.ClientHelloInfo) (*tls.Certificate, error) {
	r.maybeReload()
	return r.cert.Load(), nil
}

// GetClientCertificate implements tls.Config.GetClientCertificate with automatic hot-reload.
func (r *CertReloader) GetClientCertificate(_ *tls.CertificateRequestInfo) (*tls.Certificate, error) {
	r.maybeReload()
	return r.cert.Load(), nil
}

// BuildServerTLS constructs a hardened TLS 1.3 server configuration from PEM files
// with automatic zero-downtime certificate hot-reload.
// If caFile is provided and requireClientCert is true, mutual TLS (mTLS) is enforced.
func BuildServerTLS(certFile, keyFile, caFile string, requireClientCert bool) (*tls.Config, error) {
	if certFile == "" || keyFile == "" {
		return nil, fmt.Errorf("tlsutil: both cert and key files are required")
	}
	reloader, err := NewCertReloader(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("tlsutil: failed to load server key pair: %w", err)
	}

	cfg := &tls.Config{
		MinVersion:     tls.VersionTLS13,
		GetCertificate: reloader.GetCertificate,
	}

	if caFile != "" {
		caPEM, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("tlsutil: failed to read CA file %q: %w", caFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("tlsutil: failed to parse CA certificates from %q", caFile)
		}
		cfg.ClientCAs = pool
		if requireClientCert {
			cfg.ClientAuth = tls.RequireAndVerifyClientCert
		} else {
			cfg.ClientAuth = tls.VerifyClientCertIfGiven
		}
	} else if requireClientCert {
		return nil, fmt.Errorf("tlsutil: CA file is required when client certificate auth is enabled")
	}

	return cfg, nil
}

// BuildClientTLS constructs a hardened TLS 1.3 client configuration with automatic
// mTLS client certificate hot-reload when certFile+keyFile are provided.
func BuildClientTLS(caFile, certFile, keyFile, serverName string, insecureSkipVerify bool) (*tls.Config, error) {
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS13,
		ServerName:         serverName,
		InsecureSkipVerify: insecureSkipVerify,
	}

	if caFile != "" {
		caPEM, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("tlsutil: failed to read CA file %q: %w", caFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("tlsutil: failed to parse CA certificates from %q", caFile)
		}
		cfg.RootCAs = pool
	}

	if certFile != "" || keyFile != "" {
		if certFile == "" || keyFile == "" {
			return nil, fmt.Errorf("tlsutil: both client cert and key files must be set for mTLS")
		}
		reloader, err := NewCertReloader(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("tlsutil: failed to load client key pair: %w", err)
		}
		cfg.GetClientCertificate = reloader.GetClientCertificate
	}

	return cfg, nil
}
