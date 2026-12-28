package proxy

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/wire"
)

// Config defines the runtime configuration of Kairo Cluster Proxy.
type Config struct {
	ListenAddr          string
	Endpoints           []string
	PollInterval        time.Duration
	AuthUser            string
	AuthPassword        string
	AuthManager         *auth.Manager
	ServerTLS           *tls.Config
	UpstreamTLS         *tls.Config
	UpstreamPoolSize    int
	UpstreamDialTimeout time.Duration
	SlowClientTimeout   time.Duration
}

// Server is the top-level Kairo proxy instance.
// It multiplexes Kairo's binary KRP1 protocol and HTTP/1.1 on ListenAddr (optionally over TLS 1.3).
type Server struct {
	tracker   *ClusterTracker
	httpSrv   *http.Server
	wireProxy *WireProxy
	serverTLS *tls.Config
	muxLn     *wire.MuxListener
}

// NewServer initializes a new proxy server.
func NewServer(cfg Config) (*Server, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("at least one cluster seed endpoint is required")
	}

	if cfg.UpstreamTLS != nil {
		upstreamTransport.TLSClientConfig = cfg.UpstreamTLS
	}

	tracker, err := NewClusterTracker(cfg.Endpoints, cfg.PollInterval, cfg.AuthUser, cfg.AuthPassword)
	if err != nil {
		return nil, fmt.Errorf("failed to create cluster tracker: %w", err)
	}
	if cfg.UpstreamTLS != nil {
		tracker.httpClient.Transport = upstreamTransport
		tracker.sseClient.Transport = upstreamTransport
	}

	router := NewRouter(tracker, cfg.AuthUser, cfg.AuthPassword)
	if cfg.AuthManager != nil {
		router.authMgr = cfg.AuthManager
	}
	wireProxy := NewWireProxy(tracker, cfg.AuthUser, cfg.AuthPassword)
	if cfg.AuthManager != nil {
		wireProxy.authMgr = cfg.AuthManager
	}
	wireProxy.upstreamTLS = cfg.UpstreamTLS
	wireProxy.SetPoolConfig(cfg.UpstreamPoolSize, cfg.UpstreamDialTimeout, cfg.SlowClientTimeout)

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		MaxHeaderBytes:    1 << 20,
		// Note: We don't set a hard WriteTimeout because /watch endpoints are persistent SSE streams
	}

	return &Server{
		tracker:   tracker,
		httpSrv:   httpSrv,
		wireProxy: wireProxy,
		serverTLS: cfg.ServerTLS,
	}, nil
}

// Start boots discovery and starts listening on the configured address for both
// KRP1 binary TCP connections and HTTP/1.1 traffic on the same port.
func (s *Server) Start() error {
	s.tracker.Start()
	ln, err := net.Listen("tcp", s.httpSrv.Addr)
	if err != nil {
		return err
	}
	s.muxLn = wire.NewMuxListenerWithTLS(ln, s.serverTLS, s.wireProxy.ServeConn)
	return s.httpSrv.Serve(s.muxLn)
}

// Close gracefully shuts down the HTTP server, binary wire proxy, and cluster tracker.
func (s *Server) Close(ctx context.Context) error {
	s.tracker.Close()
	if s.wireProxy != nil {
		_ = s.wireProxy.Close()
	}
	return s.httpSrv.Shutdown(ctx)
}
