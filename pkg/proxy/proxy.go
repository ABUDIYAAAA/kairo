package proxy

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"
)

// Config defines the runtime configuration of Kairo Cluster Proxy.
type Config struct {
	ListenAddr   string
	Endpoints    []string
	PollInterval time.Duration
	AuthUser     string
	AuthPassword string
}

// Server is the top-level Kairo proxy instance.
type Server struct {
	tracker *ClusterTracker
	httpSrv *http.Server
}

// NewServer initializes a new proxy server.
func NewServer(cfg Config) (*Server, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("at least one cluster seed endpoint is required")
	}

	tracker, err := NewClusterTracker(cfg.Endpoints, cfg.PollInterval, cfg.AuthUser, cfg.AuthPassword)
	if err != nil {
		return nil, fmt.Errorf("failed to create cluster tracker: %w", err)
	}

	router := NewRouter(tracker, cfg.AuthUser, cfg.AuthPassword)

	httpSrv := &http.Server{
		Addr:    cfg.ListenAddr,
		Handler: router,
		// Note: We don't set a hard WriteTimeout because /watch endpoints are persistent SSE streams
	}

	return &Server{
		tracker: tracker,
		httpSrv: httpSrv,
	}, nil
}

// Start boots discovery and starts listening on the configured address.
func (s *Server) Start() error {
	s.tracker.Start()
	return s.httpSrv.ListenAndServe()
}

// Close gracefully shuts down the HTTP server and cluster tracker.
func (s *Server) Close(ctx context.Context) error {
	s.tracker.Close()
	return s.httpSrv.Shutdown(ctx)
}
