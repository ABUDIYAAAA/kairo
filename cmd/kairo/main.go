package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/api"
	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
	"github.com/ABUDIYAAAA/kairo/internal/tlsutil"
	"github.com/ABUDIYAAAA/kairo/internal/transport"
	"github.com/ABUDIYAAAA/kairo/internal/wire"
)

func parsePeers(peersStr string) (map[int]string, error) {
	peers := make(map[int]string)
	if strings.TrimSpace(peersStr) == "" {
		return peers, nil
	}

	parts := strings.Split(peersStr, ",")
	for _, p := range parts {
		kv := strings.Split(strings.TrimSpace(p), "=")
		if len(kv) != 2 {
			return nil, fmt.Errorf("invalid peer format '%s', expected id=host:port", p)
		}
		id, err := strconv.Atoi(kv[0])
		if err != nil {
			return nil, fmt.Errorf("invalid peer id '%s': %w", kv[0], err)
		}
		peers[id] = kv[1]
	}
	return peers, nil
}

func parseLogLevel(levelStr string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(levelStr)) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func setupLogger(levelStr, formatStr string) {
	level := parseLogLevel(levelStr)
	var handler slog.Handler

	opts := &slog.HandlerOptions{Level: level}
	if strings.ToLower(strings.TrimSpace(formatStr)) == "json" {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	} else {
		handler = slog.NewTextHandler(os.Stdout, opts)
	}

	logger := slog.New(handler)
	slog.SetDefault(logger)
}

func startClientServer(addr string, backend *raft.RaftServer, authMgr *auth.Manager, tlsCfg *tls.Config) (*http.Server, *wire.Server) {
	wireSrv := wire.NewHandlerServer(backend, authMgr)
	server := &http.Server{
		Addr:              addr,
		Handler:           api.NewHandler(backend, authMgr),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		slog.Error("client server failed to listen", "addr", addr, "error", err)
		return server, wireSrv
	}
	muxLn := wire.NewMuxListenerWithTLS(ln, tlsCfg, wireSrv.ServeConn)

	go func() {
		if err := server.Serve(muxLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("client server failed", "addr", addr, "error", err)
		}
	}()

	return server, wireSrv
}

func main() {
	if len(os.Args) > 1 && (os.Args[1] == "proxy" || os.Args[1] == "kairo-proxy") {
		if p, err := exec.LookPath("kairo-proxy"); err == nil {
			_ = syscall.Exec(p, append([]string{"kairo-proxy"}, os.Args[2:]...), os.Environ())
		}
	} else if os.Getenv("KAIRO_MODE") == "proxy" {
		if p, err := exec.LookPath("kairo-proxy"); err == nil {
			_ = syscall.Exec(p, append([]string{"kairo-proxy"}, os.Args[1:]...), os.Environ())
		}
	}

	nodeID := flag.Int("id", 0, "Unique Node ID (e.g. 1, 2, 3; defaults to KAIRO_ID or trailing digits in hostname)")
	addr := flag.String("addr", "", "Internal Raft peer address to listen on (host:port; defaults to KAIRO_ADDR or 0.0.0.0:8000)")
	clientAddr := flag.String("client-addr", "", "Outside client port/address for HTTP KV traffic (defaults to KAIRO_CLIENT_ADDR or 0.0.0.0:9000)")
	binaryAddr := flag.String("binary-addr", "", "Outside client port/address for multiplexed binary TCP KV traffic (defaults to KAIRO_BINARY_ADDR or 0.0.0.0:9100)")
	clusterSize := flag.Int("cluster-size", 0, "Number of nodes in the cluster (e.g. 3, 5; auto-computes peers if unset)")
	peersStr := flag.String("peers", "", "Comma-separated peer mappings (e.g. '2=kairo-2:8000,3=kairo-3:8000')")
	peerTemplate := flag.String("peer-template", "", "Template for auto-derived peer addresses (default: 'kairo-%d:8000')")
	dataDir := flag.String("data-dir", "", "Persistent storage directory for Raft log and hard state (defaults to /data or data/node<id>)")
	logLevel := flag.String("log-level", "", "Logging level: debug, info, warn, error (default: info)")
	logFormat := flag.String("log-format", "", "Logging format: text, json (default: text)")
	preVote := flag.Bool("pre-vote", true, "Enable Pre-Vote protocol (Ongaro §9.6) to prevent election disruptions")
	maxMemory := flag.String("max-memory", "", "Maximum memory capacity limit before eviction/rejection (e.g. 512MB, 1GB; 0 or empty for unlimited)")
	evictionPolicy := flag.String("eviction-policy", "", "Eviction policy when max-memory is reached: 'reject' (default) or 'lru'")
	clusterSecret := flag.String("cluster-secret", "", "Shared secret for Raft :8000 peer authentication (required; defaults to KAIRO_CLUSTER_SECRET)")
	tlsCert := flag.String("tls-cert", "", "Path to client TLS certificate PEM file (defaults to KAIRO_TLS_CERT)")
	tlsKey := flag.String("tls-key", "", "Path to client TLS private key PEM file (defaults to KAIRO_TLS_KEY)")
	tlsCA := flag.String("tls-ca", "", "Path to client TLS CA PEM file for mTLS (defaults to KAIRO_TLS_CA)")
	tlsClientAuth := flag.Bool("tls-client-auth", false, "Require client TLS certificates (mTLS; defaults to KAIRO_TLS_CLIENT_AUTH)")
	peerTLSCert := flag.String("peer-tls-cert", "", "Path to Raft peer mTLS certificate PEM file (defaults to KAIRO_PEER_TLS_CERT)")
	peerTLSKey := flag.String("peer-tls-key", "", "Path to Raft peer mTLS private key PEM file (defaults to KAIRO_PEER_TLS_KEY)")
	peerTLSCA := flag.String("peer-tls-ca", "", "Path to Raft peer mTLS CA PEM file (defaults to KAIRO_PEER_TLS_CA)")

	flag.Parse()

	// 1. Resolve configuration from flags, environment variables, and auto-discovery
	cfg, err := ResolveConfig(ConfigFlags{
		ID:             *nodeID,
		Addr:           *addr,
		ClientAddr:     *clientAddr,
		BinaryAddr:     *binaryAddr,
		ClusterSize:    *clusterSize,
		Peers:          *peersStr,
		PeerTemplate:   *peerTemplate,
		DataDir:        *dataDir,
		LogLevel:       *logLevel,
		LogFormat:      *logFormat,
		PreVote:        *preVote,
		MaxMemory:      *maxMemory,
		EvictionPolicy: *evictionPolicy,
		ClusterSecret:  *clusterSecret,
		TLSCert:        *tlsCert,
		TLSKey:         *tlsKey,
		TLSCA:          *tlsCA,
		TLSClientAuth:  *tlsClientAuth,
		PeerTLSCert:    *peerTLSCert,
		PeerTLSKey:     *peerTLSKey,
		PeerTLSCA:      *peerTLSCA,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to resolve configuration: %v\n", err)
		os.Exit(1)
	}

	if cfg.ClusterSecret == "" {
		fmt.Fprintln(os.Stderr, "error: KAIRO_CLUSTER_SECRET (or -cluster-secret) is required to authenticate internal Raft RPCs")
		os.Exit(1)
	}

	var clientTLS, peerServerTLS, peerClientTLS *tls.Config
	if cfg.TLSCert != "" || cfg.TLSKey != "" {
		clientTLS, err = tlsutil.BuildServerTLS(cfg.TLSCert, cfg.TLSKey, cfg.TLSCA, cfg.TLSClientAuth)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid client TLS configuration: %v\n", err)
			os.Exit(1)
		}
	}
	if cfg.PeerTLSCert != "" || cfg.PeerTLSKey != "" {
		requirePeerCert := cfg.PeerTLSCA != ""
		peerServerTLS, err = tlsutil.BuildServerTLS(cfg.PeerTLSCert, cfg.PeerTLSKey, cfg.PeerTLSCA, requirePeerCert)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid peer server TLS configuration: %v\n", err)
			os.Exit(1)
		}
		peerClientTLS, err = tlsutil.BuildClientTLS(cfg.PeerTLSCA, cfg.PeerTLSCert, cfg.PeerTLSKey, "", false)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid peer client TLS configuration: %v\n", err)
			os.Exit(1)
		}
	}

	setupLogger(cfg.LogLevel, cfg.LogFormat)

	slog.Info("starting Kairo Raft Node",
		slog.Int("node_id", cfg.NodeID),
		slog.String("internal_addr", cfg.Addr),
		slog.String("client_addr", cfg.ClientAddr),
		slog.String("data_dir", cfg.DataDir),
		slog.Int("cluster_size", cfg.ClusterSize),
		slog.Any("peers", cfg.Peers),
		slog.String("log_level", cfg.LogLevel),
		slog.String("log_format", cfg.LogFormat),
		slog.Int64("max_memory_bytes", cfg.MaxMemoryBytes),
		slog.String("eviction_policy", cfg.EvictionPolicy),
	)

	// 2. Initialize persistent stable storage
	store, err := storage.OpenFileStorage(cfg.DataDir)
	if err != nil {
		slog.Error("failed to open stable storage", "dir", cfg.DataDir, "error", err)
		os.Exit(1)
	}
	defer store.Close()

	fatalCh := make(chan error, 1)

	// 3. Initialize RaftServer (coordinates I/O around pure Raft FSM via Ready batches)
	peerClient := transport.NewClientWithOptions(150*time.Millisecond, transport.Options{
		ClusterSecret: cfg.ClusterSecret,
		TLSConfig:     peerClientTLS,
	})
	defer peerClient.Close()

	serverCfg := raft.ServerConfig{
		ID:             cfg.NodeID,
		Addr:           cfg.Addr,
		ClientAddr:     cfg.AdvertiseClientAddr,
		Peers:          cfg.Peers,
		ClientPeers:    cfg.ClientPeers,
		Storage:        store,
		Transport:      peerClient,
		DisablePreVote: !cfg.PreVote,
		MaxMemoryBytes: cfg.MaxMemoryBytes,
		EvictionPolicy: cfg.EvictionPolicy,
		OnFatalError: func(err error) {
			select {
			case fatalCh <- err:
			default:
			}
		},
	}

	rServer, err := raft.NewRaftServer(serverCfg)
	if err != nil {
		slog.Error("failed to create Raft server", "error", err)
		os.Exit(1)
	}
	defer rServer.Stop()

	// 4. Start authenticated internal Raft RPC server (KRT1 HMAC-SHA256 + optional mTLS 1.3)
	srv, err := transport.NewServerWithOptions(cfg.Addr, rServer, transport.Options{
		ClusterSecret: cfg.ClusterSecret,
		TLSConfig:     peerServerTLS,
	})
	if err != nil {
		slog.Error("failed to start transport server", "addr", cfg.Addr, "error", err)
		os.Exit(1)
	}
	defer srv.Close()

	// 5. Initialize persistent Argon2id authentication (hard-fails if KAIRO_AUTH_PASSWORD is unset on first boot)
	authUser := os.Getenv("KAIRO_AUTH_USER")
	authPass := os.Getenv("KAIRO_AUTH_PASSWORD")
	authMgr, err := auth.InitOrLoadCredentials(cfg.DataDir, authUser, authPass)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to initialize auth credentials: %v\n", err)
		os.Exit(1)
	}

	slog.Info("authentication initialized and enforced",
		slog.String("username", authMgr.Username()),
		slog.String("auth_file", authMgr.Path()),
	)

	// 6. Start HTTP & Binary TCP client servers for linearizable KV operations
	if cfg.BinaryAddr != "" {
		binSrv, binErr := wire.NewServerWithTLS(cfg.BinaryAddr, rServer, authMgr, clientTLS)
		if binErr != nil {
			slog.Warn("failed to start binary client server", "addr", cfg.BinaryAddr, "error", binErr)
		} else {
			slog.Info("binary TCP client server listening", "addr", binSrv.Addr())
			defer binSrv.Close()
		}
	}

	httpSrv, muxWireSrv := startClientServer(cfg.ClientAddr, rServer, authMgr, clientTLS)
	defer func() {
		_ = muxWireSrv.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(ctx)
	}()

	slog.Info("node initialized and running",
		slog.Int("node_id", cfg.NodeID),
		slog.String("client_api", cfg.ClientAddr),
		slog.Bool("client_tls", clientTLS != nil),
		slog.Bool("peer_mtls", peerServerTLS != nil),
	)

	// Support hot credential reload via SIGHUP
	hupCh := make(chan os.Signal, 1)
	signal.Notify(hupCh, syscall.SIGHUP)
	go func() {
		for range hupCh {
			if err := authMgr.Reload(); err != nil {
				slog.Error("failed to reload auth.json on SIGHUP", "error", err)
			}
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	select {
	case <-sigCh:
		slog.Info("shutting down gracefully", "node_id", cfg.NodeID)
	case err := <-fatalCh:
		slog.Error("node fail-stopped due to fatal storage error; exiting", "node_id", cfg.NodeID, "error", err)
		os.Exit(1)
	}
}
