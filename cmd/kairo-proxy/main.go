package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/tlsutil"
	"github.com/ABUDIYAAAA/kairo/pkg/proxy"
)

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

func main() {
	listenAddrFlag := flag.String("listen", "", "Address for the proxy to listen on (default: :8999 or KAIRO_PROXY_LISTEN)")
	endpointsFlag := flag.String("endpoints", "", "Comma-separated HTTP seed endpoints of cluster nodes (default: KAIRO_PROXY_ENDPOINTS or auto-derived)")
	clusterSizeFlag := flag.Int("cluster-size", 0, "Cluster size to auto-derive endpoints if none provided (default: KAIRO_CLUSTER_SIZE)")
	endpointTemplateFlag := flag.String("endpoint-template", "", "Template for auto-derived endpoints (default: http://kairo-%d:9000 or KAIRO_CLIENT_HOST_TEMPLATE)")
	pollIntervalFlag := flag.Duration("poll-interval", 0, "Interval between cluster topology probes (default: 1s or KAIRO_PROXY_POLL_INTERVAL)")
	authUserFlag := flag.String("auth-user", "", "Optional username for client authentication (default: KAIRO_AUTH_USER)")
	authPasswordFlag := flag.String("auth-password", "", "Optional password for client authentication (default: KAIRO_AUTH_PASSWORD)")
	authDirFlag := flag.String("auth-dir", "", "Optional directory to persist auth.json (omit for stateless HA proxy)")
	logLevelFlag := flag.String("log-level", "", "Logging level: debug, info, warn, error")
	logFormatFlag := flag.String("log-format", "", "Logging format: text, json")
	tlsCertFlag := flag.String("tls-cert", "", "Path to proxy TLS certificate PEM file (defaults to KAIRO_TLS_CERT)")
	tlsKeyFlag := flag.String("tls-key", "", "Path to proxy TLS private key PEM file (defaults to KAIRO_TLS_KEY)")
	tlsCAFlag := flag.String("tls-ca", "", "Path to proxy TLS CA PEM file (defaults to KAIRO_TLS_CA)")
	tlsClientAuthFlag := flag.Bool("tls-client-auth", false, "Require client TLS certs on proxy (defaults to KAIRO_TLS_CLIENT_AUTH)")
	upstreamTLSCAFlag := flag.String("upstream-tls-ca", "", "Path to CA PEM file for proxy-to-node TLS (defaults to KAIRO_UPSTREAM_TLS_CA)")

	flag.Parse()

	// 1. Logging configuration
	logLevel := "info"
	if *logLevelFlag != "" {
		logLevel = *logLevelFlag
	} else if env := os.Getenv("KAIRO_LOG_LEVEL"); env != "" {
		logLevel = env
	}

	logFormat := "text"
	if *logFormatFlag != "" {
		logFormat = *logFormatFlag
	} else if env := os.Getenv("KAIRO_LOG_FORMAT"); env != "" {
		logFormat = env
	}
	setupLogger(logLevel, logFormat)

	// 2. Listen Address
	listenAddr := ":8999"
	if *listenAddrFlag != "" {
		listenAddr = *listenAddrFlag
	} else if env := os.Getenv("KAIRO_PROXY_LISTEN"); env != "" {
		listenAddr = env
	}

	// 3. Poll Interval
	pollInterval := 1 * time.Second
	if *pollIntervalFlag > 0 {
		pollInterval = *pollIntervalFlag
	} else if env := os.Getenv("KAIRO_PROXY_POLL_INTERVAL"); env != "" {
		if d, err := time.ParseDuration(env); err == nil && d > 0 {
			pollInterval = d
		}
	}

	// 4. Cluster Size & Template for auto-derivation
	clusterSize := 0
	if *clusterSizeFlag > 0 {
		clusterSize = *clusterSizeFlag
	} else if env := os.Getenv("KAIRO_CLUSTER_SIZE"); env != "" {
		if cs, err := strconv.Atoi(env); err == nil && cs > 0 {
			clusterSize = cs
		}
	}

	endpointTemplate := "http://kairo-%d:9000"
	if *endpointTemplateFlag != "" {
		endpointTemplate = *endpointTemplateFlag
	} else if env := os.Getenv("KAIRO_CLIENT_HOST_TEMPLATE"); env != "" {
		endpointTemplate = env
	}

	// 5. Seed Endpoints resolution
	var endpoints []string
	endpointsStr := ""
	if *endpointsFlag != "" {
		endpointsStr = *endpointsFlag
	} else if env := os.Getenv("KAIRO_PROXY_ENDPOINTS"); env != "" {
		endpointsStr = env
	}

	if endpointsStr != "" {
		for _, ep := range strings.Split(endpointsStr, ",") {
			trimmed := strings.TrimSpace(ep)
			if trimmed != "" {
				endpoints = append(endpoints, trimmed)
			}
		}
	} else if clusterSize > 0 {
		for i := 1; i <= clusterSize; i++ {
			endpoints = append(endpoints, fmt.Sprintf(endpointTemplate, i))
		}
	} else {
		// Local fallback default
		endpoints = []string{
			"http://127.0.0.1:9001",
			"http://127.0.0.1:9002",
			"http://127.0.0.1:9003",
		}
	}

	if len(endpoints) == 0 {
		slog.Error("no valid cluster endpoints provided or derived")
		os.Exit(1)
	}

	authUser := ""
	if *authUserFlag != "" {
		authUser = *authUserFlag
	} else if env := os.Getenv("KAIRO_AUTH_USER"); env != "" {
		authUser = env
	}

	authPassword := ""
	if *authPasswordFlag != "" {
		authPassword = *authPasswordFlag
	} else if env := os.Getenv("KAIRO_AUTH_PASSWORD"); env != "" {
		authPassword = env
	}

	proxyDataDir := *authDirFlag
	if proxyDataDir == "" {
		proxyDataDir = os.Getenv("KAIRO_PROXY_DATA_DIR")
	}

	var authMgr *auth.Manager
	var err error
	if proxyDataDir != "" {
		authMgr, err = auth.InitOrLoadCredentials(proxyDataDir, authUser, authPassword)
		if err != nil {
			fmt.Fprintf(os.Stderr, "failed to initialize auth credentials for proxy: %v\n", err)
			os.Exit(1)
		}
	} else {
		// Stateless-by-default HA proxy: no persistent volume required.
		if authUser == "" {
			authUser = auth.DefaultUsername
		}
		if authPassword == "" {
			fmt.Fprintf(os.Stderr, "KAIRO_AUTH_PASSWORD (or -auth-password) is required for stateless proxy mode\n")
			os.Exit(1)
		}
		authMgr = auth.NewStaticManager(authUser, authPassword)
		slog.Info("proxy running in stateless auth mode (no persistent volume required)", slog.String("user", authUser))
	}

	tlsCert := *tlsCertFlag
	if tlsCert == "" {
		tlsCert = os.Getenv("KAIRO_TLS_CERT")
	}
	tlsKey := *tlsKeyFlag
	if tlsKey == "" {
		tlsKey = os.Getenv("KAIRO_TLS_KEY")
	}
	tlsCA := *tlsCAFlag
	if tlsCA == "" {
		tlsCA = os.Getenv("KAIRO_TLS_CA")
	}
	tlsClientAuth := *tlsClientAuthFlag
	if env := os.Getenv("KAIRO_TLS_CLIENT_AUTH"); env != "" {
		if b, err := strconv.ParseBool(env); err == nil {
			tlsClientAuth = b
		}
	}
	upstreamCA := *upstreamTLSCAFlag
	if upstreamCA == "" {
		upstreamCA = os.Getenv("KAIRO_UPSTREAM_TLS_CA")
	}

	var serverTLS, upstreamTLS *tls.Config
	if tlsCert != "" || tlsKey != "" {
		serverTLS, err = tlsutil.BuildServerTLS(tlsCert, tlsKey, tlsCA, tlsClientAuth)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid proxy TLS configuration: %v\n", err)
			os.Exit(1)
		}
	}
	if upstreamCA != "" {
		upstreamTLS, err = tlsutil.BuildClientTLS(upstreamCA, "", "", "", false)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid upstream TLS configuration: %v\n", err)
			os.Exit(1)
		}
	}

	cfg := proxy.Config{
		ListenAddr:   listenAddr,
		Endpoints:    endpoints,
		PollInterval: pollInterval,
		AuthUser:     authMgr.Username(),
		AuthPassword: authMgr.Password(),
		AuthManager:  authMgr,
		ServerTLS:    serverTLS,
		UpstreamTLS:  upstreamTLS,
	}

	srv, err := proxy.NewServer(cfg)
	if err != nil {
		slog.Error("failed to create proxy server", "error", err)
		os.Exit(1)
	}

	hupCh := make(chan os.Signal, 1)
	signal.Notify(hupCh, syscall.SIGHUP)
	go func() {
		for range hupCh {
			if err := authMgr.Reload(); err != nil {
				slog.Error("failed to reload proxy auth.json on SIGHUP", "error", err)
			}
		}
	}()

	slog.Info("starting Kairo Cluster Proxy",
		"listen", cfg.ListenAddr,
		"seed_endpoints", cfg.Endpoints,
		"poll_interval", cfg.PollInterval,
		"auth_user", cfg.AuthUser,
		"auth_file", authMgr.Path(),
	)

	go func() {
		if err := srv.Start(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("proxy server failed", "error", err)
			os.Exit(1)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	slog.Info("shutting down proxy gracefully...")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Close(ctx); err != nil {
		slog.Error("proxy shutdown error", "error", err)
	}
	slog.Info("proxy stopped")
}
