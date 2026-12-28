package main

import (
	"bytes"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/state"
	"go.yaml.in/yaml/v3"
)

var trailingDigitsRegex = regexp.MustCompile(`[-_](\d+)$|^[a-zA-Z]+(\d+)$`)

// FileConfig represents the optional YAML/JSON configuration file schema (-config / KAIRO_CONFIG).
type FileConfig struct {
	ID              int    `yaml:"id" json:"id"`
	Addr            string `yaml:"addr" json:"addr"`
	ClientAddr      string `yaml:"client_addr" json:"client_addr"`
	AdvertiseAddr   string `yaml:"advertise_client_addr" json:"advertise_client_addr"`
	BinaryAddr      string `yaml:"binary_addr" json:"binary_addr"`
	ClusterSize     int    `yaml:"cluster_size" json:"cluster_size"`
	Peers           string `yaml:"peers" json:"peers"`
	PeerTemplate    string `yaml:"peer_template" json:"peer_template"`
	ClientTemplate  string `yaml:"client_template" json:"client_template"`
	DataDir         string `yaml:"data_dir" json:"data_dir"`
	LogLevel        string `yaml:"log_level" json:"log_level"`
	LogFormat       string `yaml:"log_format" json:"log_format"`
	PreVote         *bool  `yaml:"pre_vote" json:"pre_vote"`
	MaxMemory       string `yaml:"max_memory" json:"max_memory"`
	EvictionPolicy  string `yaml:"eviction_policy" json:"eviction_policy"`
	StorageEngine   string `yaml:"storage_engine" json:"storage_engine"`
	ClusterSecret   string `yaml:"cluster_secret" json:"cluster_secret"`
	Raft            RaftFileConfig    `yaml:"raft" json:"raft"`
	Storage         StorageFileConfig `yaml:"storage" json:"storage"`
	Watcher         WatcherFileConfig `yaml:"watcher" json:"watcher"`
	TLS             TLSFileConfig     `yaml:"tls" json:"tls"`
}

type RaftFileConfig struct {
	TickInterval        string `yaml:"tick_interval" json:"tick_interval"`
	ElectionTicks       int    `yaml:"election_ticks" json:"election_ticks"`
	HeartbeatTicks      int    `yaml:"heartbeat_ticks" json:"heartbeat_ticks"`
	LeaderLeaseDuration string `yaml:"leader_lease_duration" json:"leader_lease_duration"`
	DisableLeaderLease  *bool  `yaml:"disable_leader_lease" json:"disable_leader_lease"`
	ProposeTimeout      string `yaml:"propose_timeout" json:"propose_timeout"`
	PeerRPCTimeout      string `yaml:"peer_rpc_timeout" json:"peer_rpc_timeout"`
	SnapshotThreshold   uint64 `yaml:"snapshot_threshold" json:"snapshot_threshold"`
}

type StorageFileConfig struct {
	WALSegmentSize    string `yaml:"wal_segment_size" json:"wal_segment_size"`
	WALEntryCacheSize int    `yaml:"wal_entry_cache_size" json:"wal_entry_cache_size"`
	WALSync           string `yaml:"wal_sync" json:"wal_sync"`
}

type WatcherFileConfig struct {
	HistorySize int `yaml:"history_size" json:"history_size"`
	MaxWatchers int `yaml:"max_watchers" json:"max_watchers"`
	ChanCap     int `yaml:"chan_cap" json:"chan_cap"`
}

type TLSFileConfig struct {
	Cert        string `yaml:"cert" json:"cert"`
	Key         string `yaml:"key" json:"key"`
	CA          string `yaml:"ca" json:"ca"`
	ClientAuth  *bool  `yaml:"client_auth" json:"client_auth"`
	PeerCert    string `yaml:"peer_cert" json:"peer_cert"`
	PeerKey     string `yaml:"peer_key" json:"peer_key"`
	PeerCA      string `yaml:"peer_ca" json:"peer_ca"`
}

// Config holds the fully resolved and validated configuration for a Kairo Raft Node.
type Config struct {
	NodeID              int
	Addr                string
	ClientAddr          string
	AdvertiseClientAddr string
	BinaryAddr          string
	ClusterSize         int
	Peers               map[int]string
	ClientPeers         map[int]string
	DataDir             string
	LogLevel            string
	LogFormat           string
	PreVote             bool
	PeerTemplate        string
	ClientTemplate      string
	MaxMemoryBytes      int64
	EvictionPolicy      string
	StorageEngine       string
	ClusterSecret       string
	TLSCert             string
	TLSKey              string
	TLSCA               string
	TLSClientAuth       bool
	PeerTLSCert         string
	PeerTLSKey          string
	PeerTLSCA           string

	// Raft timing & consensus options
	TickInterval        time.Duration
	ElectionTicks       int
	HeartbeatTicks      int
	LeaderLeaseDuration time.Duration
	DisableLeaderLease  bool
	ProposeTimeout      time.Duration
	PeerRPCTimeout      time.Duration
	SnapshotThreshold   uint64

	// Storage options
	WALSegmentBytes   int64
	WALEntryCacheSize int
	WALSync           string

	// Watcher options
	WatcherHistorySize int
	WatcherMaxWatchers int
	WatcherChanCap     int
}

// ConfigFlags contains raw command-line flag inputs and the set of explicitly supplied flags.
type ConfigFlags struct {
	ConfigPath          string
	SetFlags            map[string]bool
	ID                  int
	Addr                string
	ClientAddr          string
	BinaryAddr          string
	ClusterSize         int
	Peers               string
	DataDir             string
	LogLevel            string
	LogFormat           string
	PreVote             bool
	PeerTemplate        string
	MaxMemory           string
	EvictionPolicy      string
	StorageEngine       string
	ClusterSecret       string
	TLSCert             string
	TLSKey              string
	TLSCA               string
	TLSClientAuth       bool
	PeerTLSCert         string
	PeerTLSKey          string
	PeerTLSCA           string
	TickInterval        time.Duration
	ElectionTicks       int
	HeartbeatTicks      int
	LeaderLeaseDuration time.Duration
	DisableLeaderLease  bool
	ProposeTimeout      time.Duration
	PeerRPCTimeout      time.Duration
	SnapshotThreshold   uint64
	WALSegmentSize      string
	WALEntryCacheSize   int
	WALSync             string
	WatcherHistorySize  int
	WatcherMaxWatchers  int
	WatcherChanCap      int
}

func loadFileConfig(path string) (FileConfig, error) {
	var fc FileConfig
	raw, err := os.ReadFile(path)
	if err != nil {
		return fc, fmt.Errorf("failed to read config file %q: %w", path, err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&fc); err != nil {
		return fc, fmt.Errorf("failed to parse config file %q: %w", path, err)
	}
	return fc, nil
}

// detectIDFromHostname attempts to parse a trailing number from the hostname (e.g. "kairo-1" -> 1, "node_2" -> 2).
func detectIDFromHostname(hostname string) (int, bool) {
	matches := trailingDigitsRegex.FindStringSubmatch(strings.TrimSpace(hostname))
	for i := 1; i < len(matches); i++ {
		if matches[i] != "" {
			if id, err := strconv.Atoi(matches[i]); err == nil && id > 0 {
				return id, true
			}
		}
	}
	return 0, false
}

// ResolveConfig merges CLI flags, environment variables, optional YAML/JSON config file, and defaults.
// Precedence: CLI flags > Environment variables (KAIRO_*) > Config file > Built-in defaults.
func ResolveConfig(flags ConfigFlags) (Config, error) {
	var fc FileConfig
	cfgPath := firstNonEmpty(flags.ConfigPath, os.Getenv("KAIRO_CONFIG"))
	if cfgPath != "" {
		var err error
		fc, err = loadFileConfig(cfgPath)
		if err != nil {
			return Config{}, err
		}
	}

	isSet := func(name string) bool {
		return flags.SetFlags != nil && flags.SetFlags[name]
	}

	cfg := Config{
		Addr:                "0.0.0.0:8000",
		ClientAddr:          "0.0.0.0:9000",
		BinaryAddr:          "0.0.0.0:9100",
		LogLevel:            "info",
		LogFormat:           "text",
		PreVote:             true,
		PeerTemplate:        "kairo-%d:8000",
		ClientTemplate:      "kairo-%d:9000",
		TickInterval:        50 * time.Millisecond,
		ElectionTicks:       10,
		HeartbeatTicks:      2,
		LeaderLeaseDuration: 200 * time.Millisecond,
		ProposeTimeout:      500 * time.Millisecond,
		PeerRPCTimeout:      150 * time.Millisecond,
		SnapshotThreshold:   10000,
		WALSegmentBytes:     64 * 1024 * 1024,
		WALEntryCacheSize:   8192,
		WALSync:             "always",
		WatcherHistorySize:  state.DefaultWatcherHistoryCapacity,
		WatcherMaxWatchers:  state.DefaultMaxWatchers,
		WatcherChanCap:      state.DefaultWatcherChanCap,
	}

	// 1. Peer & Client Host Templates
	if v := firstNonEmpty(flags.PeerTemplate, os.Getenv("KAIRO_PEER_HOST_TEMPLATE"), fc.PeerTemplate); v != "" {
		cfg.PeerTemplate = v
	}
	if v := firstNonEmpty(os.Getenv("KAIRO_CLIENT_HOST_TEMPLATE"), fc.ClientTemplate); v != "" {
		tpl := strings.TrimPrefix(strings.TrimPrefix(v, "http://"), "https://")
		if tpl != "" {
			cfg.ClientTemplate = tpl
		}
	}

	// 2. Cluster Size
	if flags.ClusterSize > 0 {
		cfg.ClusterSize = flags.ClusterSize
	} else if env := os.Getenv("KAIRO_CLUSTER_SIZE"); env != "" {
		if cs, err := strconv.Atoi(env); err == nil && cs > 0 {
			cfg.ClusterSize = cs
		}
	} else if fc.ClusterSize > 0 {
		cfg.ClusterSize = fc.ClusterSize
	}

	// 3. Node ID
	if flags.ID > 0 {
		cfg.NodeID = flags.ID
	} else if env := os.Getenv("KAIRO_ID"); env != "" {
		if id, err := strconv.Atoi(env); err == nil && id > 0 {
			cfg.NodeID = id
		}
	} else if env := os.Getenv("KAIRO_NODE_ID"); env != "" {
		if id, err := strconv.Atoi(env); err == nil && id > 0 {
			cfg.NodeID = id
		}
	} else if fc.ID > 0 {
		cfg.NodeID = fc.ID
	} else if hostname, err := os.Hostname(); err == nil {
		if id, ok := detectIDFromHostname(hostname); ok {
			cfg.NodeID = id
		}
	}
	if cfg.NodeID <= 0 {
		cfg.NodeID = 1
	}

	// 4. Addresses
	if v := firstNonEmpty(flags.Addr, os.Getenv("KAIRO_ADDR"), fc.Addr); v != "" {
		cfg.Addr = v
	}
	if v := firstNonEmpty(flags.ClientAddr, os.Getenv("KAIRO_CLIENT_ADDR"), fc.ClientAddr); v != "" {
		cfg.ClientAddr = v
	}
	if v := firstNonEmpty(flags.BinaryAddr, os.Getenv("KAIRO_BINARY_ADDR"), fc.BinaryAddr); v != "" {
		cfg.BinaryAddr = v
	}

	// 5. Peers mapping
	peersStr := firstNonEmpty(flags.Peers, os.Getenv("KAIRO_PEERS"), fc.Peers)
	if peersStr != "" {
		peers, err := parsePeers(peersStr)
		if err != nil {
			return cfg, err
		}
		cfg.Peers = peers
		cfg.ClientPeers = make(map[int]string)
	} else if cfg.ClusterSize > 1 {
		cfg.Peers = make(map[int]string)
		cfg.ClientPeers = make(map[int]string)
		for i := 1; i <= cfg.ClusterSize; i++ {
			if i != cfg.NodeID {
				cfg.Peers[i] = fmt.Sprintf(cfg.PeerTemplate, i)
				cfg.ClientPeers[i] = fmt.Sprintf(cfg.ClientTemplate, i)
			}
		}
	} else {
		cfg.Peers = make(map[int]string)
		cfg.ClientPeers = make(map[int]string)
	}

	if v := firstNonEmpty(os.Getenv("KAIRO_ADVERTISE_CLIENT_ADDR"), fc.AdvertiseAddr); v != "" {
		cfg.AdvertiseClientAddr = v
	} else if cfg.ClusterSize > 1 && peersStr == "" {
		cfg.AdvertiseClientAddr = fmt.Sprintf(cfg.ClientTemplate, cfg.NodeID)
	} else if !strings.HasPrefix(cfg.ClientAddr, "0.0.0.0:") && !strings.HasPrefix(cfg.ClientAddr, ":") {
		cfg.AdvertiseClientAddr = cfg.ClientAddr
	}

	// 6. Data Directory
	if v := firstNonEmpty(flags.DataDir, os.Getenv("KAIRO_DATA_DIR"), fc.DataDir); v != "" {
		cfg.DataDir = v
	} else if fi, err := os.Stat("/data"); err == nil && fi.IsDir() {
		cfg.DataDir = "/data"
	} else {
		cfg.DataDir = fmt.Sprintf("data/node%d", cfg.NodeID)
	}

	// 7. Logging
	if v := firstNonEmpty(flags.LogLevel, os.Getenv("KAIRO_LOG_LEVEL"), fc.LogLevel); v != "" {
		cfg.LogLevel = v
	}
	if v := firstNonEmpty(flags.LogFormat, os.Getenv("KAIRO_LOG_FORMAT"), fc.LogFormat); v != "" {
		cfg.LogFormat = v
	}

	// 8. PreVote (CLI > Env > File > Default)
	if isSet("pre-vote") {
		cfg.PreVote = flags.PreVote
	} else if env := os.Getenv("KAIRO_PRE_VOTE"); env != "" {
		pv, err := strconv.ParseBool(env)
		if err != nil {
			return cfg, fmt.Errorf("invalid KAIRO_PRE_VOTE %q: %w", env, err)
		}
		cfg.PreVote = pv
	} else if fc.PreVote != nil {
		cfg.PreVote = *fc.PreVote
	} else if flags.SetFlags == nil {
		// Preserve legacy callers passing ConfigFlags directly without SetFlags map
		cfg.PreVote = flags.PreVote
	}

	// 9. Memory Limit & Eviction Policy
	if maxMemStr := firstNonEmpty(flags.MaxMemory, os.Getenv("KAIRO_MAX_MEMORY"), fc.MaxMemory); maxMemStr != "" {
		maxBytes, err := state.ParseBytes(maxMemStr)
		if err != nil {
			return cfg, fmt.Errorf("invalid max memory limit %q: %w", maxMemStr, err)
		}
		cfg.MaxMemoryBytes = maxBytes
	}

	evictionPolicy := strings.ToLower(firstNonEmpty(flags.EvictionPolicy, os.Getenv("KAIRO_EVICTION_POLICY"), fc.EvictionPolicy))
	if evictionPolicy == "" {
		evictionPolicy = string(state.EvictionPolicyReject)
	}
	if evictionPolicy != string(state.EvictionPolicyReject) && evictionPolicy != string(state.EvictionPolicyLRU) {
		return cfg, fmt.Errorf("invalid eviction policy %q, expected 'reject' or 'lru'", evictionPolicy)
	}
	cfg.EvictionPolicy = evictionPolicy

	storageEngine := strings.ToLower(firstNonEmpty(flags.StorageEngine, os.Getenv("KAIRO_STORAGE_ENGINE"), fc.StorageEngine))
	if storageEngine == "" {
		storageEngine = "memory"
	}
	if storageEngine != "memory" && storageEngine != "lsm" {
		return cfg, fmt.Errorf("invalid storage_engine %q: must be 'memory' or 'lsm'", storageEngine)
	}
	cfg.StorageEngine = storageEngine

	// 10. Cluster Secret & TLS configuration
	cfg.ClusterSecret = firstNonEmpty(flags.ClusterSecret, os.Getenv("KAIRO_CLUSTER_SECRET"), fc.ClusterSecret)
	cfg.TLSCert = firstNonEmpty(flags.TLSCert, os.Getenv("KAIRO_TLS_CERT"), fc.TLS.Cert)
	cfg.TLSKey = firstNonEmpty(flags.TLSKey, os.Getenv("KAIRO_TLS_KEY"), fc.TLS.Key)
	cfg.TLSCA = firstNonEmpty(flags.TLSCA, os.Getenv("KAIRO_TLS_CA"), fc.TLS.CA)
	if isSet("tls-client-auth") {
		cfg.TLSClientAuth = flags.TLSClientAuth
	} else if env := os.Getenv("KAIRO_TLS_CLIENT_AUTH"); env != "" {
		b, err := strconv.ParseBool(env)
		if err != nil {
			return cfg, fmt.Errorf("invalid KAIRO_TLS_CLIENT_AUTH %q: %w", env, err)
		}
		cfg.TLSClientAuth = b
	} else if fc.TLS.ClientAuth != nil {
		cfg.TLSClientAuth = *fc.TLS.ClientAuth
	} else {
		cfg.TLSClientAuth = flags.TLSClientAuth
	}
	cfg.PeerTLSCert = firstNonEmpty(flags.PeerTLSCert, os.Getenv("KAIRO_PEER_TLS_CERT"), fc.TLS.PeerCert)
	cfg.PeerTLSKey = firstNonEmpty(flags.PeerTLSKey, os.Getenv("KAIRO_PEER_TLS_KEY"), fc.TLS.PeerKey)
	cfg.PeerTLSCA = firstNonEmpty(flags.PeerTLSCA, os.Getenv("KAIRO_PEER_TLS_CA"), fc.TLS.PeerCA)

	// 11. Raft Timing & Consensus Options
	var err error
	if cfg.TickInterval, err = resolveDuration(isSet("tick-interval") || flags.TickInterval != 0, flags.TickInterval, "KAIRO_TICK_INTERVAL", fc.Raft.TickInterval, cfg.TickInterval); err != nil {
		return cfg, err
	}
	if cfg.ElectionTicks, err = resolveInt(isSet("election-ticks") || flags.ElectionTicks != 0, flags.ElectionTicks, "KAIRO_ELECTION_TICKS", fc.Raft.ElectionTicks, cfg.ElectionTicks); err != nil {
		return cfg, err
	}
	if cfg.HeartbeatTicks, err = resolveInt(isSet("heartbeat-ticks") || flags.HeartbeatTicks != 0, flags.HeartbeatTicks, "KAIRO_HEARTBEAT_TICKS", fc.Raft.HeartbeatTicks, cfg.HeartbeatTicks); err != nil {
		return cfg, err
	}
	if cfg.LeaderLeaseDuration, err = resolveDuration(isSet("leader-lease-duration") || flags.LeaderLeaseDuration != 0, flags.LeaderLeaseDuration, "KAIRO_LEADER_LEASE_DURATION", fc.Raft.LeaderLeaseDuration, cfg.LeaderLeaseDuration); err != nil {
		return cfg, err
	}
	if isSet("disable-leader-lease") {
		cfg.DisableLeaderLease = flags.DisableLeaderLease
	} else if env := os.Getenv("KAIRO_DISABLE_LEADER_LEASE"); env != "" {
		b, pErr := strconv.ParseBool(env)
		if pErr != nil {
			return cfg, fmt.Errorf("invalid KAIRO_DISABLE_LEADER_LEASE %q: %w", env, pErr)
		}
		cfg.DisableLeaderLease = b
	} else if fc.Raft.DisableLeaderLease != nil {
		cfg.DisableLeaderLease = *fc.Raft.DisableLeaderLease
	} else {
		cfg.DisableLeaderLease = flags.DisableLeaderLease
	}
	if cfg.ProposeTimeout, err = resolveDuration(isSet("propose-timeout") || flags.ProposeTimeout != 0, flags.ProposeTimeout, "KAIRO_PROPOSE_TIMEOUT", fc.Raft.ProposeTimeout, cfg.ProposeTimeout); err != nil {
		return cfg, err
	}
	if cfg.PeerRPCTimeout, err = resolveDuration(isSet("peer-rpc-timeout") || flags.PeerRPCTimeout != 0, flags.PeerRPCTimeout, "KAIRO_PEER_RPC_TIMEOUT", fc.Raft.PeerRPCTimeout, cfg.PeerRPCTimeout); err != nil {
		return cfg, err
	}
	if isSet("snapshot-threshold") || flags.SnapshotThreshold > 0 {
		cfg.SnapshotThreshold = flags.SnapshotThreshold
	} else if env := os.Getenv("KAIRO_SNAPSHOT_THRESHOLD"); env != "" {
		v, pErr := strconv.ParseUint(env, 10, 64)
		if pErr != nil {
			return cfg, fmt.Errorf("invalid KAIRO_SNAPSHOT_THRESHOLD %q: %w", env, pErr)
		}
		cfg.SnapshotThreshold = v
	} else if fc.Raft.SnapshotThreshold > 0 {
		cfg.SnapshotThreshold = fc.Raft.SnapshotThreshold
	}

	// 12. Storage Options
	if walSegStr := firstNonEmpty(flags.WALSegmentSize, os.Getenv("KAIRO_WAL_SEGMENT_SIZE"), fc.Storage.WALSegmentSize); walSegStr != "" {
		segBytes, pErr := state.ParseBytes(walSegStr)
		if pErr != nil || segBytes <= 0 {
			return cfg, fmt.Errorf("invalid wal_segment_size %q", walSegStr)
		}
		cfg.WALSegmentBytes = segBytes
	}
	if cfg.WALEntryCacheSize, err = resolveInt(isSet("wal-entry-cache-size") || flags.WALEntryCacheSize != 0, flags.WALEntryCacheSize, "KAIRO_WAL_ENTRY_CACHE_SIZE", fc.Storage.WALEntryCacheSize, cfg.WALEntryCacheSize); err != nil {
		return cfg, err
	}
	if walSync := strings.ToLower(firstNonEmpty(flags.WALSync, os.Getenv("KAIRO_WAL_SYNC"), fc.Storage.WALSync)); walSync != "" {
		cfg.WALSync = walSync
	}

	// 13. Watcher Options
	if cfg.WatcherHistorySize, err = resolveInt(isSet("watcher-history-size") || flags.WatcherHistorySize != 0, flags.WatcherHistorySize, "KAIRO_WATCHER_HISTORY_SIZE", fc.Watcher.HistorySize, cfg.WatcherHistorySize); err != nil {
		return cfg, err
	}
	if cfg.WatcherMaxWatchers, err = resolveInt(isSet("watcher-max-watchers") || flags.WatcherMaxWatchers != 0, flags.WatcherMaxWatchers, "KAIRO_WATCHER_MAX_WATCHERS", fc.Watcher.MaxWatchers, cfg.WatcherMaxWatchers); err != nil {
		return cfg, err
	}
	if cfg.WatcherChanCap, err = resolveInt(isSet("watcher-chan-cap") || flags.WatcherChanCap != 0, flags.WatcherChanCap, "KAIRO_WATCHER_CHAN_CAP", fc.Watcher.ChanCap, cfg.WatcherChanCap); err != nil {
		return cfg, err
	}

	if err := ValidateConfig(cfg); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// ValidateConfig fails fast on unsafe or invalid Raft timing, storage, or watcher settings.
func ValidateConfig(cfg Config) error {
	if cfg.TickInterval <= 0 {
		return fmt.Errorf("tick_interval must be > 0 (got %v)", cfg.TickInterval)
	}
	if cfg.HeartbeatTicks <= 0 {
		return fmt.Errorf("heartbeat_ticks must be > 0 (got %d)", cfg.HeartbeatTicks)
	}
	if cfg.ElectionTicks <= cfg.HeartbeatTicks {
		return fmt.Errorf("election_ticks (%d) must be strictly greater than heartbeat_ticks (%d)", cfg.ElectionTicks, cfg.HeartbeatTicks)
	}
	minElectionDur := time.Duration(cfg.ElectionTicks) * cfg.TickInterval
	if !cfg.DisableLeaderLease {
		if cfg.LeaderLeaseDuration <= 0 {
			return fmt.Errorf("leader_lease_duration must be > 0 when leader lease is enabled")
		}
		if cfg.LeaderLeaseDuration >= minElectionDur {
			return fmt.Errorf("leader_lease_duration (%v) must be strictly less than min election timeout (%v = %d ticks * %v)",
				cfg.LeaderLeaseDuration, minElectionDur, cfg.ElectionTicks, cfg.TickInterval)
		}
	}
	if cfg.ProposeTimeout <= 0 {
		return fmt.Errorf("propose_timeout must be > 0 (got %v)", cfg.ProposeTimeout)
	}
	if cfg.PeerRPCTimeout <= 0 {
		return fmt.Errorf("peer_rpc_timeout must be > 0 (got %v)", cfg.PeerRPCTimeout)
	}
	if cfg.WALSegmentBytes <= 0 {
		return fmt.Errorf("wal_segment_size must be > 0 (got %d)", cfg.WALSegmentBytes)
	}
	if cfg.WALEntryCacheSize <= 0 {
		return fmt.Errorf("wal_entry_cache_size must be > 0 (got %d)", cfg.WALEntryCacheSize)
	}
	if cfg.WALSync != "always" && cfg.WALSync != "none" {
		return fmt.Errorf("invalid wal_sync %q, expected 'always' or 'none'", cfg.WALSync)
	}
	if cfg.WatcherHistorySize <= 0 || cfg.WatcherMaxWatchers <= 0 || cfg.WatcherChanCap <= 0 {
		return fmt.Errorf("watcher limits (history_size=%d, max_watchers=%d, chan_cap=%d) must all be > 0",
			cfg.WatcherHistorySize, cfg.WatcherMaxWatchers, cfg.WatcherChanCap)
	}
	return nil
}

func resolveDuration(flagSet bool, flagVal time.Duration, envName, fileVal string, def time.Duration) (time.Duration, error) {
	if flagSet {
		return flagVal, nil
	}
	if env := strings.TrimSpace(os.Getenv(envName)); env != "" {
		d, err := time.ParseDuration(env)
		if err != nil {
			return 0, fmt.Errorf("invalid %s %q: %w", envName, env, err)
		}
		return d, nil
	}
	if s := strings.TrimSpace(fileVal); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil {
			return 0, fmt.Errorf("invalid duration %q for %s: %w", s, envName, err)
		}
		return d, nil
	}
	return def, nil
}

func resolveInt(flagSet bool, flagVal int, envName string, fileVal int, def int) (int, error) {
	if flagSet {
		return flagVal, nil
	}
	if env := strings.TrimSpace(os.Getenv(envName)); env != "" {
		v, err := strconv.Atoi(env)
		if err != nil {
			return 0, fmt.Errorf("invalid %s %q: %w", envName, env, err)
		}
		return v, nil
	}
	if fileVal != 0 {
		return fileVal, nil
	}
	return def, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
