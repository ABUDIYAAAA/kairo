package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestResolveConfigYAMLAndPrecedence(t *testing.T) {
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "kairo.yaml")
	yamlContent := `
id: 2
cluster_size: 3
log_level: debug
pre_vote: false
cluster_secret: from-file
raft:
  tick_interval: 100ms
  election_ticks: 12
  heartbeat_ticks: 3
  leader_lease_duration: 400ms
  disable_leader_lease: true
  propose_timeout: 2s
  peer_rpc_timeout: 500ms
  snapshot_threshold: 25000
storage:
  wal_segment_size: 16MB
  wal_entry_cache_size: 4096
  wal_sync: none
watcher:
  history_size: 100000
  max_watchers: 5000
  chan_cap: 512
`
	if err := os.WriteFile(yamlPath, []byte(yamlContent), 0644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	// 1. File values override defaults
	cfg, err := ResolveConfig(ConfigFlags{
		ConfigPath: yamlPath,
		SetFlags:   map[string]bool{},
	})
	if err != nil {
		t.Fatalf("ResolveConfig from YAML failed: %v", err)
	}
	if cfg.NodeID != 2 || cfg.PreVote != false || !cfg.DisableLeaderLease {
		t.Fatalf("unexpected basic YAML values: id=%d preVote=%v disableLease=%v", cfg.NodeID, cfg.PreVote, cfg.DisableLeaderLease)
	}
	if cfg.TickInterval != 100*time.Millisecond || cfg.ElectionTicks != 12 || cfg.HeartbeatTicks != 3 {
		t.Fatalf("unexpected Raft timing: tick=%v elect=%d hb=%d", cfg.TickInterval, cfg.ElectionTicks, cfg.HeartbeatTicks)
	}
	if cfg.LeaderLeaseDuration != 400*time.Millisecond || cfg.ProposeTimeout != 2*time.Second || cfg.PeerRPCTimeout != 500*time.Millisecond {
		t.Fatalf("unexpected timeouts: lease=%v propose=%v rpc=%v", cfg.LeaderLeaseDuration, cfg.ProposeTimeout, cfg.PeerRPCTimeout)
	}
	if cfg.SnapshotThreshold != 25000 || cfg.WALSegmentBytes != 16*1024*1024 || cfg.WALEntryCacheSize != 4096 || cfg.WALSync != "none" {
		t.Fatalf("unexpected storage values: snap=%d seg=%d cache=%d sync=%s", cfg.SnapshotThreshold, cfg.WALSegmentBytes, cfg.WALEntryCacheSize, cfg.WALSync)
	}
	if cfg.WatcherHistorySize != 100000 || cfg.WatcherMaxWatchers != 5000 || cfg.WatcherChanCap != 512 {
		t.Fatalf("unexpected watcher values: hist=%d max=%d chan=%d", cfg.WatcherHistorySize, cfg.WatcherMaxWatchers, cfg.WatcherChanCap)
	}

	// 2. Env overrides File, and CLI overrides Env
	t.Setenv("KAIRO_PROPOSE_TIMEOUT", "3s")
	t.Setenv("KAIRO_PEER_RPC_TIMEOUT", "750ms")
	t.Setenv("KAIRO_WAL_SYNC", "always")

	cfg2, err := ResolveConfig(ConfigFlags{
		ConfigPath:     yamlPath,
		ProposeTimeout: 5 * time.Second,
		PreVote:        true,
		SetFlags: map[string]bool{
			"propose-timeout": true,
			"pre-vote":        true,
		},
	})
	if err != nil {
		t.Fatalf("ResolveConfig precedence failed: %v", err)
	}
	if cfg2.ProposeTimeout != 5*time.Second {
		t.Fatalf("CLI flag did not override env: got %v, want 5s", cfg2.ProposeTimeout)
	}
	if cfg2.PeerRPCTimeout != 750*time.Millisecond {
		t.Fatalf("Env did not override file: got %v, want 750ms", cfg2.PeerRPCTimeout)
	}
	if cfg2.WALSync != "always" || !cfg2.PreVote {
		t.Fatalf("expected WALSync=always and PreVote=true, got sync=%s preVote=%v", cfg2.WALSync, cfg2.PreVote)
	}
}

func TestResolveConfigJSONAndUnknownFieldRejection(t *testing.T) {
	dir := t.TempDir()

	// Valid JSON config
	jsonPath := filepath.Join(dir, "kairo.json")
	if err := os.WriteFile(jsonPath, []byte(`{"id": 3, "raft": {"snapshot_threshold": 50000}}`), 0644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	cfg, err := ResolveConfig(ConfigFlags{ConfigPath: jsonPath, SetFlags: map[string]bool{}})
	if err != nil {
		t.Fatalf("ResolveConfig from JSON failed: %v", err)
	}
	if cfg.NodeID != 3 || cfg.SnapshotThreshold != 50000 {
		t.Fatalf("unexpected JSON config values: id=%d snap=%d", cfg.NodeID, cfg.SnapshotThreshold)
	}

	// Unknown key must fail fast
	badPath := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(badPath, []byte("nonexistent_key: 123\n"), 0644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if _, err := ResolveConfig(ConfigFlags{ConfigPath: badPath, SetFlags: map[string]bool{}}); err == nil {
		t.Fatal("expected unknown YAML field to fail fast, got nil")
	}
}

func TestValidateConfigFailFast(t *testing.T) {
	base, err := ResolveConfig(ConfigFlags{SetFlags: map[string]bool{}})
	if err != nil {
		t.Fatalf("default ResolveConfig failed: %v", err)
	}

	// election_ticks <= heartbeat_ticks
	bad1 := base
	bad1.ElectionTicks = 2
	bad1.HeartbeatTicks = 2
	if err := ValidateConfig(bad1); err == nil {
		t.Fatal("expected error for election_ticks <= heartbeat_ticks")
	}

	// leader_lease_duration >= minElectionTimeout (10 * 50ms = 500ms)
	bad2 := base
	bad2.LeaderLeaseDuration = 500 * time.Millisecond
	if err := ValidateConfig(bad2); err == nil {
		t.Fatal("expected error for leader_lease_duration >= minElectionTimeout")
	}

	// invalid wal_sync
	bad3 := base
	bad3.WALSync = "maybe"
	if err := ValidateConfig(bad3); err == nil {
		t.Fatal("expected error for invalid wal_sync")
	}
}
