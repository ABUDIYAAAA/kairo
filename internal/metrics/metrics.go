package metrics

import (
	"fmt"
	"io"
	"runtime"
	"sync/atomic"
)

// Global lock-free counters and gauges updated on hot paths with zero allocations.
var (
	// Auth & security signals
	AuthFailuresTotal    atomic.Uint64
	AuthRateLimitedTotal atomic.Uint64
	AuthSaturatedTotal   atomic.Uint64
	AuthArgon2Inflight   atomic.Int64

	// Raft election signals
	RaftElectionsTotal atomic.Uint64

	// WAL persistence signals
	WALAppendsTotal    atomic.Uint64
	WALFsyncCountTotal atomic.Uint64
	WALFsyncDurationNs atomic.Uint64

	// KRP1 binary wire signals
	KRP1RequestsTotal    atomic.Uint64
	KRP1ActiveConns      atomic.Int64
	HTTPRequestsTotal    atomic.Uint64
	HTTPRequestErrors    atomic.Uint64
	HTTPRequestLatencyNs atomic.Uint64
)

// NodeSnapshot captures live per-node Raft and state machine gauges for /metrics exposition.
type NodeSnapshot struct {
	NodeID           int
	Role             string
	Term             uint64
	LeaderID         int
	CommitIndex      uint64
	LastApplied      uint64
	Revision         uint64
	UsedMemoryBytes  int64
	MaxMemoryBytes   int64
	AvgCommitNs      int64
	MaxCommitNs      int64
	TotalCommits     uint64
	AvgApplyNs       int64
	MaxApplyNs       int64
	TotalApplies     uint64
	PeerHealth       map[int]bool
}

// WritePrometheus writes all Kairo metrics in standard Prometheus text exposition format (0.0.4).
func WritePrometheus(w io.Writer, snap *NodeSnapshot) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	if snap != nil {
		fmt.Fprintf(w, "# HELP kairo_raft_term Current Raft term.\n# TYPE kairo_raft_term gauge\nkairo_raft_term{node_id=\"%d\"} %d\n", snap.NodeID, snap.Term)
		fmt.Fprintf(w, "# HELP kairo_raft_is_leader 1 if this node is currently the Raft leader.\n# TYPE kairo_raft_is_leader gauge\n")
		isLeader := 0
		if snap.Role == "Leader" {
			isLeader = 1
		}
		fmt.Fprintf(w, "kairo_raft_is_leader{node_id=\"%d\"} %d\n", snap.NodeID, isLeader)
		fmt.Fprintf(w, "# HELP kairo_raft_commit_index Highest committed Raft log index.\n# TYPE kairo_raft_commit_index gauge\nkairo_raft_commit_index{node_id=\"%d\"} %d\n", snap.NodeID, snap.CommitIndex)
		fmt.Fprintf(w, "# HELP kairo_raft_last_applied Highest applied Raft log index.\n# TYPE kairo_raft_last_applied gauge\nkairo_raft_last_applied{node_id=\"%d\"} %d\n", snap.NodeID, snap.LastApplied)
		var lag uint64
		if snap.CommitIndex > snap.LastApplied {
			lag = snap.CommitIndex - snap.LastApplied
		}
		fmt.Fprintf(w, "# HELP kairo_raft_apply_lag Unapplied committed entries (commit_index - last_applied).\n# TYPE kairo_raft_apply_lag gauge\nkairo_raft_apply_lag{node_id=\"%d\"} %d\n", snap.NodeID, lag)
		fmt.Fprintf(w, "# HELP kairo_raft_commits_total Total Raft proposals committed.\n# TYPE kairo_raft_commits_total counter\nkairo_raft_commits_total{node_id=\"%d\"} %d\n", snap.NodeID, snap.TotalCommits)
		fmt.Fprintf(w, "# HELP kairo_raft_applies_total Total state machine applies.\n# TYPE kairo_raft_applies_total counter\nkairo_raft_applies_total{node_id=\"%d\"} %d\n", snap.NodeID, snap.TotalApplies)
		fmt.Fprintf(w, "# HELP kairo_raft_commit_latency_avg_seconds Average Raft commit latency in seconds.\n# TYPE kairo_raft_commit_latency_avg_seconds gauge\nkairo_raft_commit_latency_avg_seconds{node_id=\"%d\"} %.9f\n", snap.NodeID, float64(snap.AvgCommitNs)/1e9)
		fmt.Fprintf(w, "# HELP kairo_raft_commit_latency_max_seconds Max Raft commit latency in seconds.\n# TYPE kairo_raft_commit_latency_max_seconds gauge\nkairo_raft_commit_latency_max_seconds{node_id=\"%d\"} %.9f\n", snap.NodeID, float64(snap.MaxCommitNs)/1e9)
		fmt.Fprintf(w, "# HELP kairo_raft_apply_latency_avg_seconds Average state machine apply latency in seconds.\n# TYPE kairo_raft_apply_latency_avg_seconds gauge\nkairo_raft_apply_latency_avg_seconds{node_id=\"%d\"} %.9f\n", snap.NodeID, float64(snap.AvgApplyNs)/1e9)
		fmt.Fprintf(w, "# HELP kairo_raft_apply_latency_max_seconds Max state machine apply latency in seconds.\n# TYPE kairo_raft_apply_latency_max_seconds gauge\nkairo_raft_apply_latency_max_seconds{node_id=\"%d\"} %.9f\n", snap.NodeID, float64(snap.MaxApplyNs)/1e9)
		fmt.Fprintf(w, "# HELP kairo_kv_revision Current monotonic KV state machine revision.\n# TYPE kairo_kv_revision gauge\nkairo_kv_revision{node_id=\"%d\"} %d\n", snap.NodeID, snap.Revision)
		fmt.Fprintf(w, "# HELP kairo_memory_used_bytes Tracked in-memory KV store footprint in bytes.\n# TYPE kairo_memory_used_bytes gauge\nkairo_memory_used_bytes{node_id=\"%d\"} %d\n", snap.NodeID, snap.UsedMemoryBytes)
		fmt.Fprintf(w, "# HELP kairo_memory_max_bytes Configured memory limit in bytes (0 = unlimited).\n# TYPE kairo_memory_max_bytes gauge\nkairo_memory_max_bytes{node_id=\"%d\"} %d\n", snap.NodeID, snap.MaxMemoryBytes)
		if len(snap.PeerHealth) > 0 {
			fmt.Fprintf(w, "# HELP kairo_raft_peer_healthy Peer heartbeat health (1 = healthy, 0 = unhealthy).\n# TYPE kairo_raft_peer_healthy gauge\n")
			for peerID, ok := range snap.PeerHealth {
				v := 0
				if ok {
					v = 1
				}
				fmt.Fprintf(w, "kairo_raft_peer_healthy{node_id=\"%d\",peer_id=\"%d\"} %d\n", snap.NodeID, peerID, v)
			}
		}
	}

	fmt.Fprintf(w, "# HELP kairo_raft_elections_total Total Raft elections started.\n# TYPE kairo_raft_elections_total counter\nkairo_raft_elections_total %d\n", RaftElectionsTotal.Load())
	fmt.Fprintf(w, "# HELP kairo_wal_appends_total Total WAL append calls.\n# TYPE kairo_wal_appends_total counter\nkairo_wal_appends_total %d\n", WALAppendsTotal.Load())
	fmt.Fprintf(w, "# HELP kairo_wal_fsync_count_total Total WAL fsync calls.\n# TYPE kairo_wal_fsync_count_total counter\nkairo_wal_fsync_count_total %d\n", WALFsyncCountTotal.Load())
	fmt.Fprintf(w, "# HELP kairo_wal_fsync_duration_seconds_total Cumulative WAL fsync duration in seconds.\n# TYPE kairo_wal_fsync_duration_seconds_total counter\nkairo_wal_fsync_duration_seconds_total %.9f\n", float64(WALFsyncDurationNs.Load())/1e9)

	fmt.Fprintf(w, "# HELP kairo_auth_failures_total Total failed authentication attempts.\n# TYPE kairo_auth_failures_total counter\nkairo_auth_failures_total %d\n", AuthFailuresTotal.Load())
	fmt.Fprintf(w, "# HELP kairo_auth_rate_limited_total Total requests rejected by auth rate limiting.\n# TYPE kairo_auth_rate_limited_total counter\nkairo_auth_rate_limited_total %d\n", AuthRateLimitedTotal.Load())
	fmt.Fprintf(w, "# HELP kairo_auth_saturated_total Total requests rejected with AUTH_SATURATED (429).\n# TYPE kairo_auth_saturated_total counter\nkairo_auth_saturated_total %d\n", AuthSaturatedTotal.Load())
	fmt.Fprintf(w, "# HELP kairo_auth_argon2_inflight Current in-flight Argon2id password derivations.\n# TYPE kairo_auth_argon2_inflight gauge\nkairo_auth_argon2_inflight %d\n", AuthArgon2Inflight.Load())

	fmt.Fprintf(w, "# HELP kairo_http_requests_total Total HTTP requests handled.\n# TYPE kairo_http_requests_total counter\nkairo_http_requests_total %d\n", HTTPRequestsTotal.Load())
	fmt.Fprintf(w, "# HELP kairo_http_request_errors_total Total HTTP 5xx responses.\n# TYPE kairo_http_request_errors_total counter\nkairo_http_request_errors_total %d\n", HTTPRequestErrors.Load())
	fmt.Fprintf(w, "# HELP kairo_http_request_duration_seconds_total Cumulative HTTP request duration in seconds.\n# TYPE kairo_http_request_duration_seconds_total counter\nkairo_http_request_duration_seconds_total %.9f\n", float64(HTTPRequestLatencyNs.Load())/1e9)

	fmt.Fprintf(w, "# HELP kairo_krp1_requests_total Total KRP1 binary requests handled.\n# TYPE kairo_krp1_requests_total counter\nkairo_krp1_requests_total %d\n", KRP1RequestsTotal.Load())
	fmt.Fprintf(w, "# HELP kairo_krp1_active_connections Current active KRP1 binary TCP connections.\n# TYPE kairo_krp1_active_connections gauge\nkairo_krp1_active_connections %d\n", KRP1ActiveConns.Load())

	fmt.Fprintf(w, "# HELP kairo_go_goroutines Number of active goroutines.\n# TYPE kairo_go_goroutines gauge\nkairo_go_goroutines %d\n", runtime.NumGoroutine())
	fmt.Fprintf(w, "# HELP kairo_go_memstats_alloc_bytes Current Go heap bytes allocated.\n# TYPE kairo_go_memstats_alloc_bytes gauge\nkairo_go_memstats_alloc_bytes %d\n", ms.Alloc)
	fmt.Fprintf(w, "# HELP kairo_go_memstats_sys_bytes Total bytes of memory obtained from OS.\n# TYPE kairo_go_memstats_sys_bytes gauge\nkairo_go_memstats_sys_bytes %d\n", ms.Sys)
}
