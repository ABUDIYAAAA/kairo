package api_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/api"
	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
)

func TestObservabilityMetricsPprofAndTraceparent(t *testing.T) {
	srv, err := raft.NewRaftServer(raft.ServerConfig{
		ID:         1,
		Addr:       "127.0.0.1:0",
		ClientAddr: "127.0.0.1:0",
		Storage:    storage.NewMemoryStorage(),
	})
	if err != nil {
		t.Fatalf("NewRaftServer failed: %v", err)
	}
	defer srv.Stop()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && srv.Role() != state.Leader {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.Role() != state.Leader {
		t.Fatal("failed to elect single-node leader")
	}

	mgr := auth.NewStaticManager("admin", "secret")
	if err := mgr.UpsertUser("viewer", "view-pw", auth.RoleReadOnly, []string{"app/"}); err != nil {
		t.Fatalf("UpsertUser viewer: %v", err)
	}

	ts := httptest.NewServer(api.NewHandler(srv, mgr))
	defer ts.Close()

	// 1. GET /metrics with W3C traceparent propagation.
	const incomingTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/metrics", nil)
	req.SetBasicAuth("admin", "secret")
	req.Header.Set("traceparent", "00-"+incomingTraceID+"-00f067aa0ba902b7-01")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK on /metrics, got %d", resp.StatusCode)
	}
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/plain; version=0.0.4") {
		t.Fatalf("unexpected Content-Type: %q", resp.Header.Get("Content-Type"))
	}
	outTP := resp.Header.Get("traceparent")
	if !strings.HasPrefix(outTP, "00-"+incomingTraceID+"-") {
		t.Fatalf("expected propagated W3C traceparent with traceID %s, got %q", incomingTraceID, outTP)
	}

	body := string(bodyBytes)
	for _, metricName := range []string{
		"kairo_raft_term",
		"kairo_raft_is_leader",
		"kairo_raft_commit_index",
		"kairo_raft_last_applied",
		"kairo_raft_apply_lag",
		"kairo_raft_elections_total",
		"kairo_wal_fsync_duration_seconds_total",
		"kairo_auth_saturated_total",
		"kairo_auth_argon2_inflight",
		"kairo_memory_used_bytes",
		"kairo_http_requests_total",
		"kairo_krp1_active_connections",
		"kairo_go_goroutines",
	} {
		if !strings.Contains(body, metricName) {
			t.Fatalf("missing expected Prometheus metric %q in /metrics output", metricName)
		}
	}

	// 2. /debug/pprof/ must be forbidden (403) for non-admin users and 200 OK for admin.
	reqViewer, _ := http.NewRequest(http.MethodGet, ts.URL+"/debug/pprof/", nil)
	reqViewer.SetBasicAuth("viewer", "view-pw")
	respViewer, err := http.DefaultClient.Do(reqViewer)
	if err != nil {
		t.Fatalf("GET /debug/pprof/ as viewer failed: %v", err)
	}
	respViewer.Body.Close()
	if respViewer.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden for non-admin on /debug/pprof/, got %d", respViewer.StatusCode)
	}

	reqAdmin, _ := http.NewRequest(http.MethodGet, ts.URL+"/debug/pprof/", nil)
	reqAdmin.SetBasicAuth("admin", "secret")
	respAdmin, err := http.DefaultClient.Do(reqAdmin)
	if err != nil {
		t.Fatalf("GET /debug/pprof/ as admin failed: %v", err)
	}
	respAdmin.Body.Close()
	if respAdmin.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK for admin on /debug/pprof/, got %d", respAdmin.StatusCode)
	}
}
