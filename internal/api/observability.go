package api

import (
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"strings"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/metrics"
)

type metricsBackend interface {
	CommitIndex() uint64
	LastApplied() uint64
	LatencyMetrics() (avgCommit, maxCommit time.Duration, totalCommits uint64, avgApply, maxApply time.Duration, totalApplies uint64)
}

func registerObservabilityRoutes(mux *http.ServeMux, rs NodeBackend) {
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, "GET required")
			return
		}
		var snap *metrics.NodeSnapshot
		if rs != nil {
			usedMem, maxMem, _ := rs.MemoryStats()
			s := &metrics.NodeSnapshot{
				NodeID:          rs.ID(),
				Role:            string(rs.Role()),
				Term:            rs.Term(),
				LeaderID:        rs.Leader(),
				Revision:        rs.Revision(),
				UsedMemoryBytes: usedMem,
				MaxMemoryBytes:  maxMem,
				PeerHealth:      rs.PeerHealth(),
			}
			if mb, ok := rs.(metricsBackend); ok {
				s.CommitIndex = mb.CommitIndex()
				s.LastApplied = mb.LastApplied()
				avgC, maxC, totC, avgA, maxA, totA := mb.LatencyMetrics()
				s.AvgCommitNs = avgC.Nanoseconds()
				s.MaxCommitNs = maxC.Nanoseconds()
				s.TotalCommits = totC
				s.AvgApplyNs = avgA.Nanoseconds()
				s.MaxApplyNs = maxA.Nanoseconds()
				s.TotalApplies = totA
			}
			snap = s
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		metrics.WritePrometheus(w, snap)
	})

	adminPprof := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if u := auth.UserFromContext(r.Context()); u != nil && !u.CanAdmin() {
				writeForbidden(w, r, "pprof", r.URL.Path)
				return
			}
			h(w, r)
		}
	}

	mux.HandleFunc("/debug/pprof/", adminPprof(pprof.Index))
	mux.HandleFunc("/debug/pprof/cmdline", adminPprof(pprof.Cmdline))
	mux.HandleFunc("/debug/pprof/profile", adminPprof(pprof.Profile))
	mux.HandleFunc("/debug/pprof/symbol", adminPprof(pprof.Symbol))
	mux.HandleFunc("/debug/pprof/trace", adminPprof(pprof.Trace))
}

// parseOrGenerateTraceparent parses an incoming W3C traceparent header (00-<traceID>-<parentSpanID>-<flags>)
// or generates a fresh trace ID, always minting a new 16-hex-char span ID for this node hop.
func parseOrGenerateTraceparent(incoming string) (traceID, spanID, header string) {
	parts := strings.Split(strings.TrimSpace(incoming), "-")
	if len(parts) == 4 && len(parts[1]) == 32 && len(parts[2]) == 16 {
		traceID = parts[1]
	} else {
		var tb [16]byte
		_, _ = rand.Read(tb[:])
		traceID = hex.EncodeToString(tb[:])
	}
	var sb [8]byte
	_, _ = rand.Read(sb[:])
	spanID = hex.EncodeToString(sb[:])
	return traceID, spanID, "00-" + traceID + "-" + spanID + "-01"
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Flush() {
	if f, ok := sr.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func tracingAndMetricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceID, spanID, tp := parseOrGenerateTraceparent(r.Header.Get("traceparent"))
		w.Header().Set("traceparent", tp)

		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)

		dur := time.Since(start)
		metrics.HTTPRequestsTotal.Add(1)
		metrics.HTTPRequestLatencyNs.Add(uint64(dur.Nanoseconds()))
		if rec.status >= 500 {
			metrics.HTTPRequestErrors.Add(1)
			slog.Warn("http span error",
				slog.String("trace_id", traceID),
				slog.String("span_id", spanID),
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", rec.status),
				slog.Float64("duration_ms", float64(dur.Microseconds())/1000.0),
			)
		}
	})
}
