package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/api"
	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
	"github.com/ABUDIYAAAA/kairo/internal/transport"
	"github.com/ABUDIYAAAA/kairo/internal/wire"
	"github.com/ABUDIYAAAA/kairo/pkg/client"
	"github.com/ABUDIYAAAA/kairo/pkg/proxy"
)

type benchCluster struct {
	nodes      map[int]*raft.RaftServer
	transports map[int]*transport.Server
	clients    map[int]*transport.Client
	stores     map[int]*storage.FileStorage
	addrs      map[int]string
}

func startBenchDiskCluster(b *testing.B, n int) *benchCluster {
	b.Helper()
	// Silence noisy info logs during benchmarks
	oldLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})))
	b.Cleanup(func() { slog.SetDefault(oldLogger) })

	rootDir := b.TempDir()
	addrs := make(map[int]string, n)
	listeners := make([]net.Listener, n)
	for i := 1; i <= n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			b.Fatalf("listen: %v", err)
		}
		addrs[i] = ln.Addr().String()
		listeners[i-1] = ln
	}
	for _, ln := range listeners {
		_ = ln.Close()
	}

	c := &benchCluster{
		nodes:      make(map[int]*raft.RaftServer, n),
		transports: make(map[int]*transport.Server, n),
		clients:    make(map[int]*transport.Client, n),
		stores:     make(map[int]*storage.FileStorage, n),
		addrs:      addrs,
	}

	for i := 1; i <= n; i++ {
		peers := make(map[int]string, n-1)
		for j := 1; j <= n; j++ {
			if j != i {
				peers[j] = addrs[j]
			}
		}
		fs, err := storage.OpenFileStorage(filepath.Join(rootDir, fmt.Sprintf("node%d", i)))
		if err != nil {
			b.Fatalf("OpenFileStorage: %v", err)
		}
		trClient := transport.NewClient(500 * time.Millisecond)
		rs, err := raft.NewRaftServer(raft.ServerConfig{
			ID:             i,
			Addr:           addrs[i],
			Peers:          peers,
			Storage:        fs,
			Transport:      trClient,
			ProposeTimeout: 5 * time.Second,
		})
		if err != nil {
			b.Fatalf("NewRaftServer: %v", err)
		}
		srv, err := transport.NewServer(addrs[i], rs)
		if err != nil {
			b.Fatalf("transport.NewServer: %v", err)
		}
		c.stores[i] = fs
		c.clients[i] = trClient
		c.nodes[i] = rs
		c.transports[i] = srv
	}

	b.Cleanup(func() {
		for _, srv := range c.transports {
			_ = srv.Close()
		}
		for _, rs := range c.nodes {
			rs.Stop()
		}
		for _, cl := range c.clients {
			_ = cl.Close()
		}
		for _, fs := range c.stores {
			_ = fs.Close()
		}
	})

	return c
}

func (c *benchCluster) waitLeader(b *testing.B, timeout time.Duration) int {
	b.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for id, n := range c.nodes {
			if n.Role() == state.Leader {
				// Ensure leader has committed an entry in its term
				if _, err := n.Put("__bench_init__", "ok"); err == nil {
					return id
				}
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	b.Fatalf("no leader elected within %v", timeout)
	return 0
}

// BenchmarkCluster3NodeWriteFsync measures 3-node Raft write throughput with strict fsync durability.
func BenchmarkCluster3NodeWriteFsync(b *testing.B) {
	c := startBenchDiskCluster(b, 3)
	leaderID := c.waitLeader(b, 5*time.Second)
	leader := c.nodes[leaderID]

	var seq atomic.Uint64
	b.ResetTimer()
	b.SetParallelism(16)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := seq.Add(1)
			key := "k-" + strconv.FormatUint(n&1023, 10)
			if _, err := leader.Put(key, "value-payload-0123456789abcdef"); err != nil {
				b.Errorf("Put failed: %v", err)
				return
			}
		}
	})
	b.StopTimer()
	opsPerSec := float64(b.N) / b.Elapsed().Seconds()
	b.ReportMetric(opsPerSec, "ops/sec")
}

// BenchmarkCluster3NodeLinearizableReadLeader measures concurrent linearizable reads on the leader.
func BenchmarkCluster3NodeLinearizableReadLeader(b *testing.B) {
	c := startBenchDiskCluster(b, 3)
	leaderID := c.waitLeader(b, 5*time.Second)
	leader := c.nodes[leaderID]

	for i := 0; i < 64; i++ {
		if _, err := leader.Put("rk-"+strconv.Itoa(i), "read-value-payload-0123456789"); err != nil {
			b.Fatalf("seed Put: %v", err)
		}
	}

	var seq atomic.Uint64
	b.ResetTimer()
	b.SetParallelism(16)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := seq.Add(1)
			key := "rk-" + strconv.FormatUint(n&63, 10)
			if _, err := leader.ExecuteOrForwardLinearizableGet(key); err != nil {
				b.Errorf("LinearizableGet failed: %v", err)
				return
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/sec")
}

// BenchmarkProxyMixedWorkload measures end-to-end 80% Read / 20% Write throughput via Proxy + Client SDK.
func BenchmarkProxyMixedWorkload(b *testing.B) {
	c := startBenchDiskCluster(b, 3)
	leaderID := c.waitLeader(b, 5*time.Second)
	leader := c.nodes[leaderID]

	for i := 0; i < 64; i++ {
		if _, err := leader.Put("pk-"+strconv.Itoa(i), "proxy-value-payload-0123456789"); err != nil {
			b.Fatalf("seed Put: %v", err)
		}
	}

	httpServers := make([]*httptest.Server, 3)
	endpoints := make([]string, 3)
	for i := 1; i <= 3; i++ {
		srv := httptest.NewServer(api.NewHandler(c.nodes[i]))
		httpServers[i-1] = srv
		endpoints[i-1] = srv.URL
	}
	b.Cleanup(func() {
		for _, s := range httpServers {
			s.Close()
		}
	})

	tracker, err := proxy.NewClusterTracker(endpoints, 100*time.Millisecond)
	if err != nil {
		b.Fatalf("NewClusterTracker: %v", err)
	}
	b.Cleanup(func() { tracker.Close() })
	tracker.Start()
	time.Sleep(200 * time.Millisecond)

	proxySrv := httptest.NewServer(proxy.NewRouter(tracker))
	b.Cleanup(func() { proxySrv.Close() })

	cli, err := client.New(client.Config{
		Endpoints:      []string{proxySrv.URL},
		RequestTimeout: 5 * time.Second,
	})
	if err != nil {
		b.Fatalf("client.New: %v", err)
	}
	b.Cleanup(func() { _ = cli.Close() })

	ctx := context.Background()
	var seq atomic.Uint64
	b.ResetTimer()
	b.SetParallelism(16)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := seq.Add(1)
			key := "pk-" + strconv.FormatUint(n&63, 10)
			if n%5 == 0 {
				if _, err := cli.Put(ctx, key, "updated-proxy-value-0123456789"); err != nil {
					b.Errorf("proxy Put failed: %v", err)
					return
				}
			} else {
				if _, err := cli.Get(ctx, key); err != nil {
					b.Errorf("proxy Get failed: %v", err)
					return
				}
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/sec")
}

// BenchmarkStorageWALAppend measures batched WAL Append with fsync.
func BenchmarkStorageWALAppend(b *testing.B) {
	for _, batchSize := range []int{1, 16, 128} {
		b.Run(fmt.Sprintf("batch=%d", batchSize), func(b *testing.B) {
			fs, err := storage.OpenFileStorage(b.TempDir())
			if err != nil {
				b.Fatalf("OpenFileStorage: %v", err)
			}
			b.Cleanup(func() { _ = fs.Close() })

			payload := []byte(`{"op":"PUT","key":"bench-key","value":"bench-value-payload-0123456789"}`)
			batch := make([]storage.LogEntry, batchSize)
			var idx uint64 = 1

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j := 0; j < batchSize; j++ {
					batch[j] = storage.LogEntry{Index: idx, Term: 1, Data: payload}
					idx++
				}
				if err := fs.Append(batch...); err != nil {
					b.Fatalf("Append: %v", err)
				}
			}
			b.StopTimer()
			totalEntries := float64(b.N * batchSize)
			b.ReportMetric(totalEntries/b.Elapsed().Seconds(), "entries/sec")
		})
	}
}

// BenchmarkKVStoreReadWrite measures parallel KVStore.Get and Apply throughput.
func BenchmarkKVStoreReadWrite(b *testing.B) {
	kv := state.NewKVStore()
	for i := 0; i < 1024; i++ {
		kv.Put("k-"+strconv.Itoa(i), "value-payload-0123456789abcdef")
	}

	b.Run("ParallelGet", func(b *testing.B) {
		var seq atomic.Uint64
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				n := seq.Add(1)
				_, _ = kv.Get("k-" + strconv.FormatUint(n&1023, 10))
			}
		})
		b.StopTimer()
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/sec")
	})

	b.Run("ApplyJSON", func(b *testing.B) {
		cmdBytes, _ := json.Marshal(state.Command{
			Op:    state.OpPut,
			Key:   "k-1",
			Value: "value-payload-0123456789abcdef",
		})
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := kv.Apply(cmdBytes); err != nil {
				b.Fatalf("Apply: %v", err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/sec")
	})
}

type noopRaftHandler struct{}

func (noopRaftHandler) RequestVote(_ *transport.RequestVoteArgs, reply *transport.RequestVoteReply) error {
	reply.Term = 1
	reply.VoteGranted = true
	return nil
}
func (noopRaftHandler) AppendEntries(args *transport.AppendEntriesArgs, reply *transport.AppendEntriesReply) error {
	reply.Term = args.Term
	reply.Success = true
	reply.MatchIndex = args.PrevLogIndex + uint64(len(args.Entries))
	return nil
}
func (noopRaftHandler) InstallSnapshot(args *transport.InstallSnapshotArgs, reply *transport.InstallSnapshotReply) error {
	reply.Term = args.Term
	return nil
}
func (noopRaftHandler) ClientForward(_ *transport.ClientForwardArgs, reply *transport.ClientForwardReply) error {
	reply.Status = "ok"
	return nil
}

// BenchmarkTransportAppendEntries measures peer-to-peer AppendEntries RPC throughput.
func BenchmarkTransportAppendEntries(b *testing.B) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	srv, err := transport.NewServer(addr, noopRaftHandler{})
	if err != nil {
		b.Fatalf("NewServer: %v", err)
	}
	b.Cleanup(func() { _ = srv.Close() })

	cl := transport.NewClient(2 * time.Second)
	b.Cleanup(func() { _ = cl.Close() })

	entries := make([]storage.LogEntry, 16)
	for i := range entries {
		entries[i] = storage.LogEntry{
			Index: uint64(i + 1),
			Term:  1,
			Data:  []byte(`{"op":"PUT","key":"k-1","value":"value-payload-0123456789abcdef"}`),
		}
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		args := transport.AppendEntriesArgs{
			Term:         1,
			LeaderId:     1,
			PrevLogIndex: 0,
			PrevLogTerm:  0,
			Entries:      entries,
			LeaderCommit: 16,
		}
		var reply transport.AppendEntriesReply
		for pb.Next() {
			if err := cl.AppendEntries(addr, &args, &reply); err != nil {
				b.Errorf("AppendEntries: %v", err)
				return
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "rpcs/sec")
}

// BenchmarkBinaryClientLinearizableRead measures end-to-end linearizable GETs over the new multiplexed binary TCP protocol.
func BenchmarkBinaryClientLinearizableRead(b *testing.B) {
	c := startBenchDiskCluster(b, 3)
	leaderID := c.waitLeader(b, 5*time.Second)
	leader := c.nodes[leaderID]

	for i := 0; i < 64; i++ {
		if _, err := leader.Put("bk-"+strconv.Itoa(i), "binary-value-payload-0123456789"); err != nil {
			b.Fatalf("seed Put: %v", err)
		}
	}

	binSrv, err := wire.NewServer("127.0.0.1:0", leader, nil)
	if err != nil {
		b.Fatalf("wire.NewServer: %v", err)
	}
	b.Cleanup(func() { _ = binSrv.Close() })

	cli, err := client.New(client.Config{
		BinaryEndpoints: []string{binSrv.Addr()},
		RequestTimeout:  5 * time.Second,
	})
	if err != nil {
		b.Fatalf("client.New: %v", err)
	}
	b.Cleanup(func() { _ = cli.Close() })

	ctx := context.Background()
	var seq atomic.Uint64
	b.ResetTimer()
	b.SetParallelism(16)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := seq.Add(1)
			key := "bk-" + strconv.FormatUint(n&63, 10)
			if _, err := cli.Get(ctx, key); err != nil {
				b.Errorf("binary Get failed: %v", err)
				return
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/sec")
}

// BenchmarkBinaryClientMixedWorkload measures 80% Read / 20% Write over the new multiplexed binary TCP protocol.
func BenchmarkBinaryClientMixedWorkload(b *testing.B) {
	c := startBenchDiskCluster(b, 3)
	leaderID := c.waitLeader(b, 5*time.Second)
	leader := c.nodes[leaderID]

	for i := 0; i < 64; i++ {
		if _, err := leader.Put("bm-"+strconv.Itoa(i), "binary-value-payload-0123456789"); err != nil {
			b.Fatalf("seed Put: %v", err)
		}
	}

	binSrv, err := wire.NewServer("127.0.0.1:0", leader, nil)
	if err != nil {
		b.Fatalf("wire.NewServer: %v", err)
	}
	b.Cleanup(func() { _ = binSrv.Close() })

	cli, err := client.New(client.Config{
		BinaryEndpoints: []string{binSrv.Addr()},
		RequestTimeout:  5 * time.Second,
	})
	if err != nil {
		b.Fatalf("client.New: %v", err)
	}
	b.Cleanup(func() { _ = cli.Close() })

	ctx := context.Background()
	var seq atomic.Uint64
	b.ResetTimer()
	b.SetParallelism(16)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := seq.Add(1)
			key := "bm-" + strconv.FormatUint(n&63, 10)
			if n%5 == 0 {
				if _, err := cli.Put(ctx, key, "updated-binary-value-0123456789"); err != nil {
					b.Errorf("binary Put failed: %v", err)
					return
				}
			} else {
				if _, err := cli.Get(ctx, key); err != nil {
					b.Errorf("binary Get failed: %v", err)
					return
				}
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/sec")
}
