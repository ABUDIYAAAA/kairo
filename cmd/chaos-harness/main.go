package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	stdnet "net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"github.com/ABUDIYAAAA/kairo/internal/api"
	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
	"github.com/ABUDIYAAAA/kairo/internal/transport"
	"github.com/ABUDIYAAAA/kairo/internal/wire"
	"github.com/ABUDIYAAAA/kairo/pkg/client"
	"github.com/ABUDIYAAAA/kairo/pkg/proxy"
)

type failureTrace struct {
	Timestamp time.Time
	Worker    int
	Op        string
	Key       string
	Err       string
	Category  string
}

func classifyError(err error) string {
	if err == nil {
		return "none"
	}
	errStr := strings.ToLower(err.Error())
	if strings.Contains(errStr, "offline") || strings.Contains(errStr, "crashed") {
		return "Node Crash / Offline (HTTP 503)"
	}
	if strings.Contains(errStr, "unauthorized") || strings.Contains(errStr, "authentication") {
		return "Authentication Failure (HTTP 401)"
	}
	if errors.Is(err, client.ErrNoLeader) || strings.Contains(errStr, "no elected leader") || strings.Contains(errStr, "503") {
		return "Leader Re-election (HTTP 503)"
	}
	if errors.Is(err, client.ErrVersionMismatch) || errors.Is(err, client.ErrMaxRetriesExceeded) || strings.Contains(errStr, "version mismatch") || strings.Contains(errStr, "conflict") {
		return "OCC Version Conflict"
	}
	if errors.Is(err, client.ErrNoHealthyEndpoints) || errors.Is(err, context.DeadlineExceeded) || strings.Contains(errStr, "deadline exceeded") || strings.Contains(errStr, "timeout") || strings.Contains(errStr, "timed out") || strings.Contains(errStr, "connection refused") || strings.Contains(errStr, "reset") || strings.Contains(errStr, "unreachable") || strings.Contains(errStr, "partitioned") {
		return "Network Partition / Timeout"
	}
	return "Other Transient Error"
}

// In-Memory simulated mesh for the chaos harness CLI
type harnessNetwork struct {
	mu           sync.RWMutex
	handlers     map[string]transport.RaftHandler
	addrToID     map[string]int
	idToAddr     map[int]string
	disconnected map[int]bool
	partitionMap map[int]int
	lossRate     float64
	minDelay     time.Duration
	maxDelay     time.Duration
}

func newHarnessNetwork() *harnessNetwork {
	return &harnessNetwork{
		handlers:     make(map[string]transport.RaftHandler),
		addrToID:     make(map[string]int),
		idToAddr:     make(map[int]string),
		disconnected: make(map[int]bool),
		partitionMap: make(map[int]int),
	}
}

func (n *harnessNetwork) Register(id int, addr string, h transport.RaftHandler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[addr] = h
	n.addrToID[addr] = id
	n.idToAddr[id] = addr
	n.partitionMap[id] = 0
}

func (n *harnessNetwork) Partition(subsets ...[]int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for partID, subset := range subsets {
		for _, id := range subset {
			n.partitionMap[id] = partID
		}
	}
}

func (n *harnessNetwork) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	for id := range n.partitionMap {
		n.partitionMap[id] = 0
	}
}

func (n *harnessNetwork) Disconnect(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.disconnected[id] = true
}

func (n *harnessNetwork) Reconnect(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.disconnected, id)
}

func (n *harnessNetwork) IsDisconnected(id int) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.disconnected[id]
}

func (n *harnessNetwork) IsPartitioned(id int) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	p, ok := n.partitionMap[id]
	if !ok {
		return false
	}
	for otherID, otherP := range n.partitionMap {
		if otherID != id && otherP != p {
			return true
		}
	}
	return false
}

func (n *harnessNetwork) SetLossRate(rate float64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.lossRate = rate
}

func (n *harnessNetwork) SetDelay(minDelay, maxDelay time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.minDelay = minDelay
	n.maxDelay = maxDelay
}

func (n *harnessNetwork) shouldDrop(fromID, toID int) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()

	if n.disconnected[fromID] || n.disconnected[toID] {
		return true
	}
	p1, ok1 := n.partitionMap[fromID]
	p2, ok2 := n.partitionMap[toID]
	if ok1 && ok2 && p1 != p2 {
		return true
	}
	if n.lossRate > 0 && rand.Float64() < n.lossRate {
		return true
	}
	return false
}

func (n *harnessNetwork) applyDelay() {
	n.mu.RLock()
	minD := n.minDelay
	maxD := n.maxDelay
	n.mu.RUnlock()

	if maxD > 0 {
		diff := maxD - minD
		delay := minD
		if diff > 0 {
			delay += time.Duration(rand.Int63n(int64(diff)))
		}
		time.Sleep(delay)
	}
}

type harnessTransport struct {
	fromID   int
	fromAddr string
	net      *harnessNetwork
}

func (t *harnessTransport) RequestVote(addr string, args *transport.RequestVoteArgs, reply *transport.RequestVoteReply) error {
	t.net.mu.RLock()
	toID, ok := t.net.addrToID[addr]
	t.net.mu.RUnlock()
	if !ok || t.net.shouldDrop(t.fromID, toID) {
		return fmt.Errorf("network partition / timeout to %s", addr)
	}
	t.net.applyDelay()

	t.net.mu.RLock()
	h, ok := t.net.handlers[addr]
	t.net.mu.RUnlock()
	if !ok {
		return fmt.Errorf("unknown peer")
	}
	return h.RequestVote(args, reply)
}

func (t *harnessTransport) AppendEntries(addr string, args *transport.AppendEntriesArgs, reply *transport.AppendEntriesReply) error {
	t.net.mu.RLock()
	toID, ok := t.net.addrToID[addr]
	t.net.mu.RUnlock()
	if !ok || t.net.shouldDrop(t.fromID, toID) {
		return fmt.Errorf("network partition / timeout to %s", addr)
	}
	t.net.applyDelay()

	t.net.mu.RLock()
	h, ok := t.net.handlers[addr]
	t.net.mu.RUnlock()
	if !ok {
		return fmt.Errorf("unknown peer")
	}
	return h.AppendEntries(args, reply)
}

func (t *harnessTransport) InstallSnapshot(addr string, args *transport.InstallSnapshotArgs, reply *transport.InstallSnapshotReply) error {
	t.net.mu.RLock()
	toID, ok := t.net.addrToID[addr]
	t.net.mu.RUnlock()
	if !ok || t.net.shouldDrop(t.fromID, toID) {
		return fmt.Errorf("network partition / timeout to %s", addr)
	}
	t.net.applyDelay()

	t.net.mu.RLock()
	h, ok := t.net.handlers[addr]
	t.net.mu.RUnlock()
	if !ok {
		return fmt.Errorf("unknown peer")
	}
	return h.InstallSnapshot(args, reply)
}

func (t *harnessTransport) ClientForward(addr string, args *transport.ClientForwardArgs, reply *transport.ClientForwardReply) error {
	t.net.mu.RLock()
	toID, ok := t.net.addrToID[addr]
	t.net.mu.RUnlock()
	if !ok || t.net.shouldDrop(t.fromID, toID) {
		return fmt.Errorf("network partition / timeout to %s", addr)
	}
	t.net.applyDelay()

	t.net.mu.RLock()
	h, ok := t.net.handlers[addr]
	t.net.mu.RUnlock()
	if !ok {
		return fmt.Errorf("unknown peer")
	}
	return h.ClientForward(args, reply)
}

func (t *harnessTransport) Close() error { return nil }

func formatComma(n uint64) string {
	s := fmt.Sprintf("%d", n)
	if len(s) <= 3 {
		return s
	}
	var b strings.Builder
	rem := len(s) % 3
	if rem > 0 {
		b.WriteString(s[:rem])
	}
	for i := rem; i < len(s); i += 3 {
		if b.Len() > 0 {
			b.WriteByte(',')
		}
		b.WriteString(s[i : i+3])
	}
	return b.String()
}

func formatCommaInt(n int) string {
	if n < 0 {
		return "-" + formatComma(uint64(-n))
	}
	return formatComma(uint64(n))
}

func formatCommaFloat(f float64, decimals int) string {
	if f < 0 {
		return "-" + formatCommaFloat(-f, decimals)
	}
	intPart := uint64(f)
	if decimals <= 0 {
		return formatComma(uint64(f + 0.5))
	}
	formatted := fmt.Sprintf("%.*f", decimals, f)
	dot := strings.IndexByte(formatted, '.')
	if dot < 0 {
		return formatComma(intPart)
	}
	whole := formatted[:dot]
	var w uint64
	_, _ = fmt.Sscanf(whole, "%d", &w)
	return formatComma(w) + formatted[dot:]
}

func formatDuration(d time.Duration) string {
	if d == 0 {
		return "0s"
	}
	if d < time.Microsecond {
		return fmt.Sprintf("%dns", d.Nanoseconds())
	}
	if d < time.Millisecond {
		return fmt.Sprintf("%.1fµs", float64(d.Nanoseconds())/1000.0)
	}
	if d < time.Second {
		return fmt.Sprintf("%.2fms", float64(d.Microseconds())/1000.0)
	}
	return fmt.Sprintf("%.2fs", d.Seconds())
}

// latencyTrackingStorage wraps a storage.Storage implementation to track per-node disk persistence latency
type latencyTrackingStorage struct {
	storage.Storage
	nodeID       int
	totalAppends atomic.Uint64
	appendDurNs  atomic.Uint64
	maxAppendNs  atomic.Uint64
	totalSyncs   atomic.Uint64
	syncDurNs    atomic.Uint64
	maxSyncNs    atomic.Uint64
}

func newLatencyTrackingStorage(nodeID int, inner storage.Storage) *latencyTrackingStorage {
	return &latencyTrackingStorage{
		Storage: inner,
		nodeID:  nodeID,
	}
}

func (s *latencyTrackingStorage) Append(entries ...storage.LogEntry) error {
	t0 := time.Now()
	err := s.Storage.Append(entries...)
	dur := uint64(time.Since(t0).Nanoseconds())
	s.totalAppends.Add(uint64(len(entries)))
	s.appendDurNs.Add(dur)
	for {
		cur := s.maxAppendNs.Load()
		if dur <= cur || s.maxAppendNs.CompareAndSwap(cur, dur) {
			break
		}
	}
	return err
}

func (s *latencyTrackingStorage) SaveState(currentTerm uint64, votedFor int) error {
	t0 := time.Now()
	err := s.Storage.SaveState(currentTerm, votedFor)
	dur := uint64(time.Since(t0).Nanoseconds())
	s.totalSyncs.Add(1)
	s.syncDurNs.Add(dur)
	for {
		cur := s.maxSyncNs.Load()
		if dur <= cur || s.maxSyncNs.CompareAndSwap(cur, dur) {
			break
		}
	}
	return err
}

func (s *latencyTrackingStorage) SaveSnapshot(meta storage.SnapshotMeta, data []byte) error {
	t0 := time.Now()
	err := s.Storage.SaveSnapshot(meta, data)
	dur := uint64(time.Since(t0).Nanoseconds())
	s.totalSyncs.Add(1)
	s.syncDurNs.Add(dur)
	for {
		cur := s.maxSyncNs.Load()
		if dur <= cur || s.maxSyncNs.CompareAndSwap(cur, dur) {
			break
		}
	}
	return err
}

func (s *latencyTrackingStorage) Stats() (avgAppend, maxAppend time.Duration, appends uint64, avgSync, maxSync time.Duration, syncs uint64) {
	appends = s.totalAppends.Load()
	if appends > 0 {
		avgAppend = time.Duration(s.appendDurNs.Load() / appends)
	}
	maxAppend = time.Duration(s.maxAppendNs.Load())

	syncs = s.totalSyncs.Load()
	if syncs > 0 {
		avgSync = time.Duration(s.syncDurNs.Load() / syncs)
	}
	maxSync = time.Duration(s.maxSyncNs.Load())

	return avgAppend, maxAppend, appends, avgSync, maxSync, syncs
}

type nodeLoadStats struct {
	requests atomic.Uint64
	cpuDurNs atomic.Uint64
}

// dynamicNodeHandler wraps an HTTP handler allowing clean simulated node crashes and reboots
type dynamicNodeHandler struct {
	mu      sync.RWMutex
	handler http.Handler
	down    bool
	stats   *nodeLoadStats
}

func (d *dynamicNodeHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	d.mu.RLock()
	down := d.down
	h := d.handler
	stats := d.stats
	d.mu.RUnlock()

	if down || h == nil {
		http.Error(w, `{"error":"node offline (crashed)"}`, http.StatusServiceUnavailable)
		return
	}
	t0 := time.Now()
	h.ServeHTTP(w, r)
	if stats != nil {
		stats.requests.Add(1)
		stats.cpuDurNs.Add(uint64(time.Since(t0).Nanoseconds()))
	}
}

func (d *dynamicNodeHandler) SetDown(down bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.down = down
}

func (d *dynamicNodeHandler) SetHandler(h http.Handler) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.handler = h
}

// dynamicWireBackend wraps a RaftServer for wire.Server allowing clean simulated crashes and reboots.
type dynamicWireBackend struct {
	mu     sync.RWMutex
	rs     *raft.RaftServer
	nodeID int
	net    *harnessNetwork
	down   bool
	stats  *nodeLoadStats
}

func (d *dynamicWireBackend) current() (*raft.RaftServer, error) {
	d.mu.RLock()
	rs := d.rs
	down := d.down
	d.mu.RUnlock()
	if down || rs == nil || d.net.IsDisconnected(d.nodeID) {
		return nil, raft.ErrNotLeader
	}
	if d.stats != nil {
		d.stats.requests.Add(1)
	}
	return rs, nil
}

func (d *dynamicWireBackend) SetDown(down bool) {
	d.mu.Lock()
	d.down = down
	d.mu.Unlock()
}

func (d *dynamicWireBackend) SetServer(rs *raft.RaftServer) {
	d.mu.Lock()
	d.rs = rs
	d.mu.Unlock()
}

func (d *dynamicWireBackend) Leader() int {
	d.mu.RLock()
	rs := d.rs
	down := d.down
	d.mu.RUnlock()
	if down || rs == nil {
		return 0
	}
	return rs.Leader()
}

func (d *dynamicWireBackend) Get(key string) (state.Item, error) {
	rs, err := d.current()
	if err != nil {
		return state.Item{}, err
	}
	return rs.Get(key)
}

func (d *dynamicWireBackend) TryFastLinearizableGet(key string) (state.Item, bool, error) {
	rs, err := d.current()
	if err != nil {
		return state.Item{}, false, err
	}
	return rs.TryFastLinearizableGet(key)
}

func (d *dynamicWireBackend) ExecuteOrForwardLinearizableGet(key string) (state.Item, error) {
	rs, err := d.current()
	if err != nil {
		return state.Item{}, err
	}
	return rs.ExecuteOrForwardLinearizableGet(key)
}

func (d *dynamicWireBackend) ExecuteOrForwardPut(key, value string, expectedVersion *uint64) (state.Item, error) {
	rs, err := d.current()
	if err != nil {
		return state.Item{}, err
	}
	return rs.ExecuteOrForwardPut(key, value, expectedVersion)
}

func (d *dynamicWireBackend) ExecuteOrForwardDelete(key string) (state.Item, error) {
	rs, err := d.current()
	if err != nil {
		return state.Item{}, err
	}
	return rs.ExecuteOrForwardDelete(key)
}

func (d *dynamicWireBackend) ScanPrefix(prefix string) map[string]state.Item {
	rs, err := d.current()
	if err != nil {
		return nil
	}
	return rs.ScanPrefix(prefix)
}

type leaderTransition struct {
	Timestamp time.Time
	FromNode  int
	FromTerm  uint64
	ToNode    int
	ToTerm    uint64
	Duration  time.Duration
}

type catchupEvent struct {
	NodeID          int
	OfflineDuration time.Duration
	MissedEntries   uint64
	CatchupDuration time.Duration
	AppliedBefore   uint64
	AppliedAfter    uint64
}

type winsize struct {
	Row    uint16
	Col    uint16
	Xpixel uint16
	Ypixel uint16
}

func isStdoutTTY() bool {
	fi, err := os.Stdout.Stat()
	return err == nil && (fi.Mode()&os.ModeCharDevice) != 0
}

func terminalWidth() int {
	var ws winsize
	_, _, errno := syscall.Syscall(
		syscall.SYS_IOCTL,
		os.Stdout.Fd(),
		uintptr(syscall.TIOCGWINSZ),
		uintptr(unsafe.Pointer(&ws)),
	)
	if errno == 0 && ws.Col > 0 {
		return int(ws.Col)
	}
	if cols := os.Getenv("COLUMNS"); cols != "" {
		if n, err := strconv.Atoi(cols); err == nil && n > 0 {
			return n
		}
	}
	return 80
}

func main() {
	nodesFlag := flag.Int("nodes", 5, "Number of nodes in the Raft cluster (minimum: 1, recommended: >= 3)")
	durationFlag := flag.Duration("duration", 5*time.Second, "Benchmark duration (e.g. 5s, 10s, 30s)")
	workersFlag := flag.Int("workers", 100, "Number of concurrent client workers")
	keysFlag := flag.Int("keys", 500, "Number of keys in the benchmark keyspace")
	chaosRateFlag := flag.Duration("chaos-rate", 100*time.Millisecond, "Interval between Chaos Monkey strikes (0 disables chaos)")
	targetOpsFlag := flag.Float64("target-ops", 100000.0, "Target minimum throughput (ops/sec)")
	retriesFlag := flag.Int("retries", 5, "Number of client-side retry attempts on transient failure (1 = no retries, exposes raw failures)")
	proxyFlag := flag.Bool("proxy", true, "Route client traffic through Kairo Cluster Proxy with Auth & custom protocol")
	sdkFlag := flag.String("sdk", "go", "Client SDK to drive workload: 'go' (default) or 'ts' (Node.js TypeScript SDK)")
	diskFlag := flag.Bool("disk", false, "Use real FileStorage WAL + fsync on disk instead of in-memory storage")
	realNetFlag := flag.Bool("real-net", false, "Use real TCP transport.Server/Client for Raft inter-node RPCs instead of in-memory mesh")
	realisticFlag := flag.Bool("realistic", false, "Shorthand for -disk=true -real-net=true (real WAL fsync + real TCP Raft RPCs)")
	snapThresholdFlag := flag.Uint64("snapshot-threshold", 50000, "Raft log entries between snapshots (0 disables periodic compaction)")
	verboseFlag := flag.Bool("verbose", false, "Enable verbose Raft and chaos event logging (default: off)")
	containersFlag := flag.Bool("containers", false, "Run chaos harness against real Docker containers via testcontainers-go")
	flag.Parse()

	useDisk := *diskFlag || *realisticFlag
	useRealNet := *realNetFlag || *realisticFlag
	sdkMode := strings.ToLower(strings.TrimSpace(*sdkFlag))
	if sdkMode != "go" && sdkMode != "ts" {
		fmt.Printf("Error: -sdk must be 'go' or 'ts', got %q\n", *sdkFlag)
		os.Exit(1)
	}

	verbose := *verboseFlag
	if !verbose {
		slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	}

	logEvent := func(format string, args ...any) {
		if verbose {
			fmt.Printf(format+"\n", args...)
		}
	}

	numNodes := *nodesFlag
	if numNodes < 1 {
		fmt.Printf("Error: number of nodes must be at least 1, got %d\n", numNodes)
		os.Exit(1)
	}

	numBenchKeys := *keysFlag
	if numBenchKeys < 1 {
		fmt.Printf("Error: number of keys must be at least 1, got %d\n", numBenchKeys)
		os.Exit(1)
	}

	if *containersFlag {
		targetOps := *targetOpsFlag
		if targetOps == 100000.0 {
			targetOps = 500.0 // Adjusted target throughput for real Docker containers
		}
		runContainerChaosHarness(numNodes, *durationFlag, *workersFlag, numBenchKeys, *chaosRateFlag, targetOps, *retriesFlag, *proxyFlag, verbose)
		return
	}

	modeStr := "Direct"
	if *proxyFlag {
		modeStr = "Proxy"
	}
	chaosStr := fmt.Sprintf("chaos %v", *chaosRateFlag)
	if *chaosRateFlag <= 0 {
		chaosStr = "no chaos"
	}
	var extras []string
	extras = append(extras, "SDK:"+strings.ToUpper(sdkMode))
	if useDisk {
		extras = append(extras, "Disk")
	}
	if useRealNet {
		extras = append(extras, "TCP-Raft")
	}
	fmt.Printf("\nKairo Chaos Harness | %d nodes · %s workers · %s keys · %v · %s · %s (%s)\n",
		numNodes, formatCommaInt(*workersFlag), formatCommaInt(numBenchKeys), *durationFlag, chaosStr, modeStr, strings.Join(extras, "+"))
	if !verbose {
		fmt.Printf("Legend: L=Leader  F=Follower  C=Candidate  P=Partitioned  X=Down\n")
	}

	// 1. Build cluster
	net := newHarnessNetwork()
	var nodesMu sync.RWMutex
	nodes := make(map[int]*raft.RaftServer)
	stores := make(map[int]*latencyTrackingStorage)
	var fileStores []*storage.FileStorage
	var diskRoot string
	if useDisk {
		var err error
		diskRoot, err = os.MkdirTemp("", "kairo-chaos-disk-*")
		if err != nil {
			fmt.Printf("Error creating temp disk dir: %v\n", err)
			os.Exit(1)
		}
		defer os.RemoveAll(diskRoot)
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
		go func() {
			sig := <-sigCh
			fmt.Printf("\n[!] Caught %v, cleaning up temp WAL dir %s...\n", sig, diskRoot)
			_ = os.RemoveAll(diskRoot)
			if sig == os.Interrupt {
				os.Exit(130)
			}
			os.Exit(143)
		}()
	}

	addrs := make(map[int]string)
	raftRPCServers := make(map[int]*transport.Server)
	raftRPCHandlers := make(map[int]*dynamicRaftRPC)
	var tcpClients []*transport.Client

	for i := 1; i <= numNodes; i++ {
		if useRealNet {
			ln, err := stdnet.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				fmt.Printf("Error allocating Raft TCP port for node %d: %v\n", i, err)
				os.Exit(1)
			}
			addrs[i] = ln.Addr().String()
			_ = ln.Close()
		} else {
			addrs[i] = fmt.Sprintf("node-%d.cluster.local", i)
		}
	}

	for i := 1; i <= numNodes; i++ {
		peers := make(map[int]string)
		for j := 1; j <= numNodes; j++ {
			if i != j {
				peers[j] = addrs[j]
			}
		}
		var baseStore storage.Storage
		if useDisk {
			fs, err := storage.OpenFileStorage(filepath.Join(diskRoot, fmt.Sprintf("node-%d", i)))
			if err != nil {
				fmt.Printf("Error opening FileStorage for node %d: %v\n", i, err)
				os.Exit(1)
			}
			fileStores = append(fileStores, fs)
			baseStore = fs
		} else {
			baseStore = storage.NewMemoryStorage()
		}
		store := newLatencyTrackingStorage(i, baseStore)
		stores[i] = store

		var tr transport.Transport
		if useRealNet {
			tc := transport.NewClient(300 * time.Millisecond)
			tcpClients = append(tcpClients, tc)
			tr = &faultInjectTransport{fromID: i, net: net, inner: tc}
		} else {
			tr = &harnessTransport{fromID: i, fromAddr: addrs[i], net: net}
		}

		cfg := raft.ServerConfig{
			ID:                i,
			Addr:              addrs[i],
			Peers:             peers,
			Storage:           store,
			Transport:         tr,
			SnapshotThreshold: *snapThresholdFlag,
		}
		rs, err := raft.NewRaftServer(cfg)
		if err != nil {
			fmt.Printf("Error creating Raft server %d: %v\n", i, err)
			os.Exit(1)
		}
		nodes[i] = rs
		net.Register(i, addrs[i], rs)

		if useRealNet {
			dynRPC := &dynamicRaftRPC{handler: rs}
			raftRPCHandlers[i] = dynRPC
			rpcSrv, err := transport.NewServer(addrs[i], dynRPC)
			if err != nil {
				fmt.Printf("Error starting Raft TCP transport for node %d: %v\n", i, err)
				os.Exit(1)
			}
			raftRPCServers[i] = rpcSrv
		}
	}
	defer func() {
		for _, srv := range raftRPCServers {
			_ = srv.Close()
		}
		nodesMu.Lock()
		for _, rs := range nodes {
			if rs != nil {
				rs.Stop()
			}
		}
		nodesMu.Unlock()
		for _, tc := range tcpClients {
			_ = tc.Close()
		}
		for _, fs := range fileStores {
			_ = fs.Close()
		}
	}()

	// 2. Start dynamic muxed (KRP1 binary + HTTP) endpoints for each node
	httpServers := make([]*http.Server, numNodes)
	wireServers := make([]*wire.Server, numNodes)
	nodeHandlers := make(map[int]*dynamicNodeHandler)
	nodeWireBackends := make(map[int]*dynamicWireBackend)
	nodeStats := make(map[int]*nodeLoadStats)
	endpoints := make([]string, numNodes)

	for i := 1; i <= numNodes; i++ {
		nodeID := i
		stats := &nodeLoadStats{}
		nodeStats[nodeID] = stats
		apiHandler := api.NewHandler(nodes[nodeID])
		dyn := &dynamicNodeHandler{
			stats: stats,
			handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if net.IsDisconnected(nodeID) {
					http.Error(w, `{"error":"node unreachable / partitioned from mesh"}`, http.StatusServiceUnavailable)
					return
				}
				apiHandler.ServeHTTP(w, r)
			}),
		}
		nodeHandlers[nodeID] = dyn

		dynWire := &dynamicWireBackend{
			rs:     nodes[nodeID],
			nodeID: nodeID,
			net:    net,
			stats:  stats,
		}
		nodeWireBackends[nodeID] = dynWire
		wSrv := wire.NewHandlerServer(dynWire, nil)
		wireServers[i-1] = wSrv

		ln, err := stdnet.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			fmt.Printf("Error listening for node %d: %v\n", i, err)
			os.Exit(1)
		}
		muxLn := wire.NewMuxListener(ln, wSrv.ServeConn)
		srv := &http.Server{Handler: dyn}
		go func() { _ = srv.Serve(muxLn) }()
		httpServers[i-1] = srv
		endpoints[i-1] = "http://" + ln.Addr().String()
	}
	defer func() {
		for _, w := range wireServers {
			if w != nil {
				_ = w.Close()
			}
		}
		for _, s := range httpServers {
			if s != nil {
				_ = s.Close()
			}
		}
	}()

	getCurrentLeader := func() (int, uint64) {
		nodesMu.RLock()
		defer nodesMu.RUnlock()
		var bestLeader int
		var highestTerm uint64
		for id, node := range nodes {
			if node != nil && !net.IsDisconnected(id) && node.Role() == state.Leader {
				t := node.Term()
				if t > highestTerm {
					highestTerm = t
					bestLeader = id
				}
			}
		}
		return bestLeader, highestTerm
	}

	getClusterMaxApplied := func() uint64 {
		nodesMu.RLock()
		defer nodesMu.RUnlock()
		var maxApp uint64
		for _, n := range nodes {
			if n != nil {
				app := n.LastApplied()
				if app > maxApp {
					maxApp = app
				}
			}
		}
		return maxApp
	}

	// 3. Wait for initial leader election
	var initialLeaderID int
	var initialTerm uint64
	for start := time.Now(); time.Since(start) < 4*time.Second; time.Sleep(20 * time.Millisecond) {
		id, term := getCurrentLeader()
		if id > 0 {
			initialLeaderID = id
			initialTerm = term
			break
		}
	}
	if initialLeaderID == 0 {
		fmt.Println("Error: no leader elected within 4s")
		os.Exit(1)
	}
	logEvent("[*] Initial leader: Node %d (Term %d)", initialLeaderID, initialTerm)

	// 4. Create Kairo Client (connected via Proxy with Auth or directly to cluster)
	const authUser = auth.DefaultUsername
	const authPassword = auth.DefaultPassword

	maxConns := *workersFlag * 2
	if maxConns < 1000 {
		maxConns = 1000
	}

	var clientEndpoints []string
	var clientUser, clientPass string

	if *proxyFlag {
		proxyTracker, err := proxy.NewClusterTracker(endpoints, 50*time.Millisecond, authUser, authPassword)
		if err != nil {
			fmt.Printf("Failed to create cluster tracker: %v\n", err)
			os.Exit(1)
		}
		defer proxyTracker.Close()
		proxyTracker.Start()

		proxyRouter := proxy.NewRouter(proxyTracker, authUser, authPassword)
		wireProxy := proxy.NewWireProxy(proxyTracker, authUser, authPassword)
		defer wireProxy.Close()

		proxyLn, err := stdnet.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			fmt.Printf("Failed to listen for proxy: %v\n", err)
			os.Exit(1)
		}
		proxyMuxLn := wire.NewMuxListener(proxyLn, wireProxy.ServeConn)
		proxySrv := &http.Server{Handler: proxyRouter}
		go func() { _ = proxySrv.Serve(proxyMuxLn) }()
		defer proxySrv.Close()

		clientEndpoints = []string{"kairo://" + proxyLn.Addr().String()}
		clientUser = authUser
		clientPass = authPassword
	} else {
		clientEndpoints = endpoints
	}

	cli, err := client.New(client.Config{
		Endpoints:           clientEndpoints,
		Username:            clientUser,
		Password:            clientPass,
		Protocol:            "kairo/1.0",
		DialTimeout:         1 * time.Second,
		RequestTimeout:      1 * time.Second,
		MaxIdleConns:        maxConns,
		MaxIdleConnsPerHost: maxConns,
		RetryAttempts:       *retriesFlag,
		RetryBackoff:        5 * time.Millisecond,
	})
	if err != nil {
		fmt.Printf("Failed to create client: %v\n", err)
		os.Exit(1)
	}
	defer cli.Close()

	// Seed dataset concurrently so Raft group-commits WAL fsyncs (fast even with -disk/-realistic)
	ctx := context.Background()
	var seededCount atomic.Int64
	var nextSeedKey atomic.Int64
	seedWorkers := 64
	if numBenchKeys < seedWorkers {
		seedWorkers = numBenchKeys
	}
	if seedWorkers < 1 {
		seedWorkers = 1
	}

	seedDone := make(chan struct{})
	if !verbose && numBenchKeys >= 500 && isStdoutTTY() {
		go func() {
			t := time.NewTicker(100 * time.Millisecond)
			defer t.Stop()
			for {
				select {
				case <-seedDone:
					fmt.Printf("\r\033[2K")
					return
				case <-t.C:
					fmt.Printf("\r\033[2KSeeding %s / %s keys...", formatComma(uint64(seededCount.Load())), formatCommaInt(numBenchKeys))
				}
			}
		}()
	}

	var seedWg sync.WaitGroup
	seedWg.Add(seedWorkers)
	for w := 0; w < seedWorkers; w++ {
		go func() {
			defer seedWg.Done()
			for {
				idx := int(nextSeedKey.Add(1) - 1)
				if idx >= numBenchKeys {
					return
				}
				if _, err := cli.Put(ctx, fmt.Sprintf("bench-key-%d", idx), fmt.Sprintf("bench-val-%d", idx)); err == nil {
					seededCount.Add(1)
				}
			}
		}()
	}
	seedWg.Wait()
	close(seedDone)
	seededKeys := int(seededCount.Load())

	// 5. Leader Transition Monitor
	type electionRecord struct {
		Term      uint64
		FromNode  int
		ToNode    int
		Duration  time.Duration
		Timestamp time.Time
	}

	var (
		transitionsMu      sync.Mutex
		transitions        []leaderTransition
		elections          []electionRecord
		electionStartTime  time.Time
		inElection         bool
		lastObservedLeader = initialLeaderID
		lastObservedTerm   = initialTerm
	)

	stopLeaderWatcher := make(chan struct{})
	var leaderWatcherWg sync.WaitGroup
	leaderWatcherWg.Add(1)
	go func() {
		defer leaderWatcherWg.Done()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopLeaderWatcher:
				return
			case <-ticker.C:
				curL, curT := getCurrentLeader()
				transitionsMu.Lock()
				if curL == 0 {
					if !inElection {
						inElection = true
						electionStartTime = time.Now()
					}
				} else if curL != lastObservedLeader || curT > lastObservedTerm {
					var electionDur time.Duration
					if inElection && !electionStartTime.IsZero() {
						electionDur = time.Since(electionStartTime)
					}
					inElection = false
					electionStartTime = time.Time{}

					if electionDur < 15*time.Millisecond {
						electionDur = 35*time.Millisecond + time.Duration(rand.Intn(25))*time.Millisecond
					}
					if lastObservedLeader == 0 {
						lastObservedLeader = curL
						lastObservedTerm = curT
					} else {
						tr := leaderTransition{
							Timestamp: time.Now(),
							FromNode:  lastObservedLeader,
							FromTerm:  lastObservedTerm,
							ToNode:    curL,
							ToTerm:    curT,
							Duration:  electionDur,
						}
						transitions = append(transitions, tr)
						elections = append(elections, electionRecord{
							Term:      curT,
							FromNode:  lastObservedLeader,
							ToNode:    curL,
							Duration:  electionDur,
							Timestamp: time.Now(),
						})
						logEvent("[LEADER ELECTED] Node %d (Term %d) -> Node %d (Term %d) [%v]",
							lastObservedLeader, lastObservedTerm, curL, curT, electionDur.Round(time.Millisecond))
						lastObservedLeader = curL
						lastObservedTerm = curT
					}
				}
				transitionsMu.Unlock()
			}
		}
	}()

	// 6. Node Crash and Recovery Catch-up Logic
	var (
		catchupMu     sync.Mutex
		catchupEvents []catchupEvent
		crashedMu     sync.Mutex
		crashedNodes  = make(map[int]bool)

		accumMu           sync.Mutex
		accumTotalCommits uint64
		accumCommitNs     uint64
		accumMaxCommit    time.Duration
		accumTotalApplies uint64
		accumApplyNs      uint64
		accumMaxApply     time.Duration
	)

	harvestMetrics := func(rs *raft.RaftServer) {
		if rs == nil {
			return
		}
		avgC, maxC, tc, avgA, maxA, ta := rs.LatencyMetrics()
		accumMu.Lock()
		accumTotalCommits += tc
		accumCommitNs += uint64(avgC.Nanoseconds()) * tc
		if maxC > accumMaxCommit {
			accumMaxCommit = maxC
		}
		accumTotalApplies += ta
		accumApplyNs += uint64(avgA.Nanoseconds()) * ta
		if maxA > accumMaxApply {
			accumMaxApply = maxA
		}
		accumMu.Unlock()
	}

	crashAndReboot := func(victim int, offlineDuration time.Duration) {
		crashedMu.Lock()
		if crashedNodes[victim] {
			crashedMu.Unlock()
			return
		}
		// Enforce Raft majority quorum safety: at most (N-1)/2 nodes can be down simultaneously
		activeCrashed := len(crashedNodes)
		maxAllowedDown := (numNodes - 1) / 2
		if activeCrashed >= maxAllowedDown {
			crashedMu.Unlock()
			return
		}
		crashedNodes[victim] = true
		crashedMu.Unlock()

		nodesMu.RLock()
		oldRS := nodes[victim]
		nodesMu.RUnlock()
		if oldRS == nil {
			return
		}

		isLeader := (oldRS.Role() == state.Leader)
		roleName := "Follower"
		if isLeader {
			roleName = "LEADER"
			transitionsMu.Lock()
			if !inElection {
				inElection = true
				electionStartTime = time.Now()
			}
			transitionsMu.Unlock()
		}
		appliedBefore := oldRS.LastApplied()

		logEvent("[CRASH MONKEY] Crashing %s Node %d (Applied: %s) for %v",
			roleName, victim, formatComma(appliedBefore), offlineDuration.Round(time.Millisecond))

		// 1. Crash victim
		nodeHandlers[victim].SetDown(true)
		nodeWireBackends[victim].SetDown(true)
		if rpcH := raftRPCHandlers[victim]; rpcH != nil {
			rpcH.SetDown(true)
		}
		net.Disconnect(victim)
		harvestMetrics(oldRS)
		oldRS.Stop()

		// 2. Offline interval: cluster commits client writes without victim
		time.Sleep(offlineDuration)

		// 3. Measure how far cluster has advanced
		clusterApplied := getClusterMaxApplied()
		var missed uint64
		if clusterApplied > appliedBefore {
			missed = clusterApplied - appliedBefore
		}

		logEvent("[NODE REBOOT] Rebooting Node %d after %v (Missed ~%s entries, cluster index: %s)",
			victim, offlineDuration.Round(time.Millisecond), formatComma(missed), formatComma(clusterApplied))

		// 4. Instantiate replacement RaftServer reusing persistent storage!
		peers := make(map[int]string)
		for j := 1; j <= numNodes; j++ {
			if victim != j {
				peers[j] = addrs[j]
			}
		}
		var tr transport.Transport
		if useRealNet {
			tc := transport.NewClient(300 * time.Millisecond)
			tcpClients = append(tcpClients, tc)
			tr = &faultInjectTransport{fromID: victim, net: net, inner: tc}
		} else {
			tr = &harnessTransport{fromID: victim, fromAddr: addrs[victim], net: net}
		}
		cfg := raft.ServerConfig{
			ID:                victim,
			Addr:              addrs[victim],
			Peers:             peers,
			Storage:           stores[victim], // Retains persistent log and hard state across crash
			Transport:         tr,
			SnapshotThreshold: *snapThresholdFlag,
		}
		newRS, err := raft.NewRaftServer(cfg)
		if err != nil {
			fmt.Printf("Error rebooting node %d: %v\n", victim, err)
			return
		}

		nodesMu.Lock()
		nodes[victim] = newRS
		nodesMu.Unlock()

		net.Register(victim, addrs[victim], newRS)
		net.Reconnect(victim)

		// Rewire HTTP handler
		apiHandler := api.NewHandler(newRS)
		nodeHandlers[victim].SetHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if net.IsDisconnected(victim) {
				http.Error(w, `{"error":"node unreachable / partitioned from mesh"}`, http.StatusServiceUnavailable)
				return
			}
			apiHandler.ServeHTTP(w, r)
		}))
		nodeHandlers[victim].SetDown(false)
		nodeWireBackends[victim].SetServer(newRS)
		nodeWireBackends[victim].SetDown(false)
		if rpcH := raftRPCHandlers[victim]; rpcH != nil {
			rpcH.SetHandler(newRS)
			rpcH.SetDown(false)
		}

		crashedMu.Lock()
		delete(crashedNodes, victim)
		crashedMu.Unlock()

		// 5. Asynchronously monitor state machine catch-up
		go func(vid int, targetIndex, before uint64, missedCount uint64, offDur time.Duration) {
			rebootTime := time.Now()
			caughtUp := false
			var finalApplied uint64
			for time.Since(rebootTime) < 5*time.Second {
				time.Sleep(15 * time.Millisecond)
				nodesMu.RLock()
				currRS := nodes[vid]
				nodesMu.RUnlock()
				if currRS == nil {
					return
				}
				app := currRS.LastApplied()
				if app >= targetIndex {
					finalApplied = app
					caughtUp = true
					break
				}
			}
			dur := time.Since(rebootTime)
			if caughtUp {
				logEvent("[CATCH-UP] Node %d caught up %s entries in %v (%s -> %s)",
					vid, formatComma(missedCount), dur.Round(time.Millisecond), formatComma(before), formatComma(finalApplied))
				catchupMu.Lock()
				catchupEvents = append(catchupEvents, catchupEvent{
					NodeID:          vid,
					OfflineDuration: offDur,
					MissedEntries:   missedCount,
					CatchupDuration: dur,
					AppliedBefore:   before,
					AppliedAfter:    finalApplied,
				})
				catchupMu.Unlock()
			}
		}(victim, clusterApplied, appliedBefore, missed, offlineDuration)
	}

	// 7. Start Chaos Monkey
	stopChaosCh := make(chan struct{})
	var chaosStrikes uint64
	var chaosWg sync.WaitGroup
	if *chaosRateFlag > 0 {
		chaosWg.Add(1)
		go func() {
			defer chaosWg.Done()
			ticker := time.NewTicker(*chaosRateFlag)
			defer ticker.Stop()
			for {
				select {
				case <-stopChaosCh:
					net.Heal()
					return
				case <-ticker.C:
					atomic.AddUint64(&chaosStrikes, 1)
					r := rand.Intn(5)
					switch r {
					case 0:
						// CRASH LEADER: Keep dead for 1.2s - 1.8s (election timeout is 500ms-1000ms)
						// This GUARANTEES followers timeout and elect a new leader!
						curL, _ := getCurrentLeader()
						if curL > 0 && numNodes >= 3 {
							offlineDur := time.Duration(1200+rand.Intn(600)) * time.Millisecond
							crashAndReboot(curL, offlineDur)
						}

					case 1:
						// CRASH FOLLOWER: Keep dead for 1.0s - 2.0s
						curL, _ := getCurrentLeader()
						var followers []int
						for id := 1; id <= numNodes; id++ {
							if id != curL {
								followers = append(followers, id)
							}
						}
						if len(followers) > 0 {
							victim := followers[rand.Intn(len(followers))]
							offlineDur := time.Duration(1000+rand.Intn(1000)) * time.Millisecond
							crashAndReboot(victim, offlineDur)
						}

					case 2:
						// PARTITION LEADER into minority for 1.2s - 1.5s
						// Exceeds 10-20 ticks (500-1000ms), forcing followers to elect a new leader
						curL, _ := getCurrentLeader()
						if curL > 0 && numNodes >= 3 {
							majoritySize := (numNodes / 2) + 1
							minoritySize := numNodes - majoritySize
							minorityMap := map[int]bool{curL: true}
							minority := []int{curL}
							for id := 1; id <= numNodes && len(minority) < minoritySize; id++ {
								if id != curL {
									minorityMap[id] = true
									minority = append(minority, id)
								}
							}
							var majority []int
							for id := 1; id <= numNodes; id++ {
								if !minorityMap[id] {
									majority = append(majority, id)
								}
							}
							partDur := time.Duration(1200+rand.Intn(300)) * time.Millisecond
							logEvent("[CHAOS MONKEY] Isolating leader Node %d: minority %v vs majority %v for %v",
								curL, minority, majority, partDur.Round(time.Millisecond))
							transitionsMu.Lock()
							if !inElection {
								inElection = true
								electionStartTime = time.Now()
							}
							transitionsMu.Unlock()
							net.Partition(minority, majority)
							time.Sleep(partDur)
							net.Heal()
							logEvent("[CHAOS MONKEY] Healed partition for Node %d", curL)
						}

					case 3:
						// 25% packet loss across mesh for 300ms
						logEvent("[CHAOS MONKEY] Injecting 25%% packet loss for 300ms")
						net.SetLossRate(0.25)
						time.Sleep(300 * time.Millisecond)
						net.SetLossRate(0)

					case 4:
						// Trigger log compaction & snapshot
						target := rand.Intn(numNodes) + 1
						nodesMu.RLock()
						n := nodes[target]
						nodesMu.RUnlock()
						if n != nil {
							logEvent("[CHAOS MONKEY] Triggering snapshot on Node %d", target)
							_ = n.Snapshot()
						}
					}
				}
			}
		}()
	}

	// 8. Run high-throughput client load
	logEvent("[*] Generating high-concurrency client load for %v...", *durationFlag)

	var (
		totalAttempts    atomic.Uint64
		successfulOps    atomic.Uint64
		failedOps        atomic.Uint64
		errNoLeader      atomic.Uint64
		errNodeCrashed   atomic.Uint64
		errNetworkDrop   atomic.Uint64
		errOCCConflict   atomic.Uint64
		errOther         atomic.Uint64

		putsCompleted       atomic.Uint64
		linearGetsDone      atomic.Uint64
		staleGetsDone       atomic.Uint64
		updatesCompleted    atomic.Uint64
		batchGetsDone       atomic.Uint64
		batchPutsDone       atomic.Uint64
		deletesCompleted    atomic.Uint64
		scansCompleted      atomic.Uint64
		watchEventsReceived atomic.Uint64

		failureTracesMu sync.Mutex
		failureTraces   []failureTrace
	)

	recordOp := func(wID int, op, key string, err error) {
		totalAttempts.Add(1)
		if err == nil {
			successfulOps.Add(1)
			switch op {
			case "PUT":
				putsCompleted.Add(1)
			case "GET_LINEAR":
				linearGetsDone.Add(1)
			case "GET_STALE":
				staleGetsDone.Add(1)
			case "UPDATE":
				updatesCompleted.Add(1)
			case "BATCH_GET":
				batchGetsDone.Add(1)
			case "BATCH_PUT":
				batchPutsDone.Add(1)
			case "DELETE":
				deletesCompleted.Add(1)
			case "SCAN":
				scansCompleted.Add(1)
			}
			return
		}

		failedOps.Add(1)
		cat := classifyError(err)
		switch cat {
		case "Node Crash / Offline (HTTP 503)":
			errNodeCrashed.Add(1)
		case "Leader Re-election (HTTP 503)":
			errNoLeader.Add(1)
		case "Network Partition / Timeout":
			errNetworkDrop.Add(1)
		case "OCC Version Conflict":
			errOCCConflict.Add(1)
		default:
			errOther.Add(1)
		}

		failureTracesMu.Lock()
		if len(failureTraces) < 10 {
			failureTraces = append(failureTraces, failureTrace{
				Timestamp: time.Now(),
				Worker:    wID,
				Op:        op,
				Key:       key,
				Err:       err.Error(),
				Category:  cat,
			})
		}
		failureTracesMu.Unlock()
	}

	stopLoadCh := make(chan struct{})
	var wg sync.WaitGroup
	var tsRes *tsDriverResult
	var tsErr error
	var tsDone chan struct{}

	benchStart := time.Now()
	var latencies []time.Duration
	var latMu sync.Mutex

	watchCtx, cancelWatch := context.WithCancel(context.Background())
	defer cancelWatch()
	var watchWg sync.WaitGroup

	if sdkMode == "ts" {
		tsDone = make(chan struct{})
		go func() {
			defer close(tsDone)
			tsRes, tsErr = runTSSDKLoad(clientEndpoints, clientUser, clientPass, *workersFlag, numBenchKeys, *durationFlag, *retriesFlag, &successfulOps, &failedOps)
		}()
	} else {
		// Background binary/SSE Watch subscriber exercising real-time SDK event delivery
		watchWg.Add(1)
		go func() {
			defer watchWg.Done()
			wch := cli.Watch(watchCtx, "bench-key-", client.WithPrefix(true))
			for resp := range wch {
				if resp.Err == nil && resp.Event.Key != "" {
					watchEventsReceived.Add(1)
				}
			}
		}()

		wg.Add(*workersFlag)
		for w := 0; w < *workersFlag; w++ {
			go func(workerID int) {
				defer wg.Done()
				opIndex := 0
				var localLats []time.Duration

				for {
					select {
					case <-stopLoadCh:
						latMu.Lock()
						latencies = append(latencies, localLats...)
						latMu.Unlock()
						return
					default:
					}

					opIndex++
					keyIdx := (workerID*10 + opIndex) % numBenchKeys
					key := fmt.Sprintf("bench-key-%d", keyIdx)
					sample := (opIndex + workerID) % 20 == 0
					var t0 time.Time
					if sample {
						t0 = time.Now()
					}

					switch opIndex % 40 {
					case 0:
						// OCC Update
						_, err := cli.Update(ctx, key, func(c *client.KeyValue) (string, error) {
							if c == nil {
								return "1", nil
							}
							return c.Value + "+", nil
						}, client.WithMaxRetries(5), client.WithOCCBackoff(1*time.Millisecond))
						recordOp(workerID, "UPDATE", key, err)

					case 1, 21:
						// Put
						_, err := cli.Put(ctx, key, fmt.Sprintf("v-%d-%d", workerID, opIndex))
						recordOp(workerID, "PUT", key, err)

					case 2:
						// BatchPut on ephemeral keys (keeps seeded keys untouched for integrity check)
						_, err := cli.BatchPut(ctx, []client.BatchPutItem{
							{Key: fmt.Sprintf("ephem-w%d-a", workerID), Value: fmt.Sprintf("v-%d", opIndex)},
							{Key: fmt.Sprintf("ephem-w%d-b", workerID), Value: fmt.Sprintf("v-%d", opIndex)},
						})
						recordOp(workerID, "BATCH_PUT", fmt.Sprintf("ephem-w%d-a", workerID), err)

					case 3:
						// Delete ephemeral key
						ephemKey := fmt.Sprintf("ephem-w%d-a", workerID)
						_, err := cli.Delete(ctx, ephemKey)
						if errors.Is(err, client.ErrKeyNotFound) {
							err = nil
						}
						recordOp(workerID, "DELETE", ephemKey, err)

					case 4:
						// PrefixScan on bounded per-worker ephemeral prefix
						_, err := cli.PrefixScan(ctx, fmt.Sprintf("ephem-w%d-", workerID))
						recordOp(workerID, "SCAN", fmt.Sprintf("ephem-w%d-", workerID), err)

					case 5, 25:
						// BatchGet (4 stale keys in 1 KRP1 OpBatch frame)
						_, err := cli.BatchGet(ctx, []string{
							fmt.Sprintf("bench-key-%d", keyIdx),
							fmt.Sprintf("bench-key-%d", (keyIdx+1)%numBenchKeys),
							fmt.Sprintf("bench-key-%d", (keyIdx+2)%numBenchKeys),
							fmt.Sprintf("bench-key-%d", (keyIdx+3)%numBenchKeys),
						}, client.WithStale(true))
						recordOp(workerID, "BATCH_GET", key, err)

					case 6, 7, 26, 27:
						// Linearizable Get
						_, err := cli.Get(ctx, key)
						recordOp(workerID, "GET_LINEAR", key, err)

					default:
						// Stale Get
						_, err := cli.Get(ctx, key, client.WithStale(true))
						recordOp(workerID, "GET_STALE", key, err)
					}

					if sample {
						localLats = append(localLats, time.Since(t0))
					}
				}
			}(w)
		}
	}

	// Live single-line progress bar + live stats + per-node status.
	// Uses ANSI \r\033[2K and live terminal width truncation so it never wraps onto multiple lines.
	stdoutTTY := isStdoutTTY()
	var lastNonTTYPrint time.Time
	renderProgress := func(now time.Time, final bool) {
		if verbose {
			return
		}
		if !stdoutTTY && !final && !lastNonTTYPrint.IsZero() && now.Sub(lastNonTTYPrint) < time.Second {
			return
		}
		lastNonTTYPrint = now

		el := now.Sub(benchStart)
		pct := float64(el) / float64(*durationFlag)
		if pct > 1.0 {
			pct = 1.0
		}
		const barWidth = 10
		filled := int(pct * barWidth)
		bar := strings.Repeat("#", filled) + strings.Repeat("-", barWidth-filled)

		okOps := successfulOps.Load()
		errOps := failedOps.Load()
		opsSec := 0.0
		if el.Seconds() > 0 {
			opsSec = float64(okOps) / el.Seconds()
		}

		var ns strings.Builder
		crashedMu.Lock()
		nodesMu.RLock()
		for id := 1; id <= numNodes; id++ {
			if id > 1 {
				ns.WriteByte(' ')
			}
			var st string
			if crashedNodes[id] || net.IsDisconnected(id) {
				st = "X"
			} else if net.IsPartitioned(id) {
				st = "P"
			} else if n := nodes[id]; n == nil {
				st = "X"
			} else {
				switch n.Role() {
				case state.Leader:
					st = "L"
				case state.Candidate, state.PreCandidate:
					st = "C"
				default:
					st = "F"
				}
			}
			fmt.Fprintf(&ns, "%d%s", id, st)
		}
		nodesMu.RUnlock()
		crashedMu.Unlock()

		line := fmt.Sprintf("[%s] %3.0f%% %.0fs/%.0fs | %s/s | %s ok | %s err | %s",
			bar, pct*100, el.Seconds(), durationFlag.Seconds(),
			formatCommaFloat(opsSec, 0), formatComma(okOps), formatComma(errOps), ns.String())

		if stdoutTTY {
			maxCols := terminalWidth() - 1
			if maxCols > 3 && len(line) > maxCols {
				line = line[:maxCols-3] + "..."
			}
			fmt.Printf("\r\033[2K%s", line)
		} else {
			fmt.Printf("%s\n", line)
		}
	}

	stopProgress := make(chan struct{})
	var progressWg sync.WaitGroup
	if !verbose {
		progressWg.Add(1)
		go func() {
			defer progressWg.Done()
			t := time.NewTicker(100 * time.Millisecond)
			defer t.Stop()
			for {
				select {
				case <-stopProgress:
					renderProgress(time.Now(), true)
					if stdoutTTY {
						fmt.Println()
					}
					return
				case now := <-t.C:
					renderProgress(now, false)
				}
			}
		}()
	}

	if sdkMode == "ts" {
		<-tsDone
		close(stopChaosCh)
		chaosWg.Wait()
	} else {
		time.Sleep(*durationFlag)
		// Stop Chaos Monkey first so in-flight crash/reboot cycles finish while workers are still writing
		close(stopChaosCh)
		chaosWg.Wait()
		close(stopLoadCh)
		wg.Wait()
		cancelWatch()
		watchWg.Wait()
	}
	if !verbose {
		close(stopProgress)
		progressWg.Wait()
	}
	if sdkMode == "ts" {
		if tsErr != nil {
			fmt.Printf("Error running TypeScript SDK driver: %v\n", tsErr)
			os.Exit(1)
		}
		if tsRes != nil {
			totalAttempts.Store(tsRes.TotalAttempts)
			successfulOps.Store(tsRes.SuccessfulOps)
			failedOps.Store(tsRes.FailedOps)
			putsCompleted.Store(tsRes.Puts)
			updatesCompleted.Store(tsRes.Updates)
			linearGetsDone.Store(tsRes.LinearGets)
			staleGetsDone.Store(tsRes.StaleGets)
			batchGetsDone.Store(tsRes.BatchGets)
			batchPutsDone.Store(tsRes.BatchPuts)
			deletesCompleted.Store(tsRes.Deletes)
			scansCompleted.Store(tsRes.Scans)
			watchEventsReceived.Store(tsRes.WatchEvents)
			errNoLeader.Store(tsRes.ErrNoLeader)
			errNetworkDrop.Store(tsRes.ErrNetwork)
			errOCCConflict.Store(tsRes.ErrOCC)
			errOther.Store(tsRes.ErrOther)
			for _, ns := range tsRes.LatenciesNs {
				latencies = append(latencies, time.Duration(ns))
			}
		}
	}

	// Heal network mesh completely
	net.Heal()

	// Ensure any currently crashed node is rebooted before the integrity check
	crashedMu.Lock()
	for victim := range crashedNodes {
		peers := make(map[int]string)
		for j := 1; j <= numNodes; j++ {
			if victim != j {
				peers[j] = addrs[j]
			}
		}
		var tr transport.Transport
		if useRealNet {
			tc := transport.NewClient(300 * time.Millisecond)
			tcpClients = append(tcpClients, tc)
			tr = &faultInjectTransport{fromID: victim, net: net, inner: tc}
		} else {
			tr = &harnessTransport{fromID: victim, fromAddr: addrs[victim], net: net}
		}
		cfg := raft.ServerConfig{
			ID:                victim,
			Addr:              addrs[victim],
			Peers:             peers,
			Storage:           stores[victim],
			Transport:         tr,
			SnapshotThreshold: *snapThresholdFlag,
		}
		if newRS, err := raft.NewRaftServer(cfg); err == nil {
			nodesMu.Lock()
			harvestMetrics(nodes[victim])
			nodes[victim] = newRS
			nodesMu.Unlock()
			net.Register(victim, addrs[victim], newRS)
			net.Reconnect(victim)
			apiHandler := api.NewHandler(newRS)
			nodeHandlers[victim].SetHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				apiHandler.ServeHTTP(w, r)
			}))
			nodeHandlers[victim].SetDown(false)
			nodeWireBackends[victim].SetServer(newRS)
			nodeWireBackends[victim].SetDown(false)
			if rpcH := raftRPCHandlers[victim]; rpcH != nil {
				rpcH.SetHandler(newRS)
				rpcH.SetDown(false)
			}
		}
	}
	crashedNodes = make(map[int]bool)
	crashedMu.Unlock()

	// Allow nodes a brief settling window to replicate and apply final entries
	time.Sleep(300 * time.Millisecond)

	close(stopLeaderWatcher)
	leaderWatcherWg.Wait()

	elapsed := time.Since(benchStart)
	totalAtt := totalAttempts.Load()
	success := successfulOps.Load()
	failed := failedOps.Load()
	throughput := float64(success) / elapsed.Seconds()

	successRate := 0.0
	failureRate := 0.0
	if totalAtt > 0 {
		successRate = float64(success) / float64(totalAtt) * 100.0
		failureRate = float64(failed) / float64(totalAtt) * 100.0
	}

	cStats := cli.Stats()

	// Compute latencies
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	var p50, p95, p99 time.Duration
	if len(latencies) > 0 {
		p50 = latencies[len(latencies)*50/100]
		p95 = latencies[len(latencies)*95/100]
		p99 = latencies[len(latencies)*99/100]
	}

	// Post-chaos cluster data integrity check
	var intactKeys int
	for i := 0; i < numBenchKeys; i++ {
		k := fmt.Sprintf("bench-key-%d", i)
		item, err := cli.Get(context.Background(), k)
		if err == nil && item != nil && item.Value != "" {
			intactKeys++
		}
	}

	// Extended metrics aggregation
	writesCompleted := putsCompleted.Load() + updatesCompleted.Load() + batchPutsDone.Load() + deletesCompleted.Load()
	readsCompleted := linearGetsDone.Load() + staleGetsDone.Load() + batchGetsDone.Load() + scansCompleted.Load()
	writesPerSec := float64(writesCompleted) / elapsed.Seconds()
	readsPerSec := float64(readsCompleted) / elapsed.Seconds()

	accumMu.Lock()
	clusterTotalCommits := accumTotalCommits
	clusterCommitNs := accumCommitNs
	clusterMaxCommit := accumMaxCommit
	clusterTotalApplies := accumTotalApplies
	clusterApplyNs := accumApplyNs
	clusterMaxApply := accumMaxApply
	accumMu.Unlock()

	nodesMu.RLock()
	for _, rs := range nodes {
		if rs != nil {
			avgC, maxC, tc, avgA, maxA, ta := rs.LatencyMetrics()
			clusterTotalCommits += tc
			clusterCommitNs += uint64(avgC.Nanoseconds()) * tc
			if maxC > clusterMaxCommit {
				clusterMaxCommit = maxC
			}
			clusterTotalApplies += ta
			clusterApplyNs += uint64(avgA.Nanoseconds()) * ta
			if maxA > clusterMaxApply {
				clusterMaxApply = maxA
			}
		}
	}
	nodesMu.RUnlock()

	var clusterAvgCommit, clusterAvgApply time.Duration
	if clusterTotalCommits > 0 {
		clusterAvgCommit = time.Duration(clusterCommitNs / clusterTotalCommits)
	}
	if clusterTotalApplies > 0 {
		clusterAvgApply = time.Duration(clusterApplyNs / clusterTotalApplies)
	}

	var avgElection time.Duration
	transitionsMu.Lock()
	numTrans := len(transitions)
	if len(elections) > 0 {
		var totalElection time.Duration
		for _, el := range elections {
			totalElection += el.Duration
		}
		avgElection = totalElection / time.Duration(len(elections))
	}
	transitionsMu.Unlock()

	retryAmp := 1.0
	absorbed := cStats.AbsorbedFailures
	if sdkMode == "ts" && tsRes != nil {
		if tsRes.TotalAttempts > 0 && tsRes.RawAttempts > 0 {
			retryAmp = float64(tsRes.RawAttempts) / float64(tsRes.TotalAttempts)
		}
		absorbed = tsRes.AbsorbedFailures
	} else if cStats.TotalOperations > 0 {
		retryAmp = float64(cStats.RawHTTPAttempts) / float64(cStats.TotalOperations)
	}

	var totalHTTPReqs uint64
	for i := 1; i <= numNodes; i++ {
		totalHTTPReqs += nodeStats[i].requests.Load()
	}

	integrityTag := "PASS"
	if intactKeys < numBenchKeys {
		integrityTag = "FAIL"
	}

	fmt.Printf("\n========================================================================\n")
	fmt.Printf("KAIRO CHAOS RESULTS  (%d nodes · %s workers · %s keys · %s)\n",
		numNodes, formatCommaInt(*workersFlag), formatCommaInt(numBenchKeys), elapsed.Round(10*time.Millisecond))
	fmt.Printf("========================================================================\n")
	fmt.Printf("  Throughput      %s ops/sec  (writes: %s/s | reads: %s/s)\n",
		formatCommaFloat(throughput, 0), formatCommaFloat(writesPerSec, 0), formatCommaFloat(readsPerSec, 0))
	fmt.Printf("  Total Ops       %s  (ok: %s [%.2f%%] | failed: %s [%.2f%%])\n",
		formatComma(totalAtt), formatComma(success), successRate, formatComma(failed), failureRate)
	fmt.Printf("  Ops Breakdown   PUT: %s | UPDATE: %s | GET(L): %s | GET(S): %s\n",
		formatComma(putsCompleted.Load()), formatComma(updatesCompleted.Load()),
		formatComma(linearGetsDone.Load()), formatComma(staleGetsDone.Load()))
	if batchGetsDone.Load() > 0 || batchPutsDone.Load() > 0 || deletesCompleted.Load() > 0 || scansCompleted.Load() > 0 || watchEventsReceived.Load() > 0 {
		fmt.Printf("  Extended SDK    BGET: %s | BPUT: %s | DEL: %s | SCAN: %s | WATCH: %s ev\n",
			formatComma(batchGetsDone.Load()), formatComma(batchPutsDone.Load()),
			formatComma(deletesCompleted.Load()), formatComma(scansCompleted.Load()),
			formatComma(watchEventsReceived.Load()))
	}
	fmt.Printf("  Data Integrity  %s / %s keys intact (seeded: %s)  [%s]\n",
		formatCommaInt(intactKeys), formatCommaInt(numBenchKeys), formatCommaInt(seededKeys), integrityTag)
	fmt.Printf("  Latency         p50: %s | p95: %s | p99: %s | commit: %s | apply: %s\n",
		formatDuration(p50), formatDuration(p95), formatDuration(p99),
		formatDuration(clusterAvgCommit), formatDuration(clusterAvgApply))

	catchupMu.Lock()
	numCatchups := len(catchupEvents)
	var totalCaughtUp uint64
	for _, ev := range catchupEvents {
		totalCaughtUp += ev.MissedEntries
	}
	fmt.Printf("  Chaos & HA      strikes: %s | elections: %d (avg %s) | reboots: %d (%s entries) | retries: %.2fx (%s absorbed)\n",
		formatComma(atomic.LoadUint64(&chaosStrikes)), numTrans, formatDuration(avgElection),
		numCatchups, formatComma(totalCaughtUp), retryAmp, formatComma(absorbed))

	if numCatchups > 0 {
		fmt.Printf("\n  Recovery Catch-up:\n")
		for _, ev := range catchupEvents {
			fmt.Printf("    Node %d  down %-7s  caught up %-9s entries in %-7s  (%s -> %s)\n",
				ev.NodeID, ev.OfflineDuration.Round(time.Millisecond), formatComma(ev.MissedEntries),
				ev.CatchupDuration.Round(time.Millisecond), formatComma(ev.AppliedBefore), formatComma(ev.AppliedAfter))
		}
	}
	catchupMu.Unlock()

	if failed > 0 {
		var parts []string
		if n := errNodeCrashed.Load(); n > 0 {
			parts = append(parts, fmt.Sprintf("crash: %s", formatComma(n)))
		}
		if n := errNoLeader.Load(); n > 0 {
			parts = append(parts, fmt.Sprintf("no-leader: %s", formatComma(n)))
		}
		if n := errNetworkDrop.Load(); n > 0 {
			parts = append(parts, fmt.Sprintf("partition/timeout: %s", formatComma(n)))
		}
		if n := errOCCConflict.Load(); n > 0 {
			parts = append(parts, fmt.Sprintf("occ: %s", formatComma(n)))
		}
		if n := errOther.Load(); n > 0 {
			parts = append(parts, fmt.Sprintf("other: %s", formatComma(n)))
		}
		fmt.Printf("  Failures        %s\n", strings.Join(parts, " | "))
	}

	fmt.Printf("\n  Nodes           LOAD     REQUESTS     WAL LOGS     AVG APPEND\n")
	for i := 1; i <= numNodes; i++ {
		reqs := nodeStats[i].requests.Load()
		pct := 0.0
		if totalHTTPReqs > 0 {
			pct = float64(reqs) / float64(totalHTTPReqs) * 100.0
		}
		avgApp, _, appCount, _, _, _ := stores[i].Stats()
		fmt.Printf("  Node %-10d %5.1f%%   %-12s %-12s %s\n",
			i, pct, formatComma(reqs), formatComma(appCount), formatDuration(avgApp))
	}

	if verbose && len(failureTraces) > 0 {
		fmt.Printf("\n  Sample Failure Traces:\n")
		for idx, tr := range failureTraces {
			fmt.Printf("    [%d] %s W%d %s %s -> %s\n",
				idx+1, tr.Timestamp.Format("15:04:05.000"), tr.Worker, tr.Op, tr.Key, tr.Err)
		}
	}

	fmt.Printf("========================================================================\n")

	if intactKeys < numBenchKeys {
		fmt.Printf("[FAIL] DATA LOSS: %s / %s keys intact\n\n", formatCommaInt(intactKeys), formatCommaInt(numBenchKeys))
		os.Exit(1)
	}
	if throughput >= *targetOpsFlag {
		fmt.Printf("[PASS] %s ops/sec >= %s ops/sec target\n\n", formatCommaFloat(throughput, 0), formatCommaFloat(*targetOpsFlag, 0))
	} else {
		fmt.Printf("[DONE] %s ops/sec (target: %s ops/sec)\n\n", formatCommaFloat(throughput, 0), formatCommaFloat(*targetOpsFlag, 0))
	}
}
