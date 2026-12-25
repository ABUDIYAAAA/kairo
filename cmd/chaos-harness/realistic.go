package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/transport"
)

// faultInjectTransport wraps a real TCP transport.Client so Chaos Monkey
// partitions, node crashes, and packet loss still apply over real TCP Raft RPCs.
type faultInjectTransport struct {
	fromID int
	net    *harnessNetwork
	inner  *transport.Client
}

func (t *faultInjectTransport) checkDrop(addr string) error {
	t.net.mu.RLock()
	toID, ok := t.net.addrToID[addr]
	t.net.mu.RUnlock()
	if !ok || t.net.shouldDrop(t.fromID, toID) {
		return fmt.Errorf("network partition / timeout to %s", addr)
	}
	t.net.applyDelay()
	return nil
}

func (t *faultInjectTransport) RequestVote(addr string, args *transport.RequestVoteArgs, reply *transport.RequestVoteReply) error {
	if err := t.checkDrop(addr); err != nil {
		return err
	}
	return t.inner.RequestVote(addr, args, reply)
}

func (t *faultInjectTransport) AppendEntries(addr string, args *transport.AppendEntriesArgs, reply *transport.AppendEntriesReply) error {
	if err := t.checkDrop(addr); err != nil {
		return err
	}
	return t.inner.AppendEntries(addr, args, reply)
}

func (t *faultInjectTransport) InstallSnapshot(addr string, args *transport.InstallSnapshotArgs, reply *transport.InstallSnapshotReply) error {
	if err := t.checkDrop(addr); err != nil {
		return err
	}
	return t.inner.InstallSnapshot(addr, args, reply)
}

func (t *faultInjectTransport) ClientForward(addr string, args *transport.ClientForwardArgs, reply *transport.ClientForwardReply) error {
	if err := t.checkDrop(addr); err != nil {
		return err
	}
	return t.inner.ClientForward(addr, args, reply)
}

func (t *faultInjectTransport) Close() error {
	return t.inner.Close()
}

// dynamicRaftRPC allows a real TCP transport.Server to swap its underlying RaftServer
// across simulated node crashes and reboots without rebinding the TCP port.
type dynamicRaftRPC struct {
	mu      sync.RWMutex
	handler transport.RaftHandler
	down    bool
}

func (d *dynamicRaftRPC) SetHandler(h transport.RaftHandler) {
	d.mu.Lock()
	d.handler = h
	d.mu.Unlock()
}

func (d *dynamicRaftRPC) SetDown(down bool) {
	d.mu.Lock()
	d.down = down
	d.mu.Unlock()
}

func (d *dynamicRaftRPC) current() (transport.RaftHandler, error) {
	d.mu.RLock()
	h := d.handler
	down := d.down
	d.mu.RUnlock()
	if down || h == nil {
		return nil, fmt.Errorf("node offline (crashed)")
	}
	return h, nil
}

func (d *dynamicRaftRPC) RequestVote(args *transport.RequestVoteArgs, reply *transport.RequestVoteReply) error {
	h, err := d.current()
	if err != nil {
		return err
	}
	return h.RequestVote(args, reply)
}

func (d *dynamicRaftRPC) AppendEntries(args *transport.AppendEntriesArgs, reply *transport.AppendEntriesReply) error {
	h, err := d.current()
	if err != nil {
		return err
	}
	return h.AppendEntries(args, reply)
}

func (d *dynamicRaftRPC) InstallSnapshot(args *transport.InstallSnapshotArgs, reply *transport.InstallSnapshotReply) error {
	h, err := d.current()
	if err != nil {
		return err
	}
	return h.InstallSnapshot(args, reply)
}

func (d *dynamicRaftRPC) ClientForward(args *transport.ClientForwardArgs, reply *transport.ClientForwardReply) error {
	h, err := d.current()
	if err != nil {
		return err
	}
	return h.ClientForward(args, reply)
}

type tsDriverResult struct {
	TotalAttempts    uint64    `json:"total_attempts"`
	SuccessfulOps    uint64    `json:"successful_ops"`
	FailedOps        uint64    `json:"failed_ops"`
	Puts             uint64    `json:"puts"`
	Updates          uint64    `json:"updates"`
	LinearGets       uint64    `json:"linear_gets"`
	StaleGets        uint64    `json:"stale_gets"`
	BatchGets        uint64    `json:"batch_gets"`
	BatchPuts        uint64    `json:"batch_puts"`
	Deletes          uint64    `json:"deletes"`
	Scans            uint64    `json:"scans"`
	WatchEvents      uint64    `json:"watch_events"`
	ErrNoLeader      uint64    `json:"err_no_leader"`
	ErrNetwork       uint64    `json:"err_network"`
	ErrOCC           uint64    `json:"err_occ"`
	ErrOther         uint64    `json:"err_other"`
	LatenciesNs      []int64   `json:"latencies_ns"`
	RawAttempts      uint64    `json:"raw_attempts"`
	AbsorbedFailures uint64    `json:"absorbed_failures"`
}

func runTSSDKLoad(endpoints []string, user, pass string, workers, keys int, dur time.Duration, retries int, okCounter, errCounter *atomic.Uint64) (*tsDriverResult, error) {
	driverPath := filepath.Join("sdk", "typescript", "scripts", "chaos-driver.mjs")
	cmd := exec.Command("node", driverPath,
		"--endpoints", strings.Join(endpoints, ","),
		"--user", user,
		"--pass", pass,
		"--workers", fmt.Sprintf("%d", workers),
		"--keys", fmt.Sprintf("%d", keys),
		"--duration-ms", fmt.Sprintf("%d", dur.Milliseconds()),
		"--retries", fmt.Sprintf("%d", retries),
	)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("failed to attach stderr pipe for ts sdk driver: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("failed to start ts sdk driver: %w", err)
	}

	var errLines []string
	scanner := bufio.NewScanner(stderrPipe)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "PROGRESS ") {
			parts := strings.Fields(line)
			if len(parts) == 3 {
				if okv, e1 := strconv.ParseUint(parts[1], 10, 64); e1 == nil && okCounter != nil {
					okCounter.Store(okv)
				}
				if errv, e2 := strconv.ParseUint(parts[2], 10, 64); e2 == nil && errCounter != nil {
					errCounter.Store(errv)
				}
			}
			continue
		}
		errLines = append(errLines, line)
	}
	scanErr := scanner.Err()

	if err := cmd.Wait(); err != nil {
		return nil, fmt.Errorf("ts sdk driver failed: %w: %s", err, strings.TrimSpace(strings.Join(errLines, "\n")))
	}
	if scanErr != nil {
		return nil, fmt.Errorf("failed reading ts sdk driver stderr: %w", scanErr)
	}
	var res tsDriverResult
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &res); err != nil {
		return nil, fmt.Errorf("failed to parse ts sdk driver output: %w (raw: %s)", err, stdout.String())
	}
	return &res, nil
}
