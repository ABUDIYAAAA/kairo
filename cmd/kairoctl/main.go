package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
	"github.com/ABUDIYAAAA/kairo/internal/tlsutil"
	"github.com/ABUDIYAAAA/kairo/pkg/client"
)

func usage() {
	fmt.Fprintf(os.Stderr, `kairoctl - Kairo Distributed KV Operational CLI

Usage:
  kairoctl [global flags] <command> [args...]

Global Flags:
  --endpoints <urls>   Comma-separated endpoints (env: KAIRO_ENDPOINTS, default: http://127.0.0.1:9000)
  --user <user>        Auth username (env: KAIRO_AUTH_USER, default: kairo)
  --password <pass>    Auth password (env: KAIRO_AUTH_PASSWORD)
  --tls-ca <path>      Optional CA certificate PEM for TLS/mTLS
  --json               Emit JSON output

Commands:
  get <key> [--stale]
  put <key> <value> [--ttl <duration>] [--lease <id>]
  delete <key>
  scan <prefix> [--stale]
  range <start> [end] [--limit N] [--cursor K] [--keys-only] [--stale]
  watch <key> [--prefix] [--since-rev <n>]

  lease grant <ttl>
  lease keepalive <id>
  lease revoke <id>

  cluster status
  cluster members
  cluster add <node-id> <raft-addr> <client-addr>
  cluster promote <node-id>
  cluster remove <node-id>
  cluster transfer-leader [target-id]

  snapshot save <file.snap>
  snapshot verify <file.snap>
  snapshot restore <file.snap> --data-dir <dir> [--index <n>] [--term <t>]
`)
}

type globalOpts struct {
	endpoints string
	user      string
	password  string
	tlsCA     string
	asJSON    bool
}

func newClient(g globalOpts) (*client.Client, error) {
	eps := strings.Split(g.endpoints, ",")
	var clean []string
	for _, ep := range eps {
		if s := strings.TrimSpace(ep); s != "" {
			clean = append(clean, s)
		}
	}
	cfg := client.Config{
		Endpoints: clean,
		Username:  g.user,
		Password:  g.password,
	}
	if g.tlsCA != "" {
		tlsCfg, err := tlsutil.BuildClientTLS(g.tlsCA, "", "", "", false)
		if err != nil {
			return nil, fmt.Errorf("invalid --tls-ca: %w", err)
		}
		cfg.TLSConfig = tlsCfg
	}
	return client.New(cfg)
}

func printOut(asJSON bool, v any, plain string) {
	if asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(v)
		return
	}
	fmt.Println(plain)
}

// VerifySnapshotFile validates the KSNP CRC32C envelope and decodes the inner v2 SnapshotState.
func VerifySnapshotFile(path string) (*state.SnapshotState, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read snapshot file: %w", err)
	}
	payload, err := storage.DecodeSnapshotFile(raw)
	if err != nil {
		return nil, fmt.Errorf("snapshot envelope verification failed: %w", err)
	}
	snap, err := state.DecodeSnapshot(payload)
	if err != nil {
		return nil, fmt.Errorf("snapshot v2 payload decode failed: %w", err)
	}
	return snap, nil
}

// RestoreSnapshotFile verifies path and offline-restores it into dataDir's FileStorage.
func RestoreSnapshotFile(path, dataDir string, index, term uint64) (*state.SnapshotState, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read snapshot file: %w", err)
	}
	payload, err := storage.DecodeSnapshotFile(raw)
	if err != nil {
		return nil, fmt.Errorf("snapshot envelope verification failed: %w", err)
	}
	snap, err := state.DecodeSnapshot(payload)
	if err != nil {
		return nil, fmt.Errorf("snapshot v2 payload decode failed: %w", err)
	}
	if index == 0 {
		index = snap.Revision
		if index == 0 {
			index = 1
		}
	}
	if term == 0 {
		term = 1
	}

	fs, err := storage.OpenFileStorage(dataDir)
	if err != nil {
		return nil, fmt.Errorf("failed to open target data dir %q: %w", dataDir, err)
	}
	defer func() { _ = fs.Close() }()

	if err := fs.SaveState(term, storage.NoVote); err != nil {
		return nil, fmt.Errorf("failed to persist hard state: %w", err)
	}
	meta := storage.SnapshotMeta{
		LastIncludedIndex: index,
		LastIncludedTerm:  term,
	}
	if err := fs.SaveSnapshot(meta, payload); err != nil {
		return nil, fmt.Errorf("failed to write restored snapshot: %w", err)
	}
	return snap, nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("kairoctl", flag.ContinueOnError)
	fs.Usage = usage
	defEndpoints := os.Getenv("KAIRO_ENDPOINTS")
	if defEndpoints == "" {
		defEndpoints = "http://127.0.0.1:9000"
	}
	defUser := os.Getenv("KAIRO_AUTH_USER")
	if defUser == "" {
		defUser = "kairo"
	}
	defPass := os.Getenv("KAIRO_AUTH_PASSWORD")

	var g globalOpts
	fs.StringVar(&g.endpoints, "endpoints", defEndpoints, "Comma-separated cluster endpoints")
	fs.StringVar(&g.user, "user", defUser, "Auth username")
	fs.StringVar(&g.password, "password", defPass, "Auth password")
	fs.StringVar(&g.tlsCA, "tls-ca", "", "Optional CA PEM file")
	fs.BoolVar(&g.asJSON, "json", false, "Emit JSON output")

	if err := fs.Parse(args); err != nil {
		return err
	}
	rest := fs.Args()
	if len(rest) == 0 {
		usage()
		return fmt.Errorf("command required")
	}

	cmd := rest[0]
	sub := rest[1:]
	ctx := context.Background()

	// Offline snapshot commands do not require connecting to a live cluster.
	if cmd == "snapshot" && len(sub) >= 2 && (sub[0] == "verify" || sub[0] == "restore") {
		return runSnapshotCmd(ctx, g, sub)
	}

	cli, err := newClient(g)
	if err != nil {
		return err
	}
	defer func() { _ = cli.Close() }()

	switch cmd {
	case "get":
		f := flag.NewFlagSet("get", flag.ContinueOnError)
		stale := f.Bool("stale", false, "Allow stale local read")
		if err := f.Parse(sub); err != nil {
			return err
		}
		if f.NArg() < 1 {
			return fmt.Errorf("usage: kairoctl get <key> [--stale]")
		}
		kv, err := cli.Get(ctx, f.Arg(0), client.WithStale(*stale))
		if err != nil {
			return err
		}
		printOut(g.asJSON, kv, fmt.Sprintf("%s=%s (version=%d, mod_revision=%d)", kv.Key, kv.Value, kv.Version, kv.ModRevision))
		return nil

	case "put":
		f := flag.NewFlagSet("put", flag.ContinueOnError)
		ttl := f.Duration("ttl", 0, "Optional key TTL (e.g. 10s)")
		leaseID := f.Uint64("lease", 0, "Optional distributed lease ID")
		if err := f.Parse(sub); err != nil {
			return err
		}
		if f.NArg() < 2 {
			return fmt.Errorf("usage: kairoctl put <key> <value> [--ttl 10s] [--lease <id>]")
		}
		var opts []client.PutOption
		if *ttl > 0 {
			opts = append(opts, client.WithTTL(*ttl))
		}
		if *leaseID > 0 {
			opts = append(opts, client.WithLease(*leaseID))
		}
		kv, err := cli.Put(ctx, f.Arg(0), f.Arg(1), opts...)
		if err != nil {
			return err
		}
		printOut(g.asJSON, kv, fmt.Sprintf("OK %s (version=%d, mod_revision=%d)", kv.Key, kv.Version, kv.ModRevision))
		return nil

	case "delete", "del":
		if len(sub) < 1 {
			return fmt.Errorf("usage: kairoctl delete <key>")
		}
		kv, err := cli.Delete(ctx, sub[0])
		if err != nil {
			return err
		}
		printOut(g.asJSON, kv, fmt.Sprintf("DELETED %s (mod_revision=%d)", kv.Key, kv.ModRevision))
		return nil

	case "scan":
		f := flag.NewFlagSet("scan", flag.ContinueOnError)
		stale := f.Bool("stale", false, "Allow stale local scan")
		if err := f.Parse(sub); err != nil {
			return err
		}
		if f.NArg() < 1 {
			return fmt.Errorf("usage: kairoctl scan <prefix> [--stale]")
		}
		kvs, err := cli.PrefixScan(ctx, f.Arg(0), client.WithStale(*stale))
		if err != nil {
			return err
		}
		if g.asJSON {
			printOut(true, kvs, "")
			return nil
		}
		for _, kv := range kvs {
			fmt.Printf("%s=%s (version=%d, rev=%d)\n", kv.Key, kv.Value, kv.Version, kv.ModRevision)
		}
		return nil

	case "range":
		f := flag.NewFlagSet("range", flag.ContinueOnError)
		limit := f.Int("limit", 0, "Max keys to return (0 = unlimited)")
		cursor := f.String("cursor", "", "Resume strictly after cursor key")
		keysOnly := f.Bool("keys-only", false, "Return keys and metadata only")
		stale := f.Bool("stale", false, "Allow stale local read")
		if err := f.Parse(sub); err != nil {
			return err
		}
		startKey := ""
		endKey := ""
		if f.NArg() >= 1 {
			startKey = f.Arg(0)
		}
		if f.NArg() >= 2 {
			endKey = f.Arg(1)
		}
		res, err := cli.Range(ctx, startKey, endKey,
			client.WithLimit(*limit),
			client.WithCursor(*cursor),
			client.WithKeysOnly(*keysOnly),
			client.WithRangeStale(*stale),
		)
		if err != nil {
			return err
		}
		if g.asJSON {
			printOut(true, res, "")
			return nil
		}
		for _, kv := range res.KVs {
			if *keysOnly {
				fmt.Printf("%s (version=%d, rev=%d)\n", kv.Key, kv.Version, kv.ModRevision)
			} else {
				fmt.Printf("%s=%s (version=%d, rev=%d)\n", kv.Key, kv.Value, kv.Version, kv.ModRevision)
			}
		}
		if res.More {
			fmt.Printf("# more=true next_cursor=%s\n", res.NextCursor)
		}
		return nil

	case "watch":
		f := flag.NewFlagSet("watch", flag.ContinueOnError)
		prefix := f.Bool("prefix", false, "Watch prefix")
		sinceRev := f.Uint64("since-rev", 0, "Replay events strictly after revision")
		if err := f.Parse(sub); err != nil {
			return err
		}
		if f.NArg() < 1 {
			return fmt.Errorf("usage: kairoctl watch <key> [--prefix] [--since-rev <n>]")
		}
		wch := cli.Watch(ctx, f.Arg(0), client.WithPrefix(*prefix), client.WithSinceRevision(*sinceRev))
		for resp := range wch {
			if resp.Err != nil {
				return resp.Err
			}
			printOut(g.asJSON, resp.Event, fmt.Sprintf("[%s] %s=%s (ver=%d, rev=%d)", resp.Event.Type, resp.Event.Key, resp.Event.Value, resp.Event.Version, resp.Event.ModRevision))
		}
		return nil

	case "lease":
		return runLeaseCmd(ctx, cli, g, sub)

	case "cluster":
		return runClusterCmd(ctx, cli, g, sub)

	case "snapshot":
		return runSnapshotCmdWithClient(ctx, cli, g, sub)

	default:
		usage()
		return fmt.Errorf("unknown command %q", cmd)
	}
}

func runLeaseCmd(ctx context.Context, cli *client.Client, g globalOpts, sub []string) error {
	if len(sub) < 2 {
		return fmt.Errorf("usage: kairoctl lease <grant|keepalive|revoke> <arg>")
	}
	switch sub[0] {
	case "grant":
		ttl, err := time.ParseDuration(sub[1])
		if err != nil {
			return fmt.Errorf("invalid ttl %q: %w", sub[1], err)
		}
		lease, err := cli.GrantLease(ctx, ttl)
		if err != nil {
			return err
		}
		printOut(g.asJSON, lease, fmt.Sprintf("LEASE %d (ttl_ms=%d, expires_at=%d)", lease.ID, lease.TTLMs, lease.ExpiresAt))
		return nil
	case "keepalive":
		id, err := strconv.ParseUint(sub[1], 10, 64)
		if err != nil {
			return fmt.Errorf("invalid lease id %q: %w", sub[1], err)
		}
		lease, err := cli.KeepAliveLease(ctx, id)
		if err != nil {
			return err
		}
		printOut(g.asJSON, lease, fmt.Sprintf("RENEWED %d (expires_at=%d)", lease.ID, lease.ExpiresAt))
		return nil
	case "revoke":
		id, err := strconv.ParseUint(sub[1], 10, 64)
		if err != nil {
			return fmt.Errorf("invalid lease id %q: %w", sub[1], err)
		}
		if err := cli.RevokeLease(ctx, id); err != nil {
			return err
		}
		printOut(g.asJSON, map[string]any{"status": "revoked", "lease_id": id}, fmt.Sprintf("REVOKED %d", id))
		return nil
	default:
		return fmt.Errorf("unknown lease subcommand %q", sub[0])
	}
}

func runClusterCmd(ctx context.Context, cli *client.Client, g globalOpts, sub []string) error {
	if len(sub) < 1 {
		return fmt.Errorf("usage: kairoctl cluster <status|members|add|promote|remove|transfer-leader>")
	}
	cc := cli.Cluster()
	switch sub[0] {
	case "status":
		st, err := cc.Status(ctx)
		if err != nil {
			return err
		}
		printOut(g.asJSON, st, fmt.Sprintf("node=%d role=%s term=%d leader=%d applied=%d rev=%d", st.NodeID, st.Role, st.Term, st.LeaderID, st.LastApplied, st.Revision))
		return nil
	case "members":
		m, err := cc.Members(ctx)
		if err != nil {
			return err
		}
		printOut(g.asJSON, m, fmt.Sprintf("leader=%d term=%d voters=%v learners=%v", m.LeaderID, m.Term, m.Voters, m.Learners))
		return nil
	case "add":
		if len(sub) < 4 {
			return fmt.Errorf("usage: kairoctl cluster add <node-id> <raft-addr> <client-addr>")
		}
		id, err := strconv.Atoi(sub[1])
		if err != nil {
			return err
		}
		res, err := cc.AddMember(ctx, id, sub[2], sub[3])
		if err != nil {
			return err
		}
		printOut(g.asJSON, res, fmt.Sprintf("ADDED learner %d (voters=%v learners=%v)", id, res.Voters, res.Learners))
		return nil
	case "promote":
		if len(sub) < 2 {
			return fmt.Errorf("usage: kairoctl cluster promote <node-id>")
		}
		id, err := strconv.Atoi(sub[1])
		if err != nil {
			return err
		}
		res, err := cc.PromoteMember(ctx, id)
		if err != nil {
			return err
		}
		printOut(g.asJSON, res, fmt.Sprintf("PROMOTED %d (voters=%v)", id, res.Voters))
		return nil
	case "remove":
		if len(sub) < 2 {
			return fmt.Errorf("usage: kairoctl cluster remove <node-id>")
		}
		id, err := strconv.Atoi(sub[1])
		if err != nil {
			return err
		}
		res, err := cc.RemoveMember(ctx, id)
		if err != nil {
			return err
		}
		printOut(g.asJSON, res, fmt.Sprintf("REMOVED %d (voters=%v)", id, res.Voters))
		return nil
	case "transfer-leader":
		target := 0
		if len(sub) >= 2 {
			id, err := strconv.Atoi(sub[1])
			if err != nil {
				return err
			}
			target = id
		}
		if err := cc.TransferLeader(ctx, target); err != nil {
			return err
		}
		printOut(g.asJSON, map[string]any{"status": "transferring", "target_id": target}, fmt.Sprintf("TRANSFERRING leadership (target_id=%d)", target))
		return nil
	default:
		return fmt.Errorf("unknown cluster subcommand %q", sub[0])
	}
}

func runSnapshotCmd(_ context.Context, g globalOpts, sub []string) error {
	switch sub[0] {
	case "verify":
		snap, err := VerifySnapshotFile(sub[1])
		if err != nil {
			return err
		}
		printOut(g.asJSON, map[string]any{
			"status":   "valid",
			"revision": snap.Revision,
			"keys":     len(snap.Entries),
			"leases":   len(snap.Leases),
		}, fmt.Sprintf("VALID snapshot: revision=%d keys=%d leases=%d", snap.Revision, len(snap.Entries), len(snap.Leases)))
		return nil

	case "restore":
		f := flag.NewFlagSet("restore", flag.ContinueOnError)
		dataDir := f.String("data-dir", "", "Target node data directory")
		index := f.Uint64("index", 0, "Snapshot last_included_index (defaults to snapshot revision)")
		term := f.Uint64("term", 1, "Snapshot last_included_term")
		if err := f.Parse(sub[2:]); err != nil {
			return err
		}
		if *dataDir == "" {
			return fmt.Errorf("usage: kairoctl snapshot restore <file.snap> --data-dir <dir>")
		}
		snap, err := RestoreSnapshotFile(sub[1], *dataDir, *index, *term)
		if err != nil {
			return err
		}
		printOut(g.asJSON, map[string]any{
			"status":   "restored",
			"data_dir": *dataDir,
			"revision": snap.Revision,
			"keys":     len(snap.Entries),
			"leases":   len(snap.Leases),
		}, fmt.Sprintf("RESTORED snapshot to %s (revision=%d keys=%d leases=%d)", *dataDir, snap.Revision, len(snap.Entries), len(snap.Leases)))
		return nil
	default:
		return fmt.Errorf("unknown offline snapshot command %q", sub[0])
	}
}

func runSnapshotCmdWithClient(ctx context.Context, cli *client.Client, g globalOpts, sub []string) error {
	if len(sub) < 2 || sub[0] != "save" {
		return fmt.Errorf("usage: kairoctl snapshot <save|verify|restore> <file.snap>")
	}
	var buf bytes.Buffer
	n, err := cli.Cluster().Backup(ctx, &buf)
	if err != nil {
		return err
	}
	// Verify integrity before writing to disk
	payload, err := storage.DecodeSnapshotFile(buf.Bytes())
	if err != nil {
		return fmt.Errorf("downloaded backup failed CRC32C verification: %w", err)
	}
	snap, err := state.DecodeSnapshot(payload)
	if err != nil {
		return fmt.Errorf("downloaded backup failed v2 payload decode: %w", err)
	}
	if err := os.WriteFile(sub[1], buf.Bytes(), 0644); err != nil {
		return err
	}
	printOut(g.asJSON, map[string]any{
		"status":   "saved",
		"path":     sub[1],
		"bytes":    n,
		"revision": snap.Revision,
		"keys":     len(snap.Entries),
		"leases":   len(snap.Leases),
	}, fmt.Sprintf("SAVED hot backup to %s (%d bytes, revision=%d, keys=%d, leases=%d)", sub[1], n, snap.Revision, len(snap.Entries), len(snap.Leases)))
	return nil
}
