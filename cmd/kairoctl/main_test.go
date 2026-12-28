package main

import (
	"bytes"
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/api"
	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
	"github.com/ABUDIYAAAA/kairo/pkg/client"
)

func TestHotBackupVerifyAndOfflineRestore(t *testing.T) {
	srv, err := raft.NewRaftServer(raft.ServerConfig{
		ID:         1,
		Addr:       "127.0.0.1:18111",
		ClientAddr: "127.0.0.1:19111",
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
		t.Fatal("failed to elect leader")
	}

	if _, err := srv.Put("prod/a", "alpha"); err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	if _, err := srv.Put("prod/b", "beta"); err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	mgr := auth.NewStaticManager("admin", "secret")
	ts := httptest.NewServer(api.NewHandler(srv, mgr))
	defer ts.Close()

	c, err := client.New(client.Config{
		Endpoints: []string{ts.URL},
		Username:  "admin",
		Password:  "secret",
		ForceHTTP: true,
	})
	if err != nil {
		t.Fatalf("client.New failed: %v", err)
	}
	defer func() { _ = c.Close() }()

	// 1. Download hot backup via GET /backup
	var buf bytes.Buffer
	if _, err := c.Cluster().Backup(context.Background(), &buf); err != nil {
		t.Fatalf("Cluster.Backup failed: %v", err)
	}

	tmpDir := t.TempDir()
	snapPath := filepath.Join(tmpDir, "cluster.snap")
	if err := os.WriteFile(snapPath, buf.Bytes(), 0644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	// 2. Verify snapshot via kairoctl's VerifySnapshotFile
	snap, err := VerifySnapshotFile(snapPath)
	if err != nil {
		t.Fatalf("VerifySnapshotFile failed: %v", err)
	}
	if len(snap.Entries) != 2 {
		t.Fatalf("expected 2 entries in backup, got %d", len(snap.Entries))
	}

	// 3. Flip 1 byte -> VerifySnapshotFile must reject
	corruptPath := filepath.Join(tmpDir, "corrupt.snap")
	bad := append([]byte(nil), buf.Bytes()...)
	bad[len(bad)-1] ^= 0xFF
	if err := os.WriteFile(corruptPath, bad, 0644); err != nil {
		t.Fatalf("WriteFile corrupt failed: %v", err)
	}
	if _, err := VerifySnapshotFile(corruptPath); err == nil {
		t.Fatal("expected VerifySnapshotFile to fail on bit-flipped backup")
	}

	// 4. Offline restore into a brand-new FileStorage directory and boot a new RaftServer
	restoreDir := filepath.Join(tmpDir, "restored-node")
	if _, err := RestoreSnapshotFile(snapPath, restoreDir, 10, 2); err != nil {
		t.Fatalf("RestoreSnapshotFile failed: %v", err)
	}

	fs, err := storage.OpenFileStorage(restoreDir)
	if err != nil {
		t.Fatalf("OpenFileStorage on restored dir failed: %v", err)
	}
	defer func() { _ = fs.Close() }()

	restoredSrv, err := raft.NewRaftServer(raft.ServerConfig{
		ID:      1,
		Addr:    "127.0.0.1:18112",
		Storage: fs,
	})
	if err != nil {
		t.Fatalf("NewRaftServer on restored snapshot failed: %v", err)
	}
	defer restoredSrv.Stop()

	itA, err := restoredSrv.Get("prod/a")
	if err != nil || itA.Value != "alpha" {
		t.Fatalf("restored key prod/a mismatch: (%+v, %v)", itA, err)
	}
	itB, err := restoredSrv.Get("prod/b")
	if err != nil || itB.Value != "beta" {
		t.Fatalf("restored key prod/b mismatch: (%+v, %v)", itB, err)
	}
}
