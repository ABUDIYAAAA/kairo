package raft_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
	"github.com/ABUDIYAAAA/kairo/internal/wire"
	"github.com/ABUDIYAAAA/kairo/pkg/client"
)

func TestKRP1NativeLeasesTTLPutAndStreamingBackup(t *testing.T) {
	srv, err := raft.NewRaftServer(raft.ServerConfig{
		ID:         1,
		Addr:       freeTCPAddr(t),
		ClientAddr: freeTCPAddr(t),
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
	binAddr := freeTCPAddr(t)
	wireSrv, err := wire.NewServer(binAddr, srv, mgr)
	if err != nil {
		t.Fatalf("wire.NewServer failed: %v", err)
	}
	defer wireSrv.Close()

	// Pure KRP1 binary client (no HTTP server listening on binAddr at all!).
	c, err := client.New(client.Config{
		Endpoints: []string{"kairo://" + binAddr},
		Username:  "admin",
		Password:  "secret",
	})
	if err != nil {
		t.Fatalf("client.New failed: %v", err)
	}
	defer func() { _ = c.Close() }()

	ctx := context.Background()

	// 1. Native KRP1 OpLeaseGrant + OpLeaseKeepAlive + OpPut(WithLease) + OpLeaseRevoke
	lease, err := c.GrantLease(ctx, 5*time.Second)
	if err != nil || lease.ID == 0 {
		t.Fatalf("KRP1 GrantLease failed: (%+v, %v)", lease, err)
	}
	if _, err := c.KeepAliveLease(ctx, lease.ID); err != nil {
		t.Fatalf("KRP1 KeepAliveLease failed: %v", err)
	}
	if _, err := c.Put(ctx, "krp1/lock", "holder", client.WithLease(lease.ID)); err != nil {
		t.Fatalf("KRP1 Put(WithLease) failed: %v", err)
	}
	if _, err := c.Put(ctx, "krp1/ttl", "ephemeral", client.WithTTL(200*time.Millisecond)); err != nil {
		t.Fatalf("KRP1 Put(WithTTL) failed: %v", err)
	}

	// Verify streaming WriteHotBackup produces a valid CRC32C KSNP envelope containing krp1/lock.
	var buf bytes.Buffer
	if err := srv.WriteHotBackup(&buf); err != nil {
		t.Fatalf("WriteHotBackup failed: %v", err)
	}
	payload, err := storage.DecodeSnapshotFile(buf.Bytes())
	if err != nil {
		t.Fatalf("DecodeSnapshotFile failed: %v", err)
	}
	restored := state.NewKVStore()
	defer restored.Close()
	if err := restored.Restore(payload); err != nil {
		t.Fatalf("Restore streamed backup failed: %v", err)
	}
	if got, err := restored.Get("krp1/lock"); err != nil || got.Value != "holder" {
		t.Fatalf("expected krp1/lock in streamed backup, got (%+v, %v)", got, err)
	}

	// Revoke lease over KRP1 -> deletes krp1/lock immediately.
	if err := c.RevokeLease(ctx, lease.ID); err != nil {
		t.Fatalf("KRP1 RevokeLease failed: %v", err)
	}
	if _, err := c.Get(ctx, "krp1/lock"); !errors.Is(err, client.ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound after KRP1 RevokeLease, got %v", err)
	}

	// TTL key expires automatically via KRP1 Put(WithTTL).
	time.Sleep(300 * time.Millisecond)
	if _, err := c.Get(ctx, "krp1/ttl"); !errors.Is(err, client.ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound after TTL expiry, got %v", err)
	}
}
