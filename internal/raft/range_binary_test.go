package raft_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/api"
	"github.com/ABUDIYAAAA/kairo/internal/auth"
	"github.com/ABUDIYAAAA/kairo/internal/raft"
	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
	"github.com/ABUDIYAAAA/kairo/internal/wire"
	"github.com/ABUDIYAAAA/kairo/pkg/client"
)

func TestRangeAndBinaryValuesHTTPAndKRP1(t *testing.T) {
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

	// Start HTTP server.
	httpSrv := httptest.NewServer(api.NewHandler(srv, mgr))
	defer httpSrv.Close()

	// Start KRP1 binary server.
	binAddr := freeTCPAddr(t)
	wireSrv, err := wire.NewServer(binAddr, srv, mgr)
	if err != nil {
		t.Fatalf("wire.NewServer failed: %v", err)
	}
	defer wireSrv.Close()

	ctx := context.Background()

	clients := []struct {
		name string
		cfg  client.Config
	}{
		{
			name: "HTTP",
			cfg: client.Config{
				Endpoints: []string{httpSrv.URL},
				Username:  "admin",
				Password:  "secret",
				ForceHTTP: true,
			},
		},
		{
			name: "KRP1",
			cfg: client.Config{
				Endpoints: []string{"kairo://" + binAddr},
				Username:  "admin",
				Password:  "secret",
			},
		},
	}

	rawPayload := []byte{0x00, 0xFF, 0xFE, 0x80, 0x01, 0x00, 0x42, 0xDE, 0xAD, 0xBE, 0xEF}

	for _, tc := range clients {
		t.Run(tc.name, func(t *testing.T) {
			c, err := client.New(tc.cfg)
			if err != nil {
				t.Fatalf("client.New failed: %v", err)
			}
			defer func() { _ = c.Close() }()

			prefix := fmt.Sprintf("rng/%s/", tc.name)
			for i := 9; i >= 0; i-- {
				k := fmt.Sprintf("%sk%02d", prefix, i)
				v := fmt.Sprintf("v%02d", i)
				if _, err := c.Put(ctx, k, v); err != nil {
					t.Fatalf("Put(%s): %v", k, err)
				}
			}

			// Paginate [prefix+"k02", prefix+"k08") with limit=2.
			var gotKeys []string
			cursor := ""
			for {
				res, err := c.Range(ctx, prefix+"k02", prefix+"k08",
					client.WithLimit(2),
					client.WithCursor(cursor),
				)
				if err != nil {
					t.Fatalf("Range failed: %v", err)
				}
				for _, kv := range res.KVs {
					gotKeys = append(gotKeys, kv.Key)
				}
				if !res.More {
					break
				}
				cursor = res.NextCursor
			}
			wantKeys := []string{
				prefix + "k02", prefix + "k03", prefix + "k04",
				prefix + "k05", prefix + "k06", prefix + "k07",
			}
			if len(gotKeys) != len(wantKeys) {
				t.Fatalf("expected %v, got %v", wantKeys, gotKeys)
			}
			for i := range wantKeys {
				if gotKeys[i] != wantKeys[i] {
					t.Fatalf("key[%d]: got %q want %q", i, gotKeys[i], wantKeys[i])
				}
			}

			// KeysOnly + stale read.
			ko, err := c.Range(ctx, prefix+"k00", prefix+"k03",
				client.WithKeysOnly(true),
				client.WithRangeStale(true),
			)
			if err != nil {
				t.Fatalf("Range KeysOnly failed: %v", err)
			}
			if len(ko.KVs) != 3 {
				t.Fatalf("expected 3 keys, got %d", len(ko.KVs))
			}
			for _, kv := range ko.KVs {
				if kv.Value != "" {
					t.Fatalf("expected empty value for KeysOnly, got %q", kv.Value)
				}
			}

			// Raw binary PutBytes / GetBytes round-trip.
			binKey := fmt.Sprintf("bin/%s/blob", tc.name)
			putRes, err := c.PutBytes(ctx, binKey, rawPayload)
			if err != nil {
				t.Fatalf("PutBytes failed: %v", err)
			}
			if !bytes.Equal(putRes.Value, rawPayload) {
				t.Fatalf("PutBytes returned wrong bytes: got %x want %x", putRes.Value, rawPayload)
			}

			getRes, err := c.GetBytes(ctx, binKey)
			if err != nil {
				t.Fatalf("GetBytes failed: %v", err)
			}
			if !bytes.Equal(getRes.Value, rawPayload) {
				t.Fatalf("GetBytes returned wrong bytes: got %x want %x", getRes.Value, rawPayload)
			}
		})
	}
}
