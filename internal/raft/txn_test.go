package raft_test

import (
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

func TestMultiKeyTxnHTTPAndKRP1(t *testing.T) {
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
	httpSrv := httptest.NewServer(api.NewHandler(srv, mgr))
	defer httpSrv.Close()

	binAddr := freeTCPAddr(t)
	wireSrv, err := wire.NewServer(binAddr, srv, mgr)
	if err != nil {
		t.Fatalf("wire.NewServer failed: %v", err)
	}
	defer wireSrv.Close()

	ctx := context.Background()

	cases := []struct {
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

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := client.New(tc.cfg)
			if err != nil {
				t.Fatalf("client.New failed: %v", err)
			}
			defer func() { _ = c.Close() }()

			kA := fmt.Sprintf("txn/%s/a", tc.name)
			kB := fmt.Sprintf("txn/%s/b", tc.name)
			kTmp := fmt.Sprintf("txn/%s/tmp", tc.name)

			if _, err := c.Put(ctx, kA, "100"); err != nil {
				t.Fatalf("seed kA: %v", err)
			}
			if _, err := c.Put(ctx, kB, "200"); err != nil {
				t.Fatalf("seed kB: %v", err)
			}

			// 1. Atomic transfer (Then branch succeeds)
			res, err := c.Txn(ctx).
				If(
					client.CompareVersion(kA, client.TxnOpEq, 1),
					client.CompareValue(kB, client.TxnOpEq, "200"),
					client.CompareExists(kTmp, false),
				).
				Then(
					client.OpPut(kA, "50"),
					client.OpPut(kB, "250"),
					client.OpPut(kTmp, "ephemeral", client.WithTTL(5*time.Second)),
				).
				Else(
					client.OpGet(kA),
					client.OpGet(kB),
				).
				Commit()
			if err != nil {
				t.Fatalf("Txn Then failed: %v", err)
			}
			if !res.Succeeded || len(res.Results) != 3 {
				t.Fatalf("expected Succeeded=true with 3 results, got %+v", res)
			}

			gotA, err := c.Get(ctx, kA)
			if err != nil || gotA.Value != "50" || gotA.Version != 2 {
				t.Fatalf("unexpected kA after Txn: (%+v, %v)", gotA, err)
			}
			gotB, err := c.Get(ctx, kB)
			if err != nil || gotB.Value != "250" || gotB.Version != 2 {
				t.Fatalf("unexpected kB after Txn: (%+v, %v)", gotB, err)
			}

			// 2. Conflicting version triggers Else branch (reads current values without mutating)
			elseRes, err := c.Txn(ctx).
				If(client.CompareVersion(kA, client.TxnOpEq, 1)).
				Then(client.OpDelete(kA)).
				Else(client.OpGet(kA), client.OpGet(kB)).
				Commit()
			if err != nil {
				t.Fatalf("Txn Else failed: %v", err)
			}
			if elseRes.Succeeded || len(elseRes.Results) != 2 {
				t.Fatalf("expected Succeeded=false with 2 results, got %+v", elseRes)
			}
			if elseRes.Results[0].Value != "50" || elseRes.Results[1].Value != "250" {
				t.Fatalf("unexpected Else readback: %+v", elseRes.Results)
			}
		})
	}
}
