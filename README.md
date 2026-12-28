# Kairo

Distributed, linearizable key-value store powered by Raft consensus, a crash-recoverable WAL, and a multiplexed binary wire protocol (`KRP1`) with HTTP/1.1 compatibility on the same port.

[![Go Version](https://img.shields.io/badge/Go-1.26+-00ADD8?style=flat&logo=go&logoColor=white)](https://go.dev/)
[![TypeScript SDK](https://img.shields.io/badge/SDK-@abudiyaaaa/kairo--js-3178C6?style=flat&logo=typescript&logoColor=white)](./sdk/typescript/README.md)
[![OpenAPI 3.1](https://img.shields.io/badge/OpenAPI-3.1.0-6BA539?style=flat&logo=openapiinitiative&logoColor=white)](./api/openapi.yaml)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](./LICENSE)

---

## Features

- **Raft consensus (`internal/raft`)**: Pure deterministic state machine separated from I/O, Pre-Vote (Ongaro §9.6), online membership changes (learners, promotion, removal), and zero-RTT leader leases.
- **Strict linearizability and stale reads**: Default reads verify leader quorum via Raft §8 ReadIndex. Pass `stale=true` for local in-memory reads.
- **Crash-recoverable storage (`internal/storage`)**: Pre-allocated segmented WAL (`*.wal`) with `WriteAt` + `fsync`, CRC32C checksums, torn-write recovery, durable `HardState` (`state.bin`), and point-in-time snapshots with O(1) segment-unlink compaction.
- **Multiplexed binary protocol (`KRP1`) + HTTP/1.1 (`internal/wire`)**: Single-port `MuxListener` serves both pipelined, out-of-order multiplexed binary TCP (default for Go and TypeScript SDKs) and REST/SSE HTTP/1.1.
- **Atomic CAS, OCC, batching, and watches**: Server-enforced `expected_version` CAS, client-side OCC retry loops, `OpBatch` (`BatchGet`/`BatchPut`) with parallel distinct-key write group-commit, prefix scans, and `since_rev` resumable watches.
- **Smart cluster proxy (`kairo-proxy`)**: Zero-decode `KRP1` binary frame proxy and HTTP/SSE router. Sends mutations to the leader and spreads stale reads and watches across followers.
- **Memory guardrails and auth**: Configurable `-max-memory` with `reject` (HTTP `507`) or `lru` eviction. Mandatory constant-time Basic Auth persisted to `auth.json` (`0600`).

---

## Quick Start (Docker)

### 1. Single Node (`docker run`)

Run a standalone Kairo node in seconds:

```bash
docker run -d --name kairo \
  -p 9000:9000 \
  -e KAIRO_ID=1 \
  -e KAIRO_CLUSTER_SIZE=1 \
  -e KAIRO_AUTH_USER=kairo \
  -e KAIRO_AUTH_PASSWORD=kairo-secret \
  -v kairo-data:/data \
  ghcr.io/abudiyaaaa/kairo:latest
```

Verify it is running and healthy:

```bash
curl -s http://127.0.0.1:9000/healthz
curl -s -u kairo:kairo-secret http://127.0.0.1:9000/status
```

Interactive OpenAPI docs are available at `http://127.0.0.1:9000/docs`.

Stop and remove the container:

```bash
docker rm -f kairo
docker volume rm kairo-data
```

### 2. Three-Node Cluster + Proxy (`docker compose`)

Save the following as `docker-compose.yml` and run `docker compose up -d`:

```yaml
services:
  kairo-1:
    image: ghcr.io/abudiyaaaa/kairo:latest
    hostname: kairo-1
    environment:
      - KAIRO_CLUSTER_SIZE=3
      - KAIRO_AUTH_USER=kairo
      - KAIRO_AUTH_PASSWORD=kairo-secret
    ports:
      - "9001:9000"
    volumes:
      - kairo-data-1:/data
    networks: [kairo-net]

  kairo-2:
    image: ghcr.io/abudiyaaaa/kairo:latest
    hostname: kairo-2
    environment:
      - KAIRO_CLUSTER_SIZE=3
      - KAIRO_AUTH_USER=kairo
      - KAIRO_AUTH_PASSWORD=kairo-secret
    ports:
      - "9002:9000"
    volumes:
      - kairo-data-2:/data
    networks: [kairo-net]

  kairo-3:
    image: ghcr.io/abudiyaaaa/kairo:latest
    hostname: kairo-3
    environment:
      - KAIRO_CLUSTER_SIZE=3
      - KAIRO_AUTH_USER=kairo
      - KAIRO_AUTH_PASSWORD=kairo-secret
    ports:
      - "9003:9000"
    volumes:
      - kairo-data-3:/data
    networks: [kairo-net]

  proxy:
    image: ghcr.io/abudiyaaaa/kairo:latest
    command: ["kairo-proxy"]
    hostname: kairo-proxy
    environment:
      - KAIRO_CLUSTER_SIZE=3
      - KAIRO_PROXY_LISTEN=:8999
      - KAIRO_AUTH_USER=kairo
      - KAIRO_AUTH_PASSWORD=kairo-secret
    ports:
      - "8999:8999"
    volumes:
      - kairo-proxy-data:/data
    depends_on: [kairo-1, kairo-2, kairo-3]
    networks: [kairo-net]

networks:
  kairo-net:

volumes:
  kairo-data-1:
  kairo-data-2:
  kairo-data-3:
  kairo-proxy-data:
```

Start the cluster:

```bash
docker compose up -d
docker compose ps
```

Endpoints exposed:

- Smart Proxy (HTTP + `KRP1` binary): `127.0.0.1:8999`
- Cluster nodes (HTTP + `KRP1` binary): `127.0.0.1:9001`, `127.0.0.1:9002`, `127.0.0.1:9003`
- API Explorer: `http://127.0.0.1:9001/docs`

### 3. From This Repository

```bash
git clone https://github.com/ABUDIYAAAA/kairo.git
cd kairo
docker compose up -d --build
# Or with Make:
# make start    (3-node cluster + proxy)
# make start-5  (5-node cluster + proxy)
# make status
# make stop
# make clean    (stops containers and removes volumes)
```

> Default local credentials are `kairo` / `kairo-secret`. Change `KAIRO_AUTH_USER` and `KAIRO_AUTH_PASSWORD` before exposing Kairo outside localhost.

---

## Using the SDKs

Both official SDKs speak the multiplexed binary `KRP1` protocol by default on the same port as HTTP (`8999` on proxy, `9000` on nodes), with automatic fallback to HTTP/1.1 when connecting to TLS, browsers, or HTTP-only endpoints.

### Go SDK (`pkg/client`)

Zero third-party dependencies.

```bash
go get github.com/ABUDIYAAAA/kairo/pkg/client
```

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ABUDIYAAAA/kairo/pkg/client"
)

func main() {
	cli, err := client.New(client.Config{
		Endpoints:      []string{"kairo://kairo:kairo-secret@127.0.0.1:8999"},
		RequestTimeout: 3 * time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer cli.Close()

	ctx := context.Background()

	// Write and linearizable read
	item, err := cli.Put(ctx, "app/theme", "dark")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("put %s=%s (v%d, rev %d)\n", item.Key, item.Value, item.Version, item.ModRevision)

	got, err := cli.Get(ctx, "app/theme")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("get %s=%s\n", got.Key, got.Value)

	// Local stale read (no quorum round-trip)
	stale, err := cli.Get(ctx, "app/theme", client.WithStale(true))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("stale get %s=%s\n", stale.Key, stale.Value)

	// Atomic Compare-And-Swap
	cas, err := cli.CompareAndSwap(ctx, "app/theme", item.Version, "light")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("cas updated to %s (v%d)\n", cas.Value, cas.Version)

	// OCC read-modify-write loop
	counter, err := cli.Update(ctx, "metrics/hits", func(cur *client.KeyValue) (string, error) {
		if cur == nil {
			return "1", nil
		}
		var n int
		fmt.Sscanf(cur.Value, "%d", &n)
		return fmt.Sprintf("%d", n+1), nil
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("counter=%s (v%d)\n", counter.Value, counter.Version)

	// Batch write and batch read (single KRP1 OpBatch frame)
	_, err = cli.BatchPut(ctx, []client.BatchPutItem{
		{Key: "cfg/a", Value: "1"},
		{Key: "cfg/b", Value: "2"},
	})
	if err != nil {
		log.Fatal(err)
	}
	batch, err := cli.BatchGet(ctx, []string{"cfg/a", "cfg/b", "cfg/missing"}, client.WithStale(true))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("batch results: %d items\n", len(batch))

	// Prefix scan
	items, err := cli.PrefixScan(ctx, "cfg/")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("prefix scan matched %d keys\n", len(items))

	// Real-time prefix watch (binary KRP1 stream, auto-resumes with since_rev)
	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	events := cli.Watch(watchCtx, "app/", client.WithPrefix(true))
	go func() {
		for resp := range events {
			if resp.Err != nil {
				log.Printf("watch error: %v", resp.Err)
				return
			}
			fmt.Printf("watch [%s] %s=%s (rev %d)\n", resp.Event.Type, resp.Event.Key, resp.Event.Value, resp.Event.ModRevision)
		}
	}()

	_, _ = cli.Put(ctx, "app/theme", "system")
	time.Sleep(100 * time.Millisecond)

	// Delete
	if _, err := cli.Delete(ctx, "app/theme"); err != nil {
		log.Fatal(err)
	}
}
```

Full reference: [`pkg/client/README.md`](./pkg/client/README.md).

### TypeScript / JavaScript SDK (`@abudiyaaaa/kairo-js`)

Zero runtime dependencies. Uses `KRP1` binary TCP in Node.js by default, with automatic `fetch`/SSE fallback for browsers, Bun, Deno, and Edge runtimes (or when `forceHttp: true` is set).

```bash
npm install @abudiyaaaa/kairo-js
# or
pnpm add @abudiyaaaa/kairo-js
```

```ts
import { KairoClient } from '@abudiyaaaa/kairo-js';

const client = new KairoClient({
  endpoints: ['kairo://kairo:kairo-secret@127.0.0.1:8999'],
  requestTimeoutMs: 3_000,
});

try {
  // Basic CRUD
  const created = await client.put('app/theme', 'dark');
  const current = await client.get('app/theme');
  const stale = await client.get('app/theme', { stale: true });
  console.log({ created, current, stale });

  // Atomic Compare-And-Swap
  await client.compareAndSwap('app/theme', created.version, 'light');

  // Typed JSON helpers and OCC update
  await client.putJson('services/api', { replicas: 3, region: 'us-east-1' });
  const updated = await client.updateJson<{ replicas: number; region: string }>(
    'services/api',
    (cur) => ({
      replicas: (cur?.value.replicas ?? 0) + 1,
      region: cur?.value.region ?? 'us-east-1',
    }),
  );
  console.log(updated.value);

  // Batch write and batch read (single KRP1 OpBatch frame with socket.cork coalescing)
  await client.batchPut([
    { key: 'cfg/a', value: '1' },
    { key: 'cfg/b', value: '2' },
  ]);
  const batch = await client.batchGet(['cfg/a', 'cfg/b', 'cfg/missing'], { stale: true });
  console.log(batch.map((x) => x?.value ?? null)); // ['1', '2', null]

  // Prefix scan
  const prefixed = await client.prefixScan('cfg/');
  console.log(prefixed.map((x) => `${x.key}=${x.value}`));

  // Real-time SSE watch with automatic reconnect and resume
  await using stream = client.watch('app/', { prefix: true, autoResync: true });
  await client.put('app/theme', 'system');
  for await (const event of stream) {
    console.log(`[${event.type}] ${event.key}=${event.value} (rev ${event.modRevision})`);
    break;
  }

  // Delete
  await client.delete('app/theme');
} finally {
  client.close();
}
```

Full reference: [`sdk/typescript/README.md`](./sdk/typescript/README.md).

---

## HTTP / `curl` Examples

All operational endpoints target the proxy (`127.0.0.1:8999`) or any node (`127.0.0.1:9001`–`9003`).

```bash
# Put
curl -s -u kairo:kairo-secret -X POST http://127.0.0.1:8999/put \
  -H "Content-Type: application/json" \
  -d '{"key": "app/theme", "value": "dark"}'

# Linearizable get
curl -s -u kairo:kairo-secret "http://127.0.0.1:8999/get?key=app/theme"

# Stale local get
curl -s -u kairo:kairo-secret "http://127.0.0.1:8999/get?key=app/theme&stale=true"

# Prefix scan
curl -s -u kairo:kairo-secret "http://127.0.0.1:8999/get?key=app/&prefix=true"

# Atomic Compare-And-Swap (create only if absent)
curl -s -u kairo:kairo-secret -X POST http://127.0.0.1:8999/put \
  -H "Content-Type: application/json" \
  -d '{"key": "locks/billing", "value": "worker-1", "expected_version": 0}'

# Watch stream (SSE)
curl -N -u kairo:kairo-secret "http://127.0.0.1:8999/watch?key=app/&prefix=true"

# Delete
curl -s -u kairo:kairo-secret -X POST http://127.0.0.1:8999/delete \
  -H "Content-Type: application/json" \
  -d '{"key": "app/theme"}'

# Status and membership
curl -s -u kairo:kairo-secret http://127.0.0.1:9001/status
curl -s -u kairo:kairo-secret http://127.0.0.1:9001/members
curl -s -u kairo:kairo-secret http://127.0.0.1:8999/proxy/status
```

---

## Architecture

```mermaid
flowchart LR
    subgraph Clients["Clients"]
        GoSDK["Go SDK (pkg/client)"]
        TSSDK["TypeScript SDK (@abudiyaaaa/kairo-js)"]
        HTTP["HTTP / curl / /docs"]
    end

    subgraph ProxyLayer["Smart Proxy (:8999)"]
        Proxy["kairo-proxy\nKRP1 Binary + HTTP/SSE"]
    end

    subgraph Cluster["Kairo Raft Cluster"]
        N1["Node 1 (Leader)\nClient :9001 | Raft TCP :8001"]
        N2["Node 2 (Follower)\nClient :9002 | Raft TCP :8002"]
        N3["Node 3 (Follower)\nClient :9003 | Raft TCP :8003"]
        N1 <--> N2
        N1 <--> N3
        N2 <--> N3
    end

    GoSDK --> Proxy
    TSSDK --> Proxy
    HTTP --> Proxy
    Proxy -->|"Writes / Linear Reads"| N1
    Proxy -->|"Stale Reads / Watches"| N2
    Proxy -->|"Stale Reads / Watches"| N3
```

---

## HTTP API Reference

| Method | Endpoint | Auth | Description |
| :--- | :--- | :---: | :--- |
| `GET` | `/healthz`, `/livez` | No | Health probes (`{"status":"ok"}`) |
| `GET` | `/docs`, `/openapi.yaml` | No | Scalar API UI and OpenAPI 3.1 spec |
| `GET` | `/status` | Yes | Node role, term, leader ID, peer health, memory stats |
| `GET` | `/get?key=<k>` | Yes | Linearizable read (`&stale=true`, `&prefix=true`) |
| `POST` | `/put` | Yes | Create/update key (optional `expected_version` for CAS) |
| `POST` | `/delete` | Yes | Delete key |
| `GET` | `/watch?key=<k>` | Yes | SSE watch (`&prefix=true`, `&since_rev=<n>`, `&progress=true`) |
| `POST` | `/snapshot` | Yes | Trigger immediate snapshot and WAL compaction |
| `GET` | `/members` | Yes | Voters, learners, peers, and health |
| `POST` | `/member/add` | Yes | Add non-voting learner (`{"id": 4, "addr": "..."}`) |
| `POST` | `/member/promote` | Yes | Promote learner to voter (`{"id": 4}`) |
| `POST` | `/member/remove` | Yes | Remove node (`{"id": 4}`) |
| `GET` | `/cluster/events` | Yes | SSE stream of leadership and topology changes |
| `GET` | `/proxy/status` | Yes | Proxy node discovery and load metrics |

Full documentation: [`docs/API.md`](./docs/API.md) | [`api/openapi.yaml`](./api/openapi.yaml). Regenerate with `make docs`.

---

## Configuration

Configuration priority: CLI flags > `KAIRO_*` environment variables > auto-discovery > defaults.

### Raft Node (`kairo`)

| CLI Flag | Env Var | Default | Description |
| :--- | :--- | :--- | :--- |
| `-id` | `KAIRO_ID` / `KAIRO_NODE_ID` | Hostname digits or `1` | Unique positive Node ID |
| `-addr` | `KAIRO_ADDR` | `0.0.0.0:8000` | Internal Raft TCP RPC address |
| `-client-addr` | `KAIRO_CLIENT_ADDR` | `0.0.0.0:9000` | Client HTTP + `KRP1` binary address |
| `-cluster-size` | `KAIRO_CLUSTER_SIZE` | `0` (`3` in Compose) | Auto-derives peer topology |
| `-peers` | `KAIRO_PEERS` | Auto-derived | Manual peer map (`2=127.0.0.1:8002,3=127.0.0.1:8003`) |
| `-peer-template` | `KAIRO_PEER_HOST_TEMPLATE` | `kairo-%d:8000` | Hostname template for auto-derived peers |
| `-data-dir` | `KAIRO_DATA_DIR` | `/data` or `data/node<id>` | Directory for WAL, snapshots, and `auth.json` |
| `-pre-vote` | `KAIRO_PRE_VOTE` | `true` | Enable Pre-Vote (Ongaro §9.6) |
| `-max-memory` | `KAIRO_MAX_MEMORY` | Unlimited (`0`) | Memory cap (`64KB`, `512MB`, `1GB`, etc.) |
| `-eviction-policy` | `KAIRO_EVICTION_POLICY` | `reject` | `reject` (HTTP `507`) or `lru` |
| `-log-level` | `KAIRO_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `-log-format` | `KAIRO_LOG_FORMAT` | `text` | `text` or `json` |
| - | `KAIRO_AUTH_USER` | `kairo` | Initial Basic Auth username (persisted to `auth.json`) |
| - | `KAIRO_AUTH_PASSWORD` | `kairo-secret` | Initial Basic Auth password (persisted to `auth.json`) |

On subsequent restarts, `<data-dir>/auth.json` takes precedence over `KAIRO_AUTH_*`. Purge volumes (`make clean`) to reset credentials in local dev.

### Smart Proxy (`kairo-proxy`)

| CLI Flag | Env Var | Default | Description |
| :--- | :--- | :--- | :--- |
| `-listen` | `KAIRO_PROXY_LISTEN` | `:8999` | Proxy HTTP + `KRP1` binary listen address |
| `-endpoints` | `KAIRO_PROXY_ENDPOINTS` | Auto-derived | Comma-separated seed node URLs |
| `-cluster-size` | `KAIRO_CLUSTER_SIZE` | `0` (`3` in Compose) | Auto-derives seed URLs |
| `-endpoint-template` | `KAIRO_CLIENT_HOST_TEMPLATE` | `http://kairo-%d:9000` | URL template for auto-derived nodes |
| `-poll-interval` | `KAIRO_PROXY_POLL_INTERVAL` | `1s` | Health probe interval |
| `-auth-user` | `KAIRO_AUTH_USER` | `kairo` | Auth username |
| `-auth-password` | `KAIRO_AUTH_PASSWORD` | `kairo-secret` | Auth password |

---

## Testing and Chaos Harness

```bash
make test-local                                         # Run Go tests on host
go test -race ./...                                     # Run with race detector
make test-sim                                           # Deterministic Raft simulation tests
go test -v -run TestLinearizability ./tests             # Wing & Gong linearizability checker
make test-containers                                    # Multi-node Testcontainers E2E suite
make chaos-harness NODES=3 WORKERS=100 KEYS=10000 DURATION=30s
make chaos-harness SDK=ts REALISTIC=true WORKERS=100 KEYS=10000 DURATION=30s
make help                                               # Show all Makefile targets and variables
```

TypeScript SDK tests:

```bash
cd sdk/typescript
npm run typecheck
npm run build
npm test
```

---

## Project Structure

```text
kairo/
├── api/                # OpenAPI 3.1 spec (openapi.yaml)
├── cmd/
│   ├── kairo/          # Raft node server binary
│   ├── kairo-proxy/    # Smart proxy binary (KRP1 + HTTP/SSE)
│   └── chaos-harness/  # Chaos testing and benchmark CLI
├── docs/               # Generated HTML and Markdown API docs
├── internal/
│   ├── api/            # HTTP and SSE handlers
│   ├── auth/           # Basic Auth and persistent auth.json
│   ├── raft/           # Deterministic Raft FSM and server loop
│   ├── state/          # Versioned KV store, CAS, memory limits, watchers
│   ├── storage/        # Pre-allocated fsync WAL, HardState, snapshots
│   ├── transport/      # Internal Raft peer TCP RPC transport
│   └── wire/           # Multiplexed KRP1 binary protocol and MuxListener
├── pkg/
│   ├── client/         # Zero-dependency Go SDK
│   └── proxy/          # Cluster tracker, WireProxy, HTTP/SSE router
├── sdk/typescript/     # Zero-dependency TypeScript SDK (@abudiyaaaa/kairo-js)
├── tests/              # Linearizability, simulation, Testcontainers, benchmarks
├── Dockerfile
├── docker-compose.yml
└── Makefile
```

---

## Contributing and License

- [Contributing Guide](./CONTRIBUTING.md)
- [Code of Conduct](./CODE_OF_CONDUCT.md)
- [Security Policy](./SECURITY.md)
- [Apache License 2.0](./LICENSE)
