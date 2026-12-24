<div align="center">

# ⚡ Kairo

**A fast, fault-tolerant, distributed key-value store powered by the Raft consensus protocol.**

[![Go Version](https://img.shields.io/badge/Go-1.26+-00ADD8?style=flat&logo=go&logoColor=white)](https://go.dev/)
[![TypeScript SDK](https://img.shields.io/badge/SDK-@abudiyaaaa/kairo--js-3178C6?style=flat&logo=typescript&logoColor=white)](./sdk/typescript/README.md)
[![OpenAPI 3.1](https://img.shields.io/badge/OpenAPI-3.1.0-6BA539?style=flat&logo=openapiinitiative&logoColor=white)](./api/openapi.yaml)
[![Docker Ready](https://img.shields.io/badge/Docker-Compose%20Ready-2496ED?style=flat&logo=docker&logoColor=white)](./docker-compose.yml)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](./LICENSE)

*Strong consistency when you need truth. Sub-millisecond reads when you need speed. Zero data loss when machines fail.*

[What is Kairo?](#-what-is-kairo-in-plain-english) •
[Quick Start](#-quick-start-5-minutes) •
[Usage Examples](#-usage-examples) •
[Architecture](#-architecture) •
[Configuration](#%EF%B8%8F-configuration) •
[Testing & Chaos](#-testing-verification--chaos-engineering) •
[Contributing](./CONTRIBUTING.md)

</div>

---

## 💡 What Is Kairo? (In Plain English)

Imagine a group of notebooks kept by a team of coordinators. Whenever someone writes down an important piece of information—like a setting, a lock, or which server is in charge—a majority of the team agrees on the exact update and writes it down permanently before confirming it back to you.

If one coordinator's desk catches fire or loses power, the rest of the team keeps working seamlessly without losing a single note. When the missing coordinator comes back, they automatically catch up on everything they missed.

**That is Kairo.**

Kairo is a **distributed key-value database**—meaning it stores simple `key -> value` pairs (like a dictionary or JSON map) safely replicated across multiple servers (a **cluster**). Even if servers crash, restart, or lose network connectivity, Kairo stays accurate and available.

### Common Use Cases

| Use Case | How Kairo Helps |
| :--- | :--- |
| **Feature Flags & Live Config** | Store application settings once; every service receives instant real-time updates via **Watch** streams. |
| **Distributed Locks & Leader Election** | Use atomic **Compare-And-Swap (CAS)** so only one worker acquires a lock or job at a time. |
| **Service Discovery** | Track healthy microservices and endpoints under key prefixes (e.g., `/services/payments/`). |
| **Shared Counters & Quotas** | Safely update shared state from hundreds of concurrent workers using built-in **Optimistic Concurrency Control (OCC)**. |
| **High-Availability Metadata** | Replace fragile single-node config stores with a crash-recoverable, quorum-backed cluster. |

### Why Kairo?

- **Easy to try, easy to operate:** Spin up a full 3-node or 5-node cluster plus a smart routing proxy with a single `make start` command—no complicated setup required.
- **Built-in Interactive API Explorer:** Open `http://127.0.0.1:9001/docs` in your browser to inspect and test every endpoint visually.
- **Zero-dependency SDKs:** Official, lightweight [Go](./pkg/client/README.md) and [TypeScript / JavaScript](./sdk/typescript/README.md) SDKs with automatic retries, failover, and streaming watches.
- **Rigorously verified:** Tested with deterministic network simulation, a formal **Wing & Gong linearizability checker**, Docker Testcontainers, and a built-in chaos benchmark harness.

---

## ✨ Key Capabilities

### Consensus & Data Safety
- **Pure Deterministic Raft FSM (`internal/raft`)**: Clean separation of consensus logic (zero goroutines, zero locks, zero I/O inside the core state machine) from networking and disk I/O.
- **Strict Linearizability (Raft §8 ReadIndex)**: Default reads verify leader quorum before responding—eliminating stale reads during network partitions.
- **Sub-Millisecond Stale Reads**: Opt-in `?stale=true` reads directly from local node memory with zero network coordination.
- **Pre-Vote Protocol (Ongaro §9.6)**: Enabled by default to prevent partitioned nodes from causing disruptive leader elections when rejoining.
- **Crash-Recoverable Storage (`internal/storage`)**: Synchronous `fsync`-backed segmented write-ahead log (`*.wal`) with CRC32C integrity verification, durable binary `HardState` (`state.bin`), and O(1) segment-unlink log compaction via point-in-time snapshots (`snapshot.dat` / `snapshot.meta`).

### Developer & Operations Features
- **Atomic CAS & OCC Loops**: Server-enforced `expected_version` checks (`CompareAndSwap`) and client-side retry loops with exponential backoff + jitter.
- **Zero-Loss Real-Time Watches (SSE)**: Subscribe to exact keys or prefixes over Server-Sent Events (`text/event-stream`) with `since_rev` historical replay and automatic reconnection.
- **Dynamic Cluster Membership**: Add non-voting **Learners**, promote caught-up learners to **Voters**, and safely remove nodes online without downtime.
- **Smart L7 Cluster Proxy (`kairo-proxy`)**: Automatically routes mutations to the current Raft leader, distributes reads across healthy nodes, and isolates long-lived SSE watch streams to followers/learners.
- **Memory Guardrails**: Configurable `-max-memory` capacity limits (e.g., `512MB`, `1GB`) with either `reject` (HTTP `507 Insufficient Storage`) or `lru` eviction policies.
- **Mandatory Authentication**: Constant-time HTTP Basic Auth persisted across restarts in `auth.json` (`0600` permissions), with `/healthz`, `/livez`, `/docs`, and `/openapi.yaml` accessible for probes and documentation.

---

## 🏗 Architecture

```mermaid
flowchart LR
    subgraph Clients["Applications & Users"]
        GoSDK["Go SDK\n(pkg/client)"]
        TSSDK["TypeScript SDK\n(@abudiyaaaa/kairo-js)"]
        HTTP["HTTP / curl / Browser\n(/docs)"]
    end

    subgraph ProxyLayer["Optional L7 Routing Layer"]
        Proxy["Kairo Smart Proxy\n(:8999)\n• Writes → Leader\n• Reads → Healthy Nodes\n• Watches → Followers"]
    end

    subgraph Cluster["Kairo Raft Cluster"]
        direction TB
        N1["Node 1 (Leader)\nHTTP :9001 | Raft TCP :8001\nWAL + Snapshots (/data)"]
        N2["Node 2 (Follower)\nHTTP :9002 | Raft TCP :8002\nWAL + Snapshots (/data)"]
        N3["Node 3 (Follower)\nHTTP :9003 | Raft TCP :8003\nWAL + Snapshots (/data)"]
        N1 <-->|"Raft RPC (TCP)"| N2
        N1 <-->|"Raft RPC (TCP)"| N3
        N2 <-->|"Raft RPC (TCP)"| N3
    end

    GoSDK --> Proxy
    TSSDK --> Proxy
    HTTP --> Proxy
    GoSDK -.->|"Direct Seed Endpoints"| Cluster
    Proxy -->|"PUT / DELETE / CAS / Member"| N1
    Proxy -->|"GET / Watch (SSE)"| N2
    Proxy -->|"GET / Watch (SSE)"| N3
```

### How Requests Flow

1. **Writes (`POST /put`, `POST /delete`)**: Routed to the Raft **Leader** (or transparently forwarded if sent to a follower). The leader appends the command to its WAL, replicates it to a majority quorum, commits it, applies it to the versioned KV state machine, notifies watchers, and returns the committed `version` and global `mod_revision`.
2. **Linearizable Reads (`GET /get`)**: Verified via **Raft §8 ReadIndex**—the leader confirms quorum leadership via heartbeats and ensures the serving node has applied up to the read index before returning the value.
3. **Stale Reads (`GET /get?stale=true`)**: Served immediately from local memory for maximum throughput and minimal latency.
4. **Watches (`GET /watch`)**: Streamed over Server-Sent Events (`text/event-stream`). Every mutation emits a monotonically ordered `mod_revision`, allowing clients to reconnect and replay missed events via `since_rev`.

---

## 🚀 Quick Start (5 Minutes)

### Option A: Docker (Recommended — Easiest for Everyone)

You only need **[Docker Desktop](https://www.docker.com/products/docker-desktop/)** (or Docker Engine + Compose) and `make` (optional). No Go or Node.js installation required!

**1. Clone the repository**

```bash
git clone https://github.com/ABUDIYAAAA/kairo.git
cd kairo
```

**2. (Optional) Customize credentials & settings**

```bash
cp .env.example .env
# Edit .env to set your own KAIRO_AUTH_USER and KAIRO_AUTH_PASSWORD
```

> **Default local credentials:** Username `kairo` / Password `kairo-secret`.
> Always change these before deploying anywhere outside your local machine!

**3. Start a 3-node cluster + Smart Proxy**

```bash
make start
# Or without make:
# docker compose up -d --build
```

*(Want a 5-node cluster instead? Run `make start-5` or `docker compose --profile 5-node up -d --build`.)*

**4. Check that everything is healthy**

```bash
make status
```

You now have:
- **Smart Proxy (recommended entry point):** `http://127.0.0.1:8999`
- **Direct Cluster Nodes:** `http://127.0.0.1:9001`, `http://127.0.0.1:9002`, `http://127.0.0.1:9003`
- **Interactive API Docs (open in your browser):** [`http://127.0.0.1:9001/docs`](http://127.0.0.1:9001/docs)

**5. Stop or clean up when finished**

```bash
make stop     # Stop containers (preserves stored data)
make clean    # Stop containers AND wipe persistent data volumes
```

---

### Option B: Run Locally Without Docker (From Source)

Requires **Go 1.26+**.

```bash
# Build and start a 3-node local cluster in the background
make start-local

# Check running processes
make status-local

# Stop the local cluster
make stop-local
```

Or run a single standalone node manually for quick local experiments:

```bash
go run ./cmd/kairo -id=1 -addr=127.0.0.1:8001 -client-addr=127.0.0.1:9001 -data-dir=./data/node1
```

---

## 🧪 Usage Examples

### 1. Visual Browser Playground (No Terminal Needed)

With the cluster running, open **[http://127.0.0.1:9001/docs](http://127.0.0.1:9001/docs)** in any web browser. You'll get an interactive Scalar API Reference powered by [`api/openapi.yaml`](./api/openapi.yaml) where you can explore schemas, authorize with Basic Auth (`kairo` / `kairo-secret`), and execute live requests against your cluster.

---

### 2. HTTP / `curl` Examples

All examples below talk to the Smart Proxy on port `8999` (or you can target any node on `9001`–`9003`).

**Store a key (`PUT`)**

```bash
curl -s -u kairo:kairo-secret -X POST http://127.0.0.1:8999/put \
  -H "Content-Type: application/json" \
  -d '{"key": "app/theme", "value": "dark"}'
```

```json
{"key":"app/theme","mod_revision":1,"status":"ok","value":"dark","version":1}
```

**Read a key with strong linearizability (`GET`)**

```bash
curl -s -u kairo:kairo-secret "http://127.0.0.1:8999/get?key=app/theme"
```

**Fast local stale read (bypasses Raft quorum)**

```bash
curl -s -u kairo:kairo-secret "http://127.0.0.1:8999/get?key=app/theme&stale=true"
```

**Scan all keys sharing a prefix**

```bash
curl -s -u kairo:kairo-secret "http://127.0.0.1:8999/get?key=app/&prefix=true"
```

**Atomic Compare-And-Swap (only succeeds if current version matches)**

```bash
# Create ONLY if key does not exist (expected_version = 0)
curl -s -u kairo:kairo-secret -X POST http://127.0.0.1:8999/put \
  -H "Content-Type: application/json" \
  -d '{"key": "locks/billing", "value": "worker-42", "expected_version": 0}'

# Update ONLY if key is still at version 1 (returns 409 Conflict if changed concurrently)
curl -s -u kairo:kairo-secret -X POST http://127.0.0.1:8999/put \
  -H "Content-Type: application/json" \
  -d '{"key": "locks/billing", "value": "worker-42-renewed", "expected_version": 1}'
```

**Watch keys in real time (Server-Sent Events)**

```bash
curl -N -u kairo:kairo-secret "http://127.0.0.1:8999/watch?key=app/&prefix=true"
```

**Delete a key**

```bash
curl -s -u kairo:kairo-secret -X POST http://127.0.0.1:8999/delete \
  -H "Content-Type: application/json" \
  -d '{"key": "app/theme"}'
```

**Inspect cluster & proxy health**

```bash
curl -s -u kairo:kairo-secret http://127.0.0.1:9001/status
curl -s -u kairo:kairo-secret http://127.0.0.1:9001/members
curl -s -u kairo:kairo-secret http://127.0.0.1:8999/proxy/status
```

---

### 3. Go Client SDK (`pkg/client`)

Zero third-party dependencies. Supports connection pooling, automatic leader/endpoint failover, `kairo://` & `kairos://` URIs, CAS, OCC `Update` loops, and zero-loss streaming `Watch`.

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

	// Write a value
	item, err := cli.Put(ctx, "feature/checkout_v2", "enabled")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Saved %s=%s (v%d, rev %d)\n", item.Key, item.Value, item.Version, item.ModRevision)

	// Linearizable read
	got, err := cli.Get(ctx, "feature/checkout_v2")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Read value: %s\n", got.Value)

	// Safe concurrent counter update via OCC loop
	updated, err := cli.Update(ctx, "metrics/signups", func(cur *client.KeyValue) (string, error) {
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
	fmt.Printf("Counter is now %s (v%d)\n", updated.Value, updated.Version)
}
```

👉 See the full **[Go Client SDK Guide](./pkg/client/README.md)** for `Watch`, `PrefixScan`, `Stats()`, error handling, and production tuning.

---

### 4. TypeScript / JavaScript SDK (`@abudiyaaaa/kairo-js`)

Zero runtime dependencies. Works in **Node 18+**, **Bun**, **Deno**, **Cloudflare Workers**, and **browsers**.

```bash
pnpm add @abudiyaaaa/kairo-js
# or
npm install @abudiyaaaa/kairo-js
```

```ts
import { KairoClient } from '@abudiyaaaa/kairo-js';

const client = new KairoClient({
  endpoints: ['kairo://kairo:kairo-secret@127.0.0.1:8999'],
  requestTimeoutMs: 3_000,
});

// Typed JSON helpers
await client.putJson('services/api', { replicas: 3, region: 'us-east-1' });
const cfg = await client.getJson<{ replicas: number; region: string }>('services/api');
console.log(cfg.value); // { replicas: 3, region: 'us-east-1' }

// Real-time SSE Watch with automatic failover & resume
await using stream = client.watch('services/', { prefix: true, autoResync: true });
for await (const event of stream) {
  console.log(`[${event.type}] ${event.key} = ${event.value} (rev ${event.modRevision})`);
  break;
}

client.close();
```

👉 See the full **[TypeScript SDK Guide](./sdk/typescript/README.md)** for `client.cluster` admin APIs, `compareAndSwap`, `updateJson`, and `stats()`.

---

## 📡 HTTP API Quick Reference

Every operational endpoint enforces HTTP Basic Auth and returns cluster metadata headers (`X-Kairo-Leader-Id`, `X-Kairo-Term`, `X-Kairo-Conf-Rev`, and `X-Kairo-Active-Peers` from the leader).

| Method | Endpoint | Auth | Description |
| :--- | :--- | :---: | :--- |
| `GET` | `/healthz`, `/livez` | No | Liveness / health probes (`{"status":"ok"}`) |
| `GET` | `/docs`, `/openapi.yaml` | No | Interactive Scalar UI & OpenAPI 3.1 specification |
| `GET` | `/status` | Yes | Node role, Raft term, leader ID, peer health, memory usage |
| `GET` | `/get?key=<k>` | Yes | Linearizable read (`&stale=true` for local read, `&prefix=true` for prefix scan) |
| `POST` | `/put` | Yes | Create/update key (`expected_version` enables atomic CAS) |
| `POST` | `/delete` | Yes | Delete a key via Raft consensus |
| `GET` | `/watch?key=<k>` | Yes | SSE stream (`&prefix=true`, `&since_rev=<n>`, `&progress=true`, `&stream=false`) |
| `POST` | `/snapshot` | Yes | Trigger immediate snapshot & Raft log compaction |
| `GET` | `/members` | Yes | List active voters, learners, peers, and peer health |
| `POST` | `/member/add` | Yes | Add a new non-voting **Learner** node (`{"id": 4, "addr": "..."}`) |
| `POST` | `/member/promote` | Yes | Promote a caught-up Learner to a voting **Voter** (`{"id": 4}`) |
| `POST` | `/member/remove` | Yes | Remove a node from the cluster (`{"id": 4}`) |
| `GET` | `/cluster/events` | Yes | Real-time SSE stream of leadership and topology changes |
| `GET` | `/proxy/status` | Yes | *(Proxy only)* Live view of discovered nodes, leader, and routing load |

📚 Full API documentation: **[`docs/API.md`](./docs/API.md)** | **[`api/openapi.yaml`](./api/openapi.yaml)** | Regenerate docs with `make docs`.

---

## ⚙️ Configuration

Kairo resolves configuration in strict priority order:
1. **CLI Flags** (highest priority)
2. **Environment Variables (`KAIRO_*`)**
3. **Auto-Discovery** (e.g., node ID extracted from hostname like `kairo-2` → `2`, peers derived from `KAIRO_CLUSTER_SIZE`)
4. **Built-in Defaults**

### Raft Node (`kairo`)

| CLI Flag | Environment Variable | Default | Description |
| :--- | :--- | :--- | :--- |
| `-id` | `KAIRO_ID` / `KAIRO_NODE_ID` | Hostname digits or `1` | Unique positive integer Node ID |
| `-addr` | `KAIRO_ADDR` | `0.0.0.0:8000` | Internal Raft TCP RPC bind address |
| `-client-addr` | `KAIRO_CLIENT_ADDR` | `0.0.0.0:9000` | Client HTTP API bind address |
| `-cluster-size` | `KAIRO_CLUSTER_SIZE` | `0` (`3` in Compose) | Auto-derives peer topology when `-peers` is omitted |
| `-peers` | `KAIRO_PEERS` | Auto-derived | Manual peer map (e.g., `2=127.0.0.1:8002,3=127.0.0.1:8003`) |
| `-peer-template` | `KAIRO_PEER_HOST_TEMPLATE` | `kairo-%d:8000` | Hostname template for auto-derived Raft peers |
| `-data-dir` | `KAIRO_DATA_DIR` | `/data` or `data/node<id>` | Persistent directory for WAL, snapshots, and `auth.json` |
| `-pre-vote` | `KAIRO_PRE_VOTE` | `true` | Enable Ongaro §9.6 Pre-Vote protocol |
| `-max-memory` | `KAIRO_MAX_MEMORY` | Unlimited (`0`) | Memory limit (e.g., `64KB`, `512MB`, `1GB`) |
| `-eviction-policy` | `KAIRO_EVICTION_POLICY` | `reject` | Behavior when memory limit is hit: `reject` (HTTP 507) or `lru` |
| `-log-level` | `KAIRO_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `-log-format` | `KAIRO_LOG_FORMAT` | `text` | `text` or `json` (structured `slog` output) |
| — | `KAIRO_AUTH_USER` | `kairo` | Initial Basic Auth username (persisted on first boot) |
| — | `KAIRO_AUTH_PASSWORD` | `kairo-secret` | Initial Basic Auth password (persisted on first boot) |

> **Note on Authentication Persistence:** On first boot, credentials are written to `<data-dir>/auth.json` with `0600` permissions. On subsequent restarts, `auth.json` takes strict priority over environment variables. To rotate credentials in local Docker dev, purge the volumes (`make clean`) or update `auth.json` across nodes and proxy.

### Smart L7 Proxy (`kairo-proxy`)

| CLI Flag | Environment Variable | Default | Description |
| :--- | :--- | :--- | :--- |
| `-listen` | `KAIRO_PROXY_LISTEN` | `:8999` | Proxy HTTP listen address |
| `-endpoints` | `KAIRO_PROXY_ENDPOINTS` | Auto-derived | Comma-separated seed node URLs |
| `-cluster-size` | `KAIRO_CLUSTER_SIZE` | `0` (`3` in Compose) | Auto-derives seed URLs using endpoint template |
| `-endpoint-template` | `KAIRO_CLIENT_HOST_TEMPLATE` | `http://kairo-%d:9000` | URL template for auto-derived client endpoints |
| `-poll-interval` | `KAIRO_PROXY_POLL_INTERVAL` | `1s` | Interval between cluster topology health probes |
| `-auth-user` | `KAIRO_AUTH_USER` | `kairo` | Authentication username |
| `-auth-password` | `KAIRO_AUTH_PASSWORD` | `kairo-secret` | Authentication password |

---

## 🔬 Testing, Verification & Chaos Engineering

Kairo includes a multi-layered verification suite spanning unit tests, deterministic network simulations, formal linearizability checking, real Docker containers, and chaos benchmarks:

| Command | What It Tests |
| :--- | :--- |
| `make test-local` | Runs the entire Go test suite locally on your host |
| `go test -race ./...` | Runs all Go tests with Go's race detector enabled |
| `make test` | Runs unit & state machine tests inside an isolated `golang:alpine` container |
| `make test-sim` | Runs deterministic Raft network partition & failure simulations |
| `go test -v -run TestLinearizability ./tests` | Runs the formal **Wing & Gong linearizability history checker** under concurrent faults |
| `make test-containers` | Spins up real multi-node Kairo Docker clusters via `testcontainers-go` |
| `make test-chaos` | Runs high-throughput client chaos tests against an in-memory fault mesh |
| `make chaos-harness` | Runs the CLI chaos benchmark harness (`DURATION=10s WORKERS=50 CHAOS_RATE=200ms`) |
| `make chaos-harness-containers` | Runs chaos benchmarks against live Docker containers |
| `cd sdk/typescript && pnpm test` | Runs TypeScript SDK unit tests (Vitest) |
| `cd sdk/typescript && pnpm test:integration` | Runs TypeScript SDK end-to-end integration tests |

Example custom chaos run:

```bash
make chaos-harness NODES=5 DURATION=15s WORKERS=50 CHAOS_RATE=250ms TARGET_OPS=10000
```

---

## 📂 Project Structure

```text
kairo/
├── api/                    # Embedded OpenAPI 3.1 spec (openapi.yaml)
├── cmd/
│   ├── kairo/              # Raft node server binary & config resolution
│   ├── kairo-proxy/        # L7 leader-aware smart routing proxy binary
│   └── chaos-harness/      # Chaos testing & benchmarking CLI
├── docs/                   # Generated Redoc HTML & Markdown API reference
├── internal/
│   ├── api/                # HTTP & SSE handlers + response metadata headers
│   ├── auth/               # Constant-time Basic Auth & persistent auth.json
│   ├── raft/               # Pure deterministic Raft FSM + I/O server loop
│   ├── state/              # Versioned KV store, CAS, LRU/memory limits, WatcherHub
│   ├── storage/            # fsync WAL (CRC32), HardState, Snapshots, MemoryStorage
│   └── transport/          # Internal TCP RPC transport between Raft peers
├── pkg/
│   ├── client/             # Zero-dependency Go Client SDK
│   └── proxy/              # Cluster tracker, discovery & L7 HTTP router
├── sdk/
│   └── typescript/         # Zero-dependency TypeScript SDK (@abudiyaaaa/kairo-js)
├── tests/                  # Linearizability checker, simulation, Testcontainers & chaos tests
├── Dockerfile              # Multi-stage static Alpine image (runs as non-root UID 10001)
├── docker-compose.yml      # 3-node & 5-node cluster + smart proxy definitions
└── Makefile                # One-command cluster, test, chaos & docs automation
```

---

## 🤝 Contributing & Community

We love contributions from everyone—whether you're fixing a typo, improving explanations for newcomers, adding a test case, or optimizing Raft replication!

- **[Contributing Guide](./CONTRIBUTING.md)** — How to set up your environment, run tests, and submit great pull requests.
- **[Code of Conduct](./CODE_OF_CONDUCT.md)** — Our standards for keeping the Kairo community welcoming and respectful.
- **[Security Policy](./SECURITY.md)** — How to privately report vulnerabilities and harden production deployments.
- **[License](./LICENSE)** — Licensed under the **Apache License 2.0**.

---

<div align="center">

Built with ❤️ by the Kairo maintainers and contributors.
If Kairo helped you build or learn distributed systems, consider giving the repo a ⭐!

</div>
