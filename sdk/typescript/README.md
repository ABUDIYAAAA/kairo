# Kairo TypeScript SDK (`@abudiyaaaa/kairo-js`)

A zero-dependency, universal TypeScript SDK for the [Kairo](https://github.com/ABUDIYAAAA/kairo) distributed key-value storage engine.

Works across **Node 18+**, **Bun**, **Deno**, **Cloudflare Workers / Edge**, and **browsers** using standard Web APIs (`fetch`, `AbortController`, `ReadableStream`, `TextDecoder`).

---

## Features

- **Zero Runtime Dependencies**: Pure TypeScript built on standard Web APIs, with optional custom `fetch` injection.
- **Linearizable & Stale Reads**: Default Raft §8 ReadIndex linearizable reads, plus `{ stale: true }` for sub-millisecond local reads.
- **Atomic CAS & OCC Loops**: Server-enforced `compareAndSwap` and client-side `update` / `updateJson` with jittered backoff.
- **JSON Value Helpers**: `getJson<T>`, `putJson<T>`, and `updateJson<T>` alongside core string KV operations.
- **Zero-Loss SSE Watches**: `AsyncIterable<WatchEvent>` (`for await` & `await using`) with automatic failover and `since_rev` resume, plus optional `autoResync`.
- **Full Cluster & Admin API**: `client.cluster` for `healthz`, `livez`, `status`, `members`, `addMember`, `promoteMember`, `removeMember`, `snapshot`, and real-time `events()` SSE streams.
- **Endpoint Pooling & Resilience Stats**: Round-robin endpoint rotation, failure cooldowns, exponential retry backoff, and `client.stats()`.

---

## Installation

```bash
pnpm add @abudiyaaaa/kairo-js
# or
npm install @abudiyaaaa/kairo-js
```

---

## Quickstart

```ts
import { KairoClient, KeyNotFoundError } from '@abudiyaaaa/kairo-js';

const client = new KairoClient({
  endpoints: [
    'http://127.0.0.1:9001',
    'http://127.0.0.1:9002',
    'http://127.0.0.1:9003',
  ],
  username: 'kairo',
  password: 'kairo-secret',
  requestTimeoutMs: 3_000,
});

// Put a key
const item = await client.put('cluster/region', 'us-east-1');
console.log(`Committed v${item.version} @ rev ${item.modRevision}`);

// Linearizable Get (throws KeyNotFoundError on 404)
const current = await client.get('cluster/region');

// Nullable Get helper
const maybe = await client.getOrNull('cluster/missing'); // null

// Sub-millisecond stale read
const stale = await client.get('cluster/region', { stale: true });

// Prefix scan
const configs = await client.prefixScan('cluster/');

// Delete
await client.delete('cluster/region');

client.close();
```

### Custom URI Schemes (`kairo://`, `kairos://`)

```ts
const client = new KairoClient({
  endpoints: ['kairo://admin:secret@127.0.0.1:8999'],
});

// TLS-encrypted Smart Proxy endpoint (defaults to port 8999)
const tlsClient = new KairoClient({
  endpoints: ['kairos://admin:secret@kairo.prod.internal'],
});
```

---

## Atomic CAS, OCC & JSON Helpers

```ts
import { VersionMismatchError } from '@abudiyaaaa/kairo-js';

// Create-if-not-exists (expectedVersion = 0)
const lock = await client.compareAndSwap('locks/leader', 0, 'worker-1');

// Optimistic Concurrency Control (OCC) retry loop
const next = await client.update(
  'metrics/requests',
  (cur) => String((cur ? Number(cur.value) : 0) + 1),
  { maxRetries: 20, backoffMs: 15 },
);

// Typed JSON helpers
interface ServiceConfig {
  replicas: number;
  region: string;
}

await client.putJson<ServiceConfig>('services/api', { replicas: 3, region: 'us-east-1' });
const cfg = await client.getJson<ServiceConfig>('services/api');
const scaled = await client.updateJson<ServiceConfig>('services/api', (cur) => ({
  region: cur?.value.region ?? 'us-east-1',
  replicas: (cur?.value.replicas ?? 0) + 1,
}));
```

---

## Real-Time Streaming Watches (`WatchStream`)

```ts
await using stream = client.watch('services/', {
  prefix: true,
  sinceRevision: 100,
  autoResync: true,
});

for await (const event of stream) {
  console.log(`[${event.type}] ${event.key} = ${event.value} (rev ${event.modRevision})`);
}
```

---

## Cluster & Admin API (`client.cluster`)

```ts
const health = await client.cluster.healthz();
const status = await client.cluster.status();
const members = await client.cluster.members();

// Dynamic membership
await client.cluster.addMember(4, '127.0.0.1:8004');
await client.cluster.promoteMember(4);
await client.cluster.removeMember(4);

// Manual snapshot & log compaction
await client.cluster.snapshot();

// Real-time cluster topology events
for await (const ev of client.cluster.events()) {
  console.log(ev.type, ev.leaderId, ev.term);
}
```

---

## Observability (`stats()`)

```ts
const stats = client.stats();
console.log(stats);
```

## Development

```bash
pnpm install
pnpm typecheck
pnpm test
pnpm build
pnpm test:integration
```
