import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { KairoClient, KeyNotFoundError, VersionMismatchError } from '../src/index.js';
import { getTestEndpoint } from './helpers/kairo-container.js';

describe('KairoClient end-to-end Docker Hub integration (abudiyaaaa/kairo:latest)', () => {
  let client: KairoClient;
  const runPrefix = `e2e-${randomUUID().slice(0, 8)}/`;

  beforeAll(() => {
    // Support kairo:// URI scheme pointing at the Docker container started by globalSetup
    const httpEndpoint = getTestEndpoint();
    const kairoUri = httpEndpoint.replace(/^http:\/\//, 'kairo://kairo:kairo-secret@');
    client = new KairoClient({
      endpoints: [kairoUri],
      requestTimeoutMs: 5_000,
    });
  });

  afterAll(() => {
    client?.close();
  });

  it('exercises full KV, CAS, OCC JSON, SSE Watch, and Cluster API against abudiyaaaa/kairo:latest', async () => {
    // Cluster health & status
    expect((await client.cluster.healthz()).status).toBe('ok');
    const st = await client.cluster.status();
    expect(st.role).toBe('Leader');
    const members = await client.cluster.members();
    expect(members.voters).toContain(1);

    // Put, Get, Stale Get, GetOrNull
    const helloKey = `${runPrefix}hello`;
    const putRes = await client.put(helloKey, 'world');
    expect(putRes.version).toBe(1);

    const got = await client.get(helloKey);
    expect(got.value).toBe('world');
    expect((await client.get(helloKey, { stale: true })).value).toBe('world');
    expect(await client.getOrNull(`${runPrefix}missing`)).toBeNull();

    // Atomic CAS
    await expect(client.compareAndSwap(helloKey, 0, 'nope')).rejects.toThrow(VersionMismatchError);
    const casOk = await client.compareAndSwap(helloKey, putRes.version, 'world-2');
    expect(casOk.version).toBe(2);

    // OCC JSON counter
    const counterKey = `${runPrefix}counter`;
    const c1 = await client.updateJson<{ count: number }>(counterKey, (cur) => ({
      count: (cur?.value.count ?? 0) + 1,
    }));
    expect(c1.value.count).toBe(1);
    const c2 = await client.updateJson<{ count: number }>(counterKey, (cur) => ({
      count: (cur?.value.count ?? 0) + 1,
    }));
    expect(c2.value.count).toBe(2);

    // Prefix scan
    const scanned = await client.prefixScan(runPrefix);
    expect(scanned.map((kv) => kv.key).sort()).toEqual([counterKey, helloKey]);

    // Real-time SSE watch
    const watchPrefix = `${runPrefix}watch/`;
    const watchStream = client.watch(watchPrefix, { prefix: true });
    const receivedPromise = (async () => {
      for await (const ev of watchStream) {
        if (ev.key === `${watchPrefix}live`) {
          watchStream.close();
          return ev;
        }
      }
      return null;
    })();

    await new Promise((r) => setTimeout(r, 150));
    await client.put(`${watchPrefix}live`, 'streaming-ok');

    const watchedEvent = await receivedPromise;
    expect(watchedEvent?.type).toBe('PUT');
    expect(watchedEvent?.value).toBe('streaming-ok');

    // Delete & 404 verification
    await client.delete(helloKey);
    await expect(client.get(helloKey)).rejects.toThrow(KeyNotFoundError);
  });
});
