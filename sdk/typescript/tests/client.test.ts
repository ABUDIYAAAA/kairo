import { randomUUID } from 'node:crypto';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import {
  AuthenticationError,
  BadRequestError,
  ClientClosedError,
  KairoClient,
  KeyNotFoundError,
  MaxRetriesExceededError,
  MemoryLimitExceededError,
  VersionMismatchError,
} from '../src/index.js';
import {
  getClosedLocalPort,
  getTestEndpoint,
  startKairoContainer,
} from './helpers/kairo-container.js';

describe('KairoClient (live Docker container)', () => {
  let client: KairoClient;
  let prefix: string;

  beforeEach(() => {
    prefix = `client-${randomUUID().slice(0, 8)}/`;
    client = new KairoClient({
      endpoints: [getTestEndpoint()],
      requestTimeoutMs: 5_000,
    });
  });

  afterEach(() => {
    client.close();
  });

  it('supports put, linearizable get, stale get, getOrNull, prefixScan, and delete', async () => {
    const keyA = `${prefix}alpha`;
    const keyB = `${prefix}beta`;
    const missingKey = `${prefix}does-not-exist`;

    const putA = await client.put(keyA, 'value-a');
    expect(putA.key).toBe(keyA);
    expect(putA.value).toBe('value-a');
    expect(putA.version).toBe(1);
    expect(putA.modRevision).toBeGreaterThan(0);

    const putB = await client.put(keyB, 'value-b');
    expect(putB.version).toBe(1);
    expect(putB.modRevision).toBeGreaterThan(putA.modRevision);

    // Linearizable read
    const gotA = await client.get(keyA);
    expect(gotA).toEqual(putA);

    // Stale read
    const staleA = await client.get(keyA, { stale: true });
    expect(staleA.value).toBe('value-a');

    // Missing key semantics
    await expect(client.get(missingKey)).rejects.toThrow(KeyNotFoundError);
    expect(await client.getOrNull(missingKey)).toBeNull();

    // Prefix scan (populated and empty)
    const scanned = await client.prefixScan(prefix);
    expect(scanned.map((kv) => kv.key).sort()).toEqual([keyA, keyB]);
    expect(await client.prefixScan(`${prefix}nonexistent/`)).toEqual([]);

    // Delete & subsequent 404
    const deleted = await client.delete(keyA);
    expect(deleted.key).toBe(keyA);
    await expect(client.get(keyA)).rejects.toThrow(KeyNotFoundError);
    await expect(client.delete(keyA)).rejects.toThrow(KeyNotFoundError);
  });

  it('enforces atomic Compare-And-Swap (create-if-absent and version-checked update)', async () => {
    const key = `${prefix}lock`;

    // Create-if-not-exists (expectedVersion = 0)
    const created = await client.compareAndSwap(key, 0, 'owner-1');
    expect(created.version).toBe(1);
    expect(created.value).toBe('owner-1');

    // Second create-if-not-exists must fail with VersionMismatchError (409)
    await expect(client.compareAndSwap(key, 0, 'owner-2')).rejects.toThrow(VersionMismatchError);

    // Wrong version must fail with VersionMismatchError
    await expect(client.compareAndSwap(key, 999, 'owner-2')).rejects.toThrow(VersionMismatchError);

    // Matching version succeeds and increments version
    const updated = await client.compareAndSwap(key, created.version, 'owner-1-renewed');
    expect(updated.version).toBe(2);
    expect(updated.value).toBe('owner-1-renewed');
  });

  it('resolves concurrent OCC update() contention across parallel writers', async () => {
    const key = `${prefix}counter`;
    const workers = 8;

    await Promise.all(
      Array.from({ length: workers }, () =>
        client.update(
          key,
          (cur) => String((cur ? Number(cur.value) : 0) + 1),
          { maxRetries: 40, backoffMs: 5 },
        ),
      ),
    );

    const final = await client.get(key);
    expect(Number(final.value)).toBe(workers);
    expect(final.version).toBe(workers);
    // At least one concurrent conflict should have occurred across 8 simultaneous writers
    expect(client.stats().totalOperations).toBeGreaterThanOrEqual(workers * 2);
  });

  it('throws MaxRetriesExceededError when update() cannot win under zero-retry contention', async () => {
    const key = `${prefix}contended`;
    await client.put(key, 'initial');

    // Mutate the key inside updateFn between the SDK's get and CAS so CAS deterministically hits 409
    await expect(
      client.update(
        key,
        async (cur) => {
          await client.put(key, `bumped-${Date.now()}`);
          return `${cur?.value}-next`;
        },
        { maxRetries: 2, backoffMs: 1 },
      ),
    ).rejects.toThrow(MaxRetriesExceededError);

    expect(client.stats().occRetries).toBeGreaterThanOrEqual(2);
  });

  it('persists and updates typed objects with getJson, putJson, and updateJson', async () => {
    interface ServiceConfig {
      region: string;
      replicas: number;
    }

    const key = `${prefix}service-config`;
    const initial = await client.putJson<ServiceConfig>(key, { region: 'us-east-1', replicas: 2 });
    expect(initial.value).toEqual({ region: 'us-east-1', replicas: 2 });
    expect(initial.version).toBe(1);

    const fetched = await client.getJson<ServiceConfig>(key);
    expect(fetched.value).toEqual({ region: 'us-east-1', replicas: 2 });

    const scaled = await client.updateJson<ServiceConfig>(key, (cur) => ({
      region: cur?.value.region ?? 'us-west-2',
      replicas: (cur?.value.replicas ?? 0) + 3,
    }));
    expect(scaled.value).toEqual({ region: 'us-east-1', replicas: 5 });
    expect(scaled.version).toBe(2);
  });

  it('fails over from an unreachable endpoint to the live Kairo container and tracks stats', async () => {
    const deadPort = await getClosedLocalPort();
    const failoverClient = new KairoClient({
      endpoints: [`http://127.0.0.1:${deadPort}`, getTestEndpoint()],
      retryAttempts: 3,
      retryBackoffMs: 10,
      requestTimeoutMs: 3_000,
    });

    try {
      const key = `${prefix}failover`;
      const res = await failoverClient.put(key, 'recovered');
      expect(res.value).toBe('recovered');

      const s = failoverClient.stats();
      expect(s.totalOperations).toBe(1);
      expect(s.rawHttpAttempts).toBe(2);
      expect(s.retriedOperations).toBe(1);
      expect(s.absorbedFailures).toBe(1);
      expect(s.networkDropErrors).toBe(1);
      expect(s.endpointsCooledDown).toBe(1);
      expect(s.finalFailures).toBe(0);
    } finally {
      failoverClient.close();
    }
  });

  it('throws AuthenticationError (401) when credentials are invalid', async () => {
    const badAuthClient = new KairoClient({
      endpoints: [getTestEndpoint()],
      username: 'wrong-user',
      password: 'wrong-password',
      retryAttempts: 3,
    });

    try {
      await expect(badAuthClient.get(`${prefix}any`)).rejects.toThrow(AuthenticationError);
      // 401 must not retry
      expect(badAuthClient.stats().rawHttpAttempts).toBe(1);
    } finally {
      badAuthClient.close();
    }
  });

  it('throws MemoryLimitExceededError (507) against a memory-capped Kairo container', async () => {
    const capped = await startKairoContainer({
      maxMemory: '128B',
      evictionPolicy: 'reject',
    });

    const cappedClient = new KairoClient({
      endpoints: [capped.endpoint],
      retryAttempts: 3,
      requestTimeoutMs: 3_000,
    });

    try {
      const oversizedPayload = 'x'.repeat(512);
      await expect(cappedClient.put('quota/big', oversizedPayload)).rejects.toThrow(
        MemoryLimitExceededError,
      );
      // 507 is a terminal quota error and must not be retried as a node failure
      expect(cappedClient.stats().rawHttpAttempts).toBe(1);
    } finally {
      cappedClient.close();
      capped.stop();
    }
  });

  it('validates empty keys and rejects operations after close()', async () => {
    await expect(client.get('')).rejects.toThrow(BadRequestError);
    await expect(client.put('', 'v')).rejects.toThrow(BadRequestError);
    await expect(client.delete('')).rejects.toThrow(BadRequestError);
    await expect(client.prefixScan('')).rejects.toThrow(BadRequestError);

    client.close();
    await expect(client.get(`${prefix}k`)).rejects.toThrow(ClientClosedError);
    expect(() => client.watch(`${prefix}k`)).toThrow(ClientClosedError);
  });
});
