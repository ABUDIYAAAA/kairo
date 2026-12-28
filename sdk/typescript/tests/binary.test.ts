import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { KairoClient, KeyNotFoundError, VersionMismatchError } from '../src/index.js';

const KAIRO_BIN = resolve(__dirname, '../../../bin/kairo');

async function getFreePort(): Promise<number> {
  return new Promise((res, rej) => {
    const srv = createServer();
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      if (!addr || typeof addr === 'string') {
        srv.close(() => rej(new Error('failed to allocate port')));
        return;
      }
      const { port } = addr;
      srv.close(() => res(port));
    });
    srv.on('error', rej);
  });
}

async function waitForReady(port: number, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  const auth = 'Basic ' + Buffer.from('kairo:kairo-secret').toString('base64');
  while (Date.now() < deadline) {
    try {
      const r = await fetch(`http://127.0.0.1:${port}/status`, {
        headers: { Authorization: auth },
      });
      if (r.ok) {
        const body = (await r.json()) as { role?: string };
        if (body.role === 'Leader') {
          return;
        }
      }
    } catch {
      // Not listening yet
    }
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error(`local kairo binary did not elect leader on port ${port} within ${timeoutMs}ms`);
}

describe.skipIf(!existsSync(KAIRO_BIN))('KairoClient KRP1 Binary Protocol (live local binary)', () => {
  let proc: ChildProcess | null = null;
  let dataDir = '';
  let clientPort = 0;

  beforeAll(async () => {
    const raftPort = await getFreePort();
    clientPort = await getFreePort();
    const binPort = await getFreePort();
    dataDir = mkdtempSync(join(tmpdir(), 'kairo-ts-bin-'));

    proc = spawn(
      KAIRO_BIN,
      [
        '-id=1',
        '-cluster-size=1',
        `-addr=127.0.0.1:${raftPort}`,
        `-client-addr=127.0.0.1:${clientPort}`,
        `-binary-addr=127.0.0.1:${binPort}`,
        `-data-dir=${dataDir}`,
        '-cluster-secret=test-cluster-secret',
        '-log-level=error',
      ],
      {
        stdio: 'ignore',
        env: {
          ...process.env,
          KAIRO_AUTH_USER: 'kairo',
          KAIRO_AUTH_PASSWORD: 'kairo-secret',
        },
      },
    );

    await waitForReady(clientPort);
  }, 15_000);

  afterAll(async () => {
    if (proc) {
      proc.kill('SIGTERM');
      await new Promise((r) => setTimeout(r, 200));
      proc = null;
    }
    if (dataDir) {
      rmSync(dataDir, { recursive: true, force: true });
    }
  });

  it('executes CRUD, CAS, prefixScan, batchPut, batchGet, and cork-coalesced concurrency over KRP1', async () => {
    const cli = new KairoClient({
      endpoints: [`kairo://127.0.0.1:${clientPort}`],
      username: 'kairo',
      password: 'kairo-secret',
    });

    try {
      // 1. PUT + GET + stale GET
      const putRes = await cli.put('bin/k1', 'hello-krp1');
      expect(putRes.value).toBe('hello-krp1');
      expect(putRes.version).toBe(1n);

      const getRes = await cli.get('bin/k1');
      expect(getRes.value).toBe('hello-krp1');

      const staleRes = await cli.get('bin/k1', { stale: true });
      expect(staleRes.value).toBe('hello-krp1');

      // 2. CAS success & conflict
      const casOk = await cli.compareAndSwap('bin/k1', 1n, 'v2');
      expect(casOk.version).toBe(2n);
      await expect(cli.compareAndSwap('bin/k1', 1n, 'v3')).rejects.toThrow(VersionMismatchError);

      // 3. OpBatch: batchPut + batchGet (including missing key -> null)
      const batchWritten = await cli.batchPut([
        { key: 'bin/b1', value: 'bv1' },
        { key: 'bin/b2', value: 'bv2' },
        { key: 'bin/b3', value: 'bv3' },
      ]);
      expect(batchWritten.map((x) => x.value)).toEqual(['bv1', 'bv2', 'bv3']);

      const batchRead = await cli.batchGet(['bin/b1', 'bin/b2', 'bin/missing', 'bin/b3'], {
        stale: true,
      });
      expect(batchRead.map((x) => x?.value ?? null)).toEqual(['bv1', 'bv2', null, 'bv3']);

      // 4. OpScanPrefix
      const scanned = await cli.prefixScan('bin/b');
      expect(scanned.map((x) => x.key).sort()).toEqual(['bin/b1', 'bin/b2', 'bin/b3']);

      // 5. Concurrent Promise.all (exercises socket.cork() coalescing & out-of-order reqID multiplexing)
      const parallel = await Promise.all(
        Array.from({ length: 50 }, (_, i) => cli.get(`bin/b${(i % 3) + 1}`, { stale: true })),
      );
      expect(parallel).toHaveLength(50);
      expect(parallel[0]!.value).toBe('bv1');

      // 6. Delete + 404
      await cli.delete('bin/k1');
      await expect(cli.get('bin/k1')).rejects.toThrow(KeyNotFoundError);

      // 7. Multiplexed KRP1 binary watch (no HTTP SSE)
      const stream = cli.watch('bin/watch/', { prefix: true });
      const iter = stream[Symbol.asyncIterator]();
      // Give OP_WATCH a brief moment to register before triggering a write
      const nextEvPromise = iter.next();
      await new Promise((r) => setTimeout(r, 50));
      await cli.put('bin/watch/item1', 'watched-val');
      const evRes = await nextEvPromise;
      expect(evRes.done).toBe(false);
      expect(evRes.value?.type).toBe('PUT');
      expect(evRes.value?.key).toBe('bin/watch/item1');
      expect(evRes.value?.value).toBe('watched-val');
      expect(typeof evRes.value?.modRevision).toBe('bigint');
      stream.close();
    } finally {
      cli.close();
    }
  });
});
