import { randomUUID } from 'node:crypto';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { KairoClient, type WatchEvent } from '../src/index.js';
import { parseSSE } from '../src/sse.js';
import { getClosedLocalPort, getTestEndpoint } from './helpers/kairo-container.js';

describe('WatchStream (live Docker container)', () => {
  let client: KairoClient;
  let prefix: string;

  beforeEach(() => {
    prefix = `watch-${randomUUID().slice(0, 8)}/`;
    client = new KairoClient({
      endpoints: [getTestEndpoint()],
      requestTimeoutMs: 5_000,
    });
  });

  afterEach(() => {
    client.close();
  });

  it('streams live PUT and DELETE mutations on a watched prefix', async () => {
    const received: WatchEvent[] = [];
    const stream = client.watch(prefix, { prefix: true });

    const consumer = (async () => {
      for await (const ev of stream) {
        received.push(ev);
        if (received.length === 3) {
          stream.close();
          break;
        }
      }
    })();

    // Give the SSE subscription a moment to establish
    await new Promise((r) => setTimeout(r, 150));

    await client.put(`${prefix}a`, 'v1');
    await client.put(`${prefix}a`, 'v2');
    await client.delete(`${prefix}a`);

    await consumer;

    expect(received).toHaveLength(3);
    expect(received[0]).toMatchObject({ type: 'PUT', key: `${prefix}a`, value: 'v1', version: 1 });
    expect(received[1]).toMatchObject({ type: 'PUT', key: `${prefix}a`, value: 'v2', version: 2 });
    expect(received[2]).toMatchObject({ type: 'DELETE', key: `${prefix}a` });
  });

  it('replays historical mutations via sinceRevision before streaming live updates', async () => {
    const baseline = await client.put(`${prefix}base`, '0');
    const first = await client.put(`${prefix}item`, 'one');
    const second = await client.put(`${prefix}item`, 'two');

    const received: WatchEvent[] = [];
    await using stream = client.watch(`${prefix}item`, {
      sinceRevision: baseline.modRevision,
    });

    const consumer = (async () => {
      for await (const ev of stream) {
        received.push(ev);
        if (received.length === 3) {
          break;
        }
      }
    })();

    // Trigger one more live write after replay
    await new Promise((r) => setTimeout(r, 150));
    const third = await client.put(`${prefix}item`, 'three');

    await consumer;

    expect(received.map((e) => e.value)).toEqual(['one', 'two', 'three']);
    expect(received.map((e) => e.modRevision)).toEqual([
      first.modRevision,
      second.modRevision,
      third.modRevision,
    ]);
  });

  it('fails over to the healthy Kairo container when the first endpoint is unreachable', async () => {
    const deadPort = await getClosedLocalPort();
    const failoverClient = new KairoClient({
      endpoints: [`http://127.0.0.1:${deadPort}`, getTestEndpoint()],
      requestTimeoutMs: 5_000,
    });

    try {
      const key = `${prefix}failover-watch`;
      const stream = failoverClient.watch(key);

      const eventPromise = (async () => {
        for await (const ev of stream) {
          stream.close();
          return ev;
        }
        return null;
      })();

      // Allow failover from deadPort -> live container
      await new Promise((r) => setTimeout(r, 400));
      await client.put(key, 'delivered-after-failover');

      const ev = await eventPromise;
      expect(ev?.type).toBe('PUT');
      expect(ev?.value).toBe('delivered-after-failover');
    } finally {
      failoverClient.close();
    }
  });

  it('terminates cleanly when AbortSignal is aborted', async () => {
    const ac = new AbortController();
    const stream = client.watch(`${prefix}abort-key`, { signal: ac.signal });

    const loopPromise = (async () => {
      const items: WatchEvent[] = [];
      for await (const ev of stream) {
        items.push(ev);
      }
      return items;
    })();

    await new Promise((r) => setTimeout(r, 100));
    ac.abort();

    const items = await loopPromise;
    expect(items).toEqual([]);
  });
});

describe('parseSSE (unit)', () => {
  it('reassembles fragmented multi-byte UTF-8 chunks and ignores keepalive comments', async () => {
    const encoder = new TextEncoder();
    const fullBytes = encoder.encode(
      ': keepalive\r\n\r\nevent: PUT\r\ndata: {"msg":"héllo ⚡"}\r\n\r\n',
    );
    // Split every 3 bytes to split across line endings and multi-byte UTF-8 characters
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        for (let i = 0; i < fullBytes.length; i += 3) {
          controller.enqueue(fullBytes.slice(i, i + 3));
        }
        controller.close();
      },
    });

    const messages = [];
    for await (const msg of parseSSE(stream)) {
      messages.push(msg);
    }

    expect(messages).toEqual([{ event: 'PUT', data: '{"msg":"héllo ⚡"}' }]);
  });
});
