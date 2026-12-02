import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { BadRequestError, type ClusterEvent, KairoClient } from '../src/index.js';
import { getTestEndpoint } from './helpers/kairo-container.js';

describe('ClusterClient (live Docker container)', () => {
  let client: KairoClient;

  beforeEach(() => {
    client = new KairoClient({
      endpoints: [getTestEndpoint()],
      requestTimeoutMs: 5_000,
    });
  });

  afterEach(() => {
    client.close();
  });

  it('returns live healthz, livez, status, members, and snapshot responses', async () => {
    expect(await client.cluster.healthz()).toEqual({ status: 'ok' });
    expect(await client.cluster.livez()).toEqual({ status: 'ok' });

    const status = await client.cluster.status();
    expect(status.nodeId).toBe(1);
    expect(status.role).toBe('Leader');
    expect(status.leaderId).toBe(1);
    expect(status.term).toBeGreaterThanOrEqual(1);
    expect(typeof status.memoryUsedBytes).toBe('number');
    expect(status.evictionPolicy).toMatch(/^(reject|lru)$/);

    const members = await client.cluster.members();
    expect(members.leaderId).toBe(1);
    expect(members.voters).toContain(1);
    expect(Array.isArray(members.learners)).toBe(true);

    // Ensure at least one committed entry exists, then trigger a real Raft snapshot
    await client.put('cluster-test/snapshot-trigger', 'ok');
    const snap = await client.cluster.snapshot();
    expect(snap.status).toBe('ok');
  });

  it('streams real initial cluster topology event from /cluster/events', async () => {
    const events: ClusterEvent[] = [];
    await using stream = client.cluster.events();

    for await (const ev of stream) {
      events.push(ev);
      break;
    }

    expect(events).toHaveLength(1);
    expect(events[0]?.type).toBe('init');
    expect(events[0]?.leaderId).toBe(1);
    expect(events[0]?.term).toBeGreaterThanOrEqual(1);
  });

  it('validates invalid membership arguments client-side', async () => {
    await expect(client.cluster.addMember(0, '127.0.0.1:8004')).rejects.toThrow(BadRequestError);
    await expect(client.cluster.addMember(4, '')).rejects.toThrow(BadRequestError);
    await expect(client.cluster.promoteMember(-1)).rejects.toThrow(BadRequestError);
    await expect(client.cluster.removeMember(0)).rejects.toThrow(BadRequestError);
  });
});
