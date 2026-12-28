import { describe, expect, it } from 'vitest';
import { BadRequestError } from '../src/errors.js';
import {
  ChunkQueue,
  decodeItemResp,
  decodeScanResp,
  encodeDeleteReq,
  encodeGetReq,
  encodePutReq,
  encodeScanReq,
  encodeWatchReq,
  MAX_KEY_BYTES,
} from '../src/wire.js';

describe('KRP1 Wire Hardening (64KB bounds, 64-bit bigint, O(N) ChunkQueue)', () => {
  it('rejects keys and prefixes > 65535 bytes instead of silently wrapping uint16', () => {
    const oversized = 'k'.repeat(MAX_KEY_BYTES + 1);
    expect(() => encodeGetReq(oversized, false)).toThrow(BadRequestError);
    expect(() => encodePutReq(oversized, 'v')).toThrow(BadRequestError);
    expect(() => encodeDeleteReq(oversized)).toThrow(BadRequestError);
    expect(() => encodeScanReq(oversized)).toThrow(BadRequestError);
    expect(() => encodeWatchReq(oversized, false, false, 0n)).toThrow(BadRequestError);

    // Exact boundary (65535 bytes) succeeds
    const exactMax = 'k'.repeat(MAX_KEY_BYTES);
    expect(encodeGetReq(exactMax, false).length).toBe(3 + MAX_KEY_BYTES);
  });

  it('preserves full 64-bit uint64 precision above 2^53 - 1 using bigint', () => {
    const hugeVersion = (1n << 60n) + 123456789n;
    const hugeModRev = (1n << 62n) + 987654321n;
    const val = new TextEncoder().encode('big');

    // Item response layout: [8B version][8B modRev][4B valLen][val]
    const itemBuf = new Uint8Array(20 + val.length);
    const view = new DataView(itemBuf.buffer);
    view.setBigUint64(0, hugeVersion, true);
    view.setBigUint64(8, hugeModRev, true);
    view.setUint32(16, val.length, true);
    itemBuf.set(val, 20);

    const decoded = decodeItemResp('huge-key', itemBuf);
    expect(decoded.version).toBe(hugeVersion);
    expect(decoded.modRevision).toBe(hugeModRev);

    // Scan response layout: [4B count][2B kLen][key][8B version][8B modRev][4B vLen][val]
    const kBytes = new TextEncoder().encode('hk');
    const scanBuf = new Uint8Array(4 + 2 + kBytes.length + 20 + val.length);
    const sv = new DataView(scanBuf.buffer);
    sv.setUint32(0, 1, true);
    sv.setUint16(4, kBytes.length, true);
    scanBuf.set(kBytes, 6);
    const off = 6 + kBytes.length;
    sv.setBigUint64(off, hugeVersion, true);
    sv.setBigUint64(off + 8, hugeModRev, true);
    sv.setUint32(off + 16, val.length, true);
    scanBuf.set(val, off + 20);

    const scanned = decodeScanResp(scanBuf);
    expect(scanned).toHaveLength(1);
    expect(scanned[0]!.version).toBe(hugeVersion);
    expect(scanned[0]!.modRevision).toBe(hugeModRev);
  });

  it('reassembles 1-byte fragmented chunks in O(N) via ChunkQueue', () => {
    const q = new ChunkQueue();
    const expected = new Uint8Array(256);
    for (let i = 0; i < expected.length; i++) {
      expected[i] = i;
    }
    // Push 1 byte at a time
    for (let i = 0; i < expected.length; i++) {
      q.push(expected.subarray(i, i + 1));
    }
    expect(q.length).toBe(256);
    // Little-endian uint32 of [0, 1, 2, 3] = 0x03020100
    expect(q.peekUint32LE()).toBe(0x03020100);
    const first10 = q.consume(10);
    expect(Array.from(first10)).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    const rest = q.consume(246);
    expect(rest.length).toBe(246);
    expect(rest[0]).toBe(10);
    expect(rest[245]).toBe(255);
    expect(q.length).toBe(0);
  });
});
