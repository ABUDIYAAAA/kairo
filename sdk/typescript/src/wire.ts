import { type ResolvedConfig } from './config.js';
import {
  AuthenticationError,
  BadRequestError,
  ClientClosedError,
  CompactedError,
  KairoError,
  KeyNotFoundError,
  MaxWatchersLimitError,
  MemoryLimitExceededError,
  NoLeaderError,
  TimeoutError,
  VersionMismatchError,
} from './errors.js';
import { type HttpTransport, sleepWithSignal } from './transport.js';
import {
  type KeyValue,
  type RequestOptions,
  type TxnCompare,
  type TxnOp,
  type TxnOpResult,
  type TxnResult,
  type WatchEvent,
  type WatchEventType,
  type WatchOptions,
} from './types.js';

export const OP_GET = 1;
export const OP_PUT = 2;
export const OP_DELETE = 3;
export const OP_PING = 4;
export const OP_SCAN_PREFIX = 5;
export const OP_BATCH = 6;
export const OP_WATCH = 7;
export const OP_UNWATCH = 8;
export const OP_RANGE = 9;
export const OP_TXN = 10;

export const STATUS_OK = 0;
export const STATUS_NOT_FOUND = 1;
export const STATUS_NOT_LEADER = 2;
export const STATUS_VERSION_MISMATCH = 3;
export const STATUS_MEMORY_LIMIT = 4;
export const STATUS_UNAUTHORIZED = 5;
export const STATUS_ERROR = 6;
export const STATUS_COMPACTED = 7;
export const STATUS_MAX_WATCHERS = 8;
export const STATUS_WATCH_EVENT = 9;

const GET_FLAG_STALE = 1 << 0;
const SCAN_FLAG_STALE = 1 << 0;
const PUT_FLAG_EXPECTED_VERSION = 1 << 0;
const PUT_FLAG_CLIENT_ID = 1 << 1;
const DELETE_FLAG_CLIENT_ID = 1 << 0;
const WATCH_FLAG_PREFIX = 1 << 0;
const WATCH_FLAG_PROGRESS = 1 << 1;
const RANGE_FLAG_STALE = 1 << 0;
const RANGE_FLAG_KEYS_ONLY = 1 << 1;
const RANGE_RESP_FLAG_MORE = 1 << 0;
const FRAME_HEADER_SIZE = 13;
const MAX_CLIENT_FRAME_SIZE = 16 * 1024 * 1024; // 16 MB DoS bound
export const MAX_KEY_BYTES = 65535; // uint16 wire length limit
const MAX_HANDSHAKE_FIELD_BYTES = 1024;
const CONNS_PER_ENDPOINT = 4;

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

function assertMaxBytes(label: string, bytes: Uint8Array, max: number): void {
  if (bytes.length > max) {
    throw new BadRequestError(`kairo: ${label} exceeds maximum length of ${max} bytes`);
  }
}

/** @internal */
export class NotBinaryServerError extends Error {
  constructor() {
    super('kairo: endpoint does not speak KRP1 binary protocol');
    this.name = 'NotBinaryServerError';
  }
}

export function encodeHandshake(user: string, pass: string): Uint8Array {
  const uBytes = textEncoder.encode(user);
  const pBytes = textEncoder.encode(pass);
  assertMaxBytes('username', uBytes, MAX_HANDSHAKE_FIELD_BYTES);
  assertMaxBytes('password', pBytes, MAX_HANDSHAKE_FIELD_BYTES);
  const buf = new Uint8Array(4 + 2 + uBytes.length + 2 + pBytes.length + 1);
  const view = new DataView(buf.buffer);
  buf[0] = 0x4b; // 'K'
  buf[1] = 0x52; // 'R'
  buf[2] = 0x50; // 'P'
  buf[3] = 0x31; // '1'
  view.setUint16(4, uBytes.length, true);
  buf.set(uBytes, 6);
  const pos = 6 + uBytes.length;
  view.setUint16(pos, pBytes.length, true);
  buf.set(pBytes, pos + 2);
  buf[buf.length - 1] = 0x0a; // '\n'
  return buf;
}

export function encodeFrame(reqID: bigint, opCode: number, payload?: Uint8Array): Uint8Array {
  const pLen = payload ? payload.length : 0;
  const buf = new Uint8Array(FRAME_HEADER_SIZE + pLen);
  const view = new DataView(buf.buffer);
  view.setUint32(0, pLen, true);
  view.setBigUint64(4, reqID, true);
  buf[12] = opCode;
  if (payload && pLen > 0) {
    buf.set(payload, FRAME_HEADER_SIZE);
  }
  return buf;
}

export function encodeGetReq(key: string, stale: boolean): Uint8Array {
  const kBytes = textEncoder.encode(key);
  assertMaxBytes('key', kBytes, MAX_KEY_BYTES);
  const buf = new Uint8Array(3 + kBytes.length);
  const view = new DataView(buf.buffer);
  buf[0] = stale ? GET_FLAG_STALE : 0;
  view.setUint16(1, kBytes.length, true);
  buf.set(kBytes, 3);
  return buf;
}

export function encodePutReq(
  key: string,
  value: string,
  expectedVersion?: bigint | number,
  clientId?: string,
  seqNum?: bigint,
): Uint8Array {
  const kBytes = textEncoder.encode(key);
  assertMaxBytes('key', kBytes, MAX_KEY_BYTES);
  const vBytes = textEncoder.encode(value);
  const hasExp = expectedVersion !== undefined;
  const hasClient = Boolean(clientId) && seqNum !== undefined && seqNum > 0n;
  const cBytes = hasClient ? textEncoder.encode(clientId) : null;
  if (cBytes) {
    assertMaxBytes('clientId', cBytes, MAX_KEY_BYTES);
  }
  const size =
    1 +
    2 +
    kBytes.length +
    4 +
    vBytes.length +
    (hasExp ? 8 : 0) +
    (hasClient && cBytes ? 2 + cBytes.length + 8 : 0);
  const buf = new Uint8Array(size);
  const view = new DataView(buf.buffer);
  let flags = 0;
  if (hasExp) flags |= PUT_FLAG_EXPECTED_VERSION;
  if (hasClient) flags |= PUT_FLAG_CLIENT_ID;
  buf[0] = flags;
  view.setUint16(1, kBytes.length, true);
  buf.set(kBytes, 3);
  let pos = 3 + kBytes.length;
  view.setUint32(pos, vBytes.length, true);
  pos += 4;
  buf.set(vBytes, pos);
  pos += vBytes.length;
  if (hasExp) {
    view.setBigUint64(pos, BigInt(expectedVersion), true);
    pos += 8;
  }
  if (hasClient && cBytes && seqNum !== undefined) {
    view.setUint16(pos, cBytes.length, true);
    pos += 2;
    buf.set(cBytes, pos);
    pos += cBytes.length;
    view.setBigUint64(pos, seqNum, true);
  }
  return buf;
}

export function encodeDeleteReq(key: string, clientId?: string, seqNum?: bigint): Uint8Array {
  const kBytes = textEncoder.encode(key);
  assertMaxBytes('key', kBytes, MAX_KEY_BYTES);
  const hasClient = Boolean(clientId) && seqNum !== undefined && seqNum > 0n;
  const cBytes = hasClient ? textEncoder.encode(clientId) : null;
  if (cBytes) {
    assertMaxBytes('clientId', cBytes, MAX_KEY_BYTES);
  }
  const size = 2 + kBytes.length + (hasClient && cBytes ? 1 + 2 + cBytes.length + 8 : 0);
  const buf = new Uint8Array(size);
  const view = new DataView(buf.buffer);
  view.setUint16(0, kBytes.length, true);
  buf.set(kBytes, 2);
  if (hasClient && cBytes && seqNum !== undefined) {
    let pos = 2 + kBytes.length;
    buf[pos] = DELETE_FLAG_CLIENT_ID;
    pos += 1;
    view.setUint16(pos, cBytes.length, true);
    pos += 2;
    buf.set(cBytes, pos);
    pos += cBytes.length;
    view.setBigUint64(pos, seqNum, true);
  }
  return buf;
}

export function encodeScanReq(prefix: string, stale = false): Uint8Array {
  const pBytes = textEncoder.encode(prefix);
  assertMaxBytes('prefix', pBytes, MAX_KEY_BYTES);
  const buf = new Uint8Array(2 + pBytes.length + (stale ? 1 : 0));
  const view = new DataView(buf.buffer);
  view.setUint16(0, pBytes.length, true);
  buf.set(pBytes, 2);
  if (stale) {
    buf[2 + pBytes.length] = SCAN_FLAG_STALE;
  }
  return buf;
}

export function encodeWatchReq(
  key: string,
  prefix: boolean,
  progress: boolean,
  sinceRev: bigint,
): Uint8Array {
  const kBytes = textEncoder.encode(key);
  assertMaxBytes('key', kBytes, MAX_KEY_BYTES);
  const buf = new Uint8Array(1 + 8 + 2 + kBytes.length);
  const view = new DataView(buf.buffer);
  let flags = 0;
  if (prefix) flags |= WATCH_FLAG_PREFIX;
  if (progress) flags |= WATCH_FLAG_PROGRESS;
  buf[0] = flags;
  view.setBigUint64(1, sinceRev, true);
  view.setUint16(9, kBytes.length, true);
  buf.set(kBytes, 11);
  return buf;
}

export function encodeWatchID(watchId: bigint): Uint8Array {
  const buf = new Uint8Array(8);
  new DataView(buf.buffer).setBigUint64(0, watchId, true);
  return buf;
}

export function decodeWatchID(payload: Uint8Array): bigint {
  if (payload.length < 8) {
    throw new KairoError('kairo: truncated binary watchID');
  }
  return new DataView(payload.buffer, payload.byteOffset, payload.byteLength).getBigUint64(0, true);
}

function wireWatchEventType(code: number): WatchEventType {
  switch (code) {
    case 1:
      return 'PUT';
    case 2:
      return 'DELETE';
    case 3:
      return 'PROGRESS';
    default:
      return 'ERROR';
  }
}

export function decodeWatchEvent(payload: Uint8Array): { watchId: bigint; event: WatchEvent } {
  if (payload.length < 35) {
    throw new KairoError('kairo: truncated binary watch event');
  }
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
  const watchId = view.getBigUint64(0, true);
  const type = wireWatchEventType(payload[8]!);
  const version = view.getBigUint64(9, true);
  const modRevision = view.getBigUint64(17, true);
  let pos = 25;
  const kLen = view.getUint16(pos, true);
  pos += 2;
  if (pos + kLen + 4 > payload.length) {
    throw new KairoError('kairo: truncated binary watch event key');
  }
  const key = textDecoder.decode(payload.subarray(pos, pos + kLen));
  pos += kLen;
  const vLen = view.getUint32(pos, true);
  pos += 4;
  if (pos + vLen + 4 > payload.length) {
    throw new KairoError('kairo: truncated binary watch event value');
  }
  const value = textDecoder.decode(payload.subarray(pos, pos + vLen));
  pos += vLen;
  const prevLen = view.getUint32(pos, true);
  pos += 4;
  if (pos + prevLen > payload.length) {
    throw new KairoError('kairo: truncated binary watch event prevValue');
  }
  const prevValue = textDecoder.decode(payload.subarray(pos, pos + prevLen));
  const event: WatchEvent = { type, key, version, modRevision };
  if (vLen > 0) event.value = value;
  if (prevLen > 0) event.prevValue = prevValue;
  return { watchId, event };
}

export function encodePutBytesReq(
  key: string,
  value: Uint8Array,
  expectedVersion?: bigint | number,
  clientId?: string,
  seqNum?: bigint,
): Uint8Array {
  const kBytes = textEncoder.encode(key);
  assertMaxBytes('key', kBytes, MAX_KEY_BYTES);
  const hasExp = expectedVersion !== undefined;
  const hasClient = Boolean(clientId) && seqNum !== undefined && seqNum > 0n;
  const cBytes = hasClient ? textEncoder.encode(clientId) : null;
  if (cBytes) {
    assertMaxBytes('clientId', cBytes, MAX_KEY_BYTES);
  }
  const size =
    1 +
    2 +
    kBytes.length +
    4 +
    value.length +
    (hasExp ? 8 : 0) +
    (hasClient && cBytes ? 2 + cBytes.length + 8 : 0);
  const buf = new Uint8Array(size);
  const view = new DataView(buf.buffer);
  let flags = 0;
  if (hasExp) flags |= PUT_FLAG_EXPECTED_VERSION;
  if (hasClient) flags |= PUT_FLAG_CLIENT_ID;
  buf[0] = flags;
  view.setUint16(1, kBytes.length, true);
  buf.set(kBytes, 3);
  let pos = 3 + kBytes.length;
  view.setUint32(pos, value.length, true);
  pos += 4;
  buf.set(value, pos);
  pos += value.length;
  if (hasExp) {
    view.setBigUint64(pos, BigInt(expectedVersion), true);
    pos += 8;
  }
  if (hasClient && cBytes && seqNum !== undefined) {
    view.setUint16(pos, cBytes.length, true);
    pos += 2;
    buf.set(cBytes, pos);
    pos += cBytes.length;
    view.setBigUint64(pos, seqNum, true);
  }
  return buf;
}

export function decodeItemBytesResp(
  key: string,
  payload: Uint8Array,
): { key: string; value: Uint8Array; version: bigint; modRevision: bigint } {
  if (payload.length < 20) {
    throw new KairoError('kairo: truncated binary item response');
  }
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
  const version = view.getBigUint64(0, true);
  const modRevision = view.getBigUint64(8, true);
  const vLen = view.getUint32(16, true);
  if (20 + vLen > payload.length) {
    throw new KairoError('kairo: truncated binary item value');
  }
  const value = payload.slice(20, 20 + vLen);
  return { key, value, version, modRevision };
}

export function encodeRangeReq(
  startKey: string,
  endKey: string,
  cursor: string,
  limit: number,
  stale: boolean,
  keysOnly: boolean,
): Uint8Array {
  const sBytes = textEncoder.encode(startKey);
  const eBytes = textEncoder.encode(endKey);
  const cBytes = textEncoder.encode(cursor);
  assertMaxBytes('startKey', sBytes, MAX_KEY_BYTES);
  assertMaxBytes('endKey', eBytes, MAX_KEY_BYTES);
  assertMaxBytes('cursor', cBytes, MAX_KEY_BYTES);

  const buf = new Uint8Array(1 + 4 + 2 + sBytes.length + 2 + eBytes.length + 2 + cBytes.length);
  const view = new DataView(buf.buffer);
  let flags = 0;
  if (stale) flags |= RANGE_FLAG_STALE;
  if (keysOnly) flags |= RANGE_FLAG_KEYS_ONLY;
  buf[0] = flags;
  view.setUint32(1, Math.max(0, limit), true);
  let pos = 5;
  view.setUint16(pos, sBytes.length, true);
  pos += 2;
  buf.set(sBytes, pos);
  pos += sBytes.length;
  view.setUint16(pos, eBytes.length, true);
  pos += 2;
  buf.set(eBytes, pos);
  pos += eBytes.length;
  view.setUint16(pos, cBytes.length, true);
  pos += 2;
  buf.set(cBytes, pos);
  return buf;
}

export function decodeRangeResp(payload: Uint8Array): {
  kvs: KeyValue[];
  modRevision: bigint;
  more: boolean;
  nextCursor: string;
} {
  if (payload.length < 15) {
    throw new KairoError('kairo: truncated binary range response');
  }
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
  const more = (payload[0]! & RANGE_RESP_FLAG_MORE) !== 0;
  const modRevision = view.getBigUint64(1, true);
  const ncLen = view.getUint16(9, true);
  let pos = 11;
  if (pos + ncLen + 4 > payload.length) {
    throw new KairoError('kairo: truncated binary range nextCursor');
  }
  const nextCursor = textDecoder.decode(payload.subarray(pos, pos + ncLen));
  pos += ncLen;
  const kvs = decodeScanResp(payload.subarray(pos));
  return { kvs, modRevision, more, nextCursor };
}

export function decodeItemResp(key: string, payload: Uint8Array): KeyValue {
  if (payload.length < 20) {
    throw new KairoError('kairo: truncated binary item response');
  }
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
  const version = view.getBigUint64(0, true);
  const modRevision = view.getBigUint64(8, true);
  const vLen = view.getUint32(16, true);
  if (20 + vLen > payload.length) {
    throw new KairoError('kairo: truncated binary item value');
  }
  const value = textDecoder.decode(payload.subarray(20, 20 + vLen));
  return { key, value, version, modRevision };
}

export function decodeScanResp(payload: Uint8Array): KeyValue[] {
  if (payload.length < 4) {
    throw new KairoError('kairo: truncated binary scan response');
  }
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
  const count = view.getUint32(0, true);
  let pos = 4;
  const out: KeyValue[] = [];
  for (let i = 0; i < count; i++) {
    if (pos + 2 > payload.length) {
      throw new KairoError('kairo: truncated binary scan entry key len');
    }
    const kLen = view.getUint16(pos, true);
    pos += 2;
    if (pos + kLen + 20 > payload.length) {
      throw new KairoError('kairo: truncated binary scan entry header');
    }
    const key = textDecoder.decode(payload.subarray(pos, pos + kLen));
    pos += kLen;
    const version = view.getBigUint64(pos, true);
    pos += 8;
    const modRevision = view.getBigUint64(pos, true);
    pos += 8;
    const vLen = view.getUint32(pos, true);
    pos += 4;
    if (pos + vLen > payload.length) {
      throw new KairoError('kairo: truncated binary scan entry value');
    }
    const value = textDecoder.decode(payload.subarray(pos, pos + vLen));
    pos += vLen;
    out.push({ key, value, version, modRevision });
  }
  return out;
}

export interface BatchSubReq {
  opCode: number;
  payload: Uint8Array;
}

export interface BatchSubResp {
  status: number;
  payload: Uint8Array;
}

export function encodeBatchReq(reqs: BatchSubReq[]): Uint8Array {
  let size = 4;
  for (const r of reqs) {
    size += 5 + r.payload.length;
  }
  const buf = new Uint8Array(size);
  const view = new DataView(buf.buffer);
  view.setUint32(0, reqs.length, true);
  let pos = 4;
  for (const r of reqs) {
    buf[pos] = r.opCode;
    view.setUint32(pos + 1, r.payload.length, true);
    pos += 5;
    buf.set(r.payload, pos);
    pos += r.payload.length;
  }
  return buf;
}

export function decodeBatchResp(payload: Uint8Array): BatchSubResp[] {
  if (payload.length < 4) {
    throw new KairoError('kairo: truncated binary batch response');
  }
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
  const count = view.getUint32(0, true);
  let pos = 4;
  const out: BatchSubResp[] = [];
  for (let i = 0; i < count; i++) {
    if (pos + 5 > payload.length) {
      throw new KairoError('kairo: truncated binary batch sub-response header');
    }
    const status = payload[pos]!;
    const pLen = view.getUint32(pos + 1, true);
    pos += 5;
    if (pos + pLen > payload.length) {
      throw new KairoError('kairo: truncated binary batch sub-response payload');
    }
    out.push({ status, payload: payload.subarray(pos, pos + pLen) });
    pos += pLen;
  }
  return out;
}

export function decodeRedirect(payload: Uint8Array): { leaderId: number; addr: string } | null {
  if (payload.length < 6) {
    return null;
  }
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
  const leaderId = view.getInt32(0, true);
  const aLen = view.getUint16(4, true);
  if (6 + aLen > payload.length) {
    return null;
  }
  return { leaderId, addr: textDecoder.decode(payload.subarray(6, 6 + aLen)) };
}

export function decodeBinaryStatusError(
  key: string,
  status: number,
  payload: Uint8Array,
  expectedVersion?: bigint | number,
): Error {
  switch (status) {
    case STATUS_NOT_FOUND:
      return new KeyNotFoundError(key);
    case STATUS_NOT_LEADER:
      return new NoLeaderError();
    case STATUS_VERSION_MISMATCH:
      return new VersionMismatchError(key, expectedVersion);
    case STATUS_MEMORY_LIMIT:
      return new MemoryLimitExceededError();
    case STATUS_UNAUTHORIZED:
      return new AuthenticationError('kairo: authentication failed');
    case STATUS_COMPACTED:
      return new CompactedError();
    case STATUS_MAX_WATCHERS:
      return new MaxWatchersLimitError();
    default:
      return new KairoError(textDecoder.decode(payload) || `kairo: binary error status ${status}`);
  }
}

interface PendingCall {
  resolve: (res: { status: number; payload: Uint8Array }) => void;
  reject: (err: Error) => void;
  timer?: ReturnType<typeof setTimeout>;
  onAbort?: () => void;
  signal?: AbortSignal;
}

interface NetSocket {
  setNoDelay(noDelay?: boolean): void;
  cork?(): void;
  uncork?(): void;
  write(data: Uint8Array): boolean;
  destroy(): void;
  on(event: 'data', listener: (chunk: Uint8Array) => void): void;
  on(event: 'error', listener: (err: Error) => void): void;
  on(event: 'close', listener: () => void): void;
  once(event: 'connect', listener: () => void): void;
  once(event: 'error', listener: (err: Error) => void): void;
}

interface NetModule {
  createConnection(options: { host: string; port: number }): NetSocket;
}

interface TlsModule {
  connect(options: {
    host: string;
    port: number;
    servername?: string;
    ca?: string;
    cert?: string;
    key?: string;
    rejectUnauthorized?: boolean;
    minVersion?: string;
  }): NetSocket;
}

let cachedNetMod: NetModule | null | undefined;
let cachedTlsMod: TlsModule | null | undefined;

async function loadNodeNet(): Promise<NetModule | null> {
  if (cachedNetMod !== undefined) {
    return cachedNetMod;
  }
  try {
    const modName = 'node:net';
    const mod = (await import(/* @vite-ignore */ modName)) as unknown as NetModule;
    cachedNetMod = typeof mod?.createConnection === 'function' ? mod : null;
  } catch {
    cachedNetMod = null;
  }
  return cachedNetMod;
}

async function loadNodeTls(): Promise<TlsModule | null> {
  if (cachedTlsMod !== undefined) {
    return cachedTlsMod;
  }
  try {
    const modName = 'node:tls';
    const mod = (await import(/* @vite-ignore */ modName)) as unknown as TlsModule;
    cachedTlsMod = typeof mod?.connect === 'function' ? mod : null;
  } catch {
    cachedTlsMod = null;
  }
  return cachedTlsMod;
}

/**
 * O(N) chunked byte queue avoiding O(N^2) buffer concatenation on fragmented TCP streams.
 * @internal
 */
export class ChunkQueue {
  private chunks: Uint8Array[] = [];
  private headIdx = 0;
  private headOff = 0;
  private buffered = 0;

  get length(): number {
    return this.buffered;
  }

  push(chunk: Uint8Array): void {
    if (chunk.length === 0) return;
    this.chunks.push(chunk);
    this.buffered += chunk.length;
  }

  /** Reads 4 little-endian bytes at offset 0 without consuming. */
  peekUint32LE(): number {
    const first = this.chunks[this.headIdx]!;
    if (first.length - this.headOff >= 4) {
      return new DataView(first.buffer, first.byteOffset + this.headOff, 4).getUint32(0, true);
    }
    const tmp = new Uint8Array(4);
    let copied = 0;
    let idx = this.headIdx;
    let off = this.headOff;
    while (copied < 4) {
      const c = this.chunks[idx]!;
      const avail = c.length - off;
      const take = Math.min(4 - copied, avail);
      tmp.set(c.subarray(off, off + take), copied);
      copied += take;
      idx++;
      off = 0;
    }
    return new DataView(tmp.buffer).getUint32(0, true);
  }

  /** Consumes exactly n bytes into a contiguous Uint8Array. */
  consume(n: number): Uint8Array {
    if (n === 0) return new Uint8Array(0);
    const first = this.chunks[this.headIdx]!;
    const firstAvail = first.length - this.headOff;
    if (firstAvail >= n) {
      const slice = first.slice(this.headOff, this.headOff + n);
      this.headOff += n;
      this.buffered -= n;
      if (this.headOff === first.length) {
        this.headIdx++;
        this.headOff = 0;
        this.compact();
      }
      return slice;
    }

    const out = new Uint8Array(n);
    let written = 0;
    while (written < n) {
      const c = this.chunks[this.headIdx]!;
      const avail = c.length - this.headOff;
      const take = Math.min(n - written, avail);
      out.set(c.subarray(this.headOff, this.headOff + take), written);
      written += take;
      this.headOff += take;
      if (this.headOff === c.length) {
        this.headIdx++;
        this.headOff = 0;
      }
    }
    this.buffered -= n;
    this.compact();
    return out;
  }

  private compact(): void {
    if (this.headIdx > 64 || (this.headIdx > 0 && this.headIdx >= this.chunks.length)) {
      this.chunks = this.chunks.slice(this.headIdx);
      this.headIdx = 0;
    }
  }
}

export class BinaryConn {
  private readonly socket: NetSocket;
  private readonly pending = new Map<bigint, PendingCall>();
  private readonly watches = new Map<bigint, (ev: WatchEvent | null) => void>();
  private seq = 0n;
  private readonly queue = new ChunkQueue();
  private closed = false;
  private corked = false;

  constructor(socket: NetSocket, initialRemainder: Uint8Array) {
    this.socket = socket;
    if (initialRemainder.length > 0) {
      this.queue.push(initialRemainder);
    }
    socket.on('data', (chunk) => this.onData(chunk));
    socket.on('error', (err) => this.closeWithError(err));
    socket.on('close', () => this.closeWithError(new KairoError('kairo: binary connection closed', { code: 'NETWORK_ERROR' })));
    if (this.queue.length > 0) {
      this.drainFrames();
    }
  }

  isClosed(): boolean {
    return this.closed;
  }

  registerWatch(watchId: bigint, cb: (ev: WatchEvent | null) => void): void {
    if (this.closed) {
      cb(null);
      return;
    }
    this.watches.set(watchId, cb);
  }

  unregisterWatch(watchId: bigint): void {
    this.watches.delete(watchId);
  }

  private onData(chunk: Uint8Array): void {
    this.queue.push(chunk);
    this.drainFrames();
  }

  private drainFrames(): void {
    while (this.queue.length >= FRAME_HEADER_SIZE) {
      const pLen = this.queue.peekUint32LE();
      if (pLen > MAX_CLIENT_FRAME_SIZE) {
        this.closeWithError(
          new KairoError('kairo: binary frame payload exceeds maximum allowed size', {
            code: 'NETWORK_ERROR',
          }),
        );
        return;
      }
      const total = FRAME_HEADER_SIZE + pLen;
      if (this.queue.length < total) {
        return;
      }
      const frame = this.queue.consume(total);
      const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength);
      const reqID = view.getBigUint64(4, true);
      const status = frame[12]!;
      const payload = frame.subarray(FRAME_HEADER_SIZE);

      if (status === STATUS_WATCH_EVENT && reqID === 0n) {
        try {
          const { watchId, event } = decodeWatchEvent(payload);
          const cb = this.watches.get(watchId);
          if (cb) {
            cb(event);
          }
        } catch {
          // Ignore malformed server push frame
        }
        continue;
      }

      const entry = this.pending.get(reqID);
      if (entry) {
        this.pending.delete(reqID);
        if (entry.timer !== undefined) clearTimeout(entry.timer);
        if (entry.signal && entry.onAbort) {
          entry.signal.removeEventListener('abort', entry.onAbort);
        }
        entry.resolve({ status, payload });
      }
    }
  }

  call(
    opCode: number,
    payload: Uint8Array | undefined,
    timeoutMs: number,
    signal?: AbortSignal,
  ): Promise<{ status: number; payload: Uint8Array }> {
    if (this.closed) {
      return Promise.reject(new KairoError('kairo: binary connection closed', { code: 'NETWORK_ERROR' }));
    }
    if (signal?.aborted) {
      return Promise.reject(
        new KairoError('kairo: request aborted by caller', { code: 'ABORTED', cause: signal.reason }),
      );
    }

    const reqID = ++this.seq;
    const frame = encodeFrame(reqID, opCode, payload);

    return new Promise((resolve, reject) => {
      const entry: PendingCall = { resolve, reject, signal };

      if (timeoutMs > 0) {
        entry.timer = setTimeout(() => {
          if (this.pending.delete(reqID)) {
            if (signal && entry.onAbort) {
              signal.removeEventListener('abort', entry.onAbort);
            }
            reject(new TimeoutError(timeoutMs));
          }
        }, timeoutMs);
      }

      if (signal) {
        entry.onAbort = () => {
          if (this.pending.delete(reqID)) {
            if (entry.timer !== undefined) clearTimeout(entry.timer);
            reject(
              new KairoError('kairo: request aborted by caller', {
                code: 'ABORTED',
                cause: signal.reason,
              }),
            );
          }
        };
        signal.addEventListener('abort', entry.onAbort, { once: true });
      }

      this.pending.set(reqID, entry);
      if (!this.corked && typeof this.socket.cork === 'function') {
        this.corked = true;
        this.socket.cork();
        queueMicrotask(() => {
          this.corked = false;
          if (!this.closed) {
            this.socket.uncork?.();
          }
        });
      }
      this.socket.write(frame);
    });
  }

  closeWithError(err: Error): void {
    if (this.closed) return;
    this.closed = true;
    this.socket.destroy();
    for (const [id, entry] of this.pending) {
      this.pending.delete(id);
      if (entry.timer !== undefined) clearTimeout(entry.timer);
      if (entry.signal && entry.onAbort) {
        entry.signal.removeEventListener('abort', entry.onAbort);
      }
      entry.reject(err);
    }
    for (const [wid, cb] of this.watches) {
      this.watches.delete(wid);
      cb(null);
    }
  }

  close(): void {
    this.closeWithError(new ClientClosedError());
  }
}

async function dialBinaryConn(
  host: string,
  port: number,
  useTls: boolean,
  tlsOpts: ResolvedConfig['tls'],
  user: string,
  pass: string,
  timeoutMs: number,
): Promise<BinaryConn> {
  let socket: NetSocket;
  if (useTls) {
    const tlsMod = await loadNodeTls();
    if (!tlsMod) {
      throw new NotBinaryServerError();
    }
    socket = tlsMod.connect({
      host,
      port,
      servername: host,
      ca: tlsOpts?.ca,
      cert: tlsOpts?.cert,
      key: tlsOpts?.key,
      rejectUnauthorized: tlsOpts?.rejectUnauthorized ?? true,
      minVersion: 'TLSv1.3',
    });
  } else {
    const net = await loadNodeNet();
    if (!net) {
      throw new NotBinaryServerError();
    }
    socket = net.createConnection({ host, port });
  }

  return new Promise<BinaryConn>((resolve, reject) => {
    let settled = false;
    let buf: Uint8Array = new Uint8Array(0);

    const timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        socket.destroy();
        reject(new TimeoutError(timeoutMs));
      }
    }, timeoutMs);

    const fail = (err: Error) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        socket.destroy();
        reject(err);
      }
    };

    socket.once('error', (err) => fail(err));
    socket.on('close', () => fail(new NotBinaryServerError()));

    socket.once('connect', () => {
      socket.setNoDelay(true);
      socket.write(encodeHandshake(user, pass));
    });

    const queue = new ChunkQueue();
    const onHandshakeData = (chunk: Uint8Array) => {
      if (settled) return;
      queue.push(chunk);
      if (queue.length < 5) return;

      const hdr = queue.consume(5);
      const status = hdr[0]!;
      if (status === STATUS_UNAUTHORIZED) {
        fail(new AuthenticationError('kairo: authentication failed'));
        return;
      }
      if (status !== STATUS_OK) {
        fail(new NotBinaryServerError());
        return;
      }

      settled = true;
      clearTimeout(timer);
      const remainder = queue.consume(queue.length);
      // Hand socket over to BinaryConn (note: socket.on('data') below only runs once settled)
      resolve(new BinaryConn(socket, remainder));
    };

    socket.on('data', onHandshakeData);
  });
}

interface ParsedTarget {
  host: string;
  port: number;
  useTls: boolean;
  key: string;
  cooldownUntil: number;
}

interface EndpointPoolSlot {
  slots: Array<BinaryConn | null>;
  dialing: Array<Promise<BinaryConn> | null>;
  rr: number;
}

/**
 * Multiplexed KRP1 binary TCP (optionally TLS 1.3) transport for Node.js runtimes.
 * Uses 4 pooled connections per endpoint + circuit-breaker cooldown, and transparently
 * falls back to HttpTransport if the target server does not speak KRP1.
 * @internal
 */
export class BinaryTransport {
  private readonly config: ResolvedConfig;
  private readonly httpTransport: HttpTransport;
  private readonly targets: ParsedTarget[];
  private readonly pools = new Map<string, EndpointPoolSlot>();
  private rrIdx = 0;
  private unsupported = false;
  private closed = false;

  constructor(config: ResolvedConfig, httpTransport: HttpTransport) {
    this.config = config;
    this.httpTransport = httpTransport;
    this.targets = [];

    for (const ep of config.endpoints) {
      try {
        const u = new URL(ep);
        if ((u.protocol !== 'http:' && u.protocol !== 'https:') || !u.hostname) {
          this.unsupported = true;
          break;
        }
        const useTls = u.protocol === 'https:';
        const port = u.port ? Number(u.port) : useTls ? 443 : 80;
        this.targets.push({
          host: u.hostname,
          port,
          useTls,
          key: `${u.hostname}:${port}`,
          cooldownUntil: 0,
        });
      } catch {
        this.unsupported = true;
        break;
      }
    }
    if (this.targets.length === 0) {
      this.unsupported = true;
    }
  }

  isAvailable(): boolean {
    return !this.unsupported && !this.closed;
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (const pool of this.pools.values()) {
      for (const conn of pool.slots) {
        conn?.close();
      }
    }
    this.pools.clear();
  }

  private getPool(key: string): EndpointPoolSlot {
    let pool = this.pools.get(key);
    if (!pool) {
      pool = {
        slots: new Array<BinaryConn | null>(CONNS_PER_ENDPOINT).fill(null),
        dialing: new Array<Promise<BinaryConn> | null>(CONNS_PER_ENDPOINT).fill(null),
        rr: 0,
      };
      this.pools.set(key, pool);
    }
    return pool;
  }

  private async getConn(target: ParsedTarget, timeoutMs: number): Promise<BinaryConn> {
    const pool = this.getPool(target.key);
    const slotIdx = pool.rr % CONNS_PER_ENDPOINT;
    pool.rr = (pool.rr + 1) % CONNS_PER_ENDPOINT;

    const existing = pool.slots[slotIdx];
    if (existing && !existing.isClosed()) {
      return existing;
    }
    const inFlight = pool.dialing[slotIdx];
    if (inFlight) {
      return inFlight;
    }

    const promise = dialBinaryConn(
      target.host,
      target.port,
      target.useTls,
      this.config.tls,
      this.config.username,
      this.config.password,
      timeoutMs,
    )
      .then((conn) => {
        pool.dialing[slotIdx] = null;
        if (this.closed) {
          conn.close();
          throw new ClientClosedError();
        }
        pool.slots[slotIdx] = conn;
        target.cooldownUntil = 0;
        return conn;
      })
      .catch((err) => {
        pool.dialing[slotIdx] = null;
        throw err;
      });

    pool.dialing[slotIdx] = promise;
    return promise;
  }

  private evictConn(targetKey: string, conn: BinaryConn): void {
    const pool = this.pools.get(targetKey);
    if (!pool) return;
    for (let i = 0; i < pool.slots.length; i++) {
      if (pool.slots[i] === conn) {
        pool.slots[i] = null;
      }
    }
    conn.close();
  }

  private pickTarget(startIdx: number, offset: number): ParsedTarget {
    const n = this.targets.length;
    const now = Date.now();
    for (let i = 0; i < n; i++) {
      const cand = this.targets[(startIdx + offset + i) % n]!;
      if (cand.cooldownUntil <= now) {
        return cand;
      }
    }
    return this.targets[(startIdx + offset) % n]!;
  }

  private markTargetFailed(target: ParsedTarget): void {
    if (this.targets.length > 1 && this.config.endpointCooldownMs > 0) {
      target.cooldownUntil = Date.now() + this.config.endpointCooldownMs;
      this.httpTransport.stats.endpointsCooledDown += 1;
    }
  }

  /**
   * Opens a multiplexed KRP1 binary watch stream on a healthy endpoint.
   * Throws `NotBinaryServerError` if the target does not speak KRP1.
   */
  async openWatch(
    key: string,
    options: WatchOptions,
    sinceRev: bigint,
    signal?: AbortSignal,
  ): Promise<{ conn: BinaryConn; watchId: bigint; nextEvent: () => Promise<WatchEvent | null> }> {
    if (this.closed) {
      throw new ClientClosedError();
    }
    if (this.unsupported) {
      throw new NotBinaryServerError();
    }

    const reqPayload = encodeWatchReq(
      key,
      Boolean(options.prefix),
      Boolean(options.progressNotify),
      sinceRev,
    );
    const timeoutMs = this.config.requestTimeoutMs;
    const n = this.targets.length;
    const startIdx = this.rrIdx;
    let lastErr: unknown;

    for (let attempt = 0; attempt < n; attempt++) {
      const target = this.pickTarget(startIdx, attempt);
      let conn: BinaryConn;
      try {
        conn = await this.getConn(target, timeoutMs);
      } catch (err) {
        if (err instanceof NotBinaryServerError) {
          this.unsupported = true;
          throw err;
        }
        if (err instanceof AuthenticationError || err instanceof ClientClosedError) {
          throw err;
        }
        this.markTargetFailed(target);
        lastErr = err;
        continue;
      }

      const eventQueue: Array<WatchEvent | null> = [];
      let waiter: ((ev: WatchEvent | null) => void) | null = null;
      const pushEvent = (ev: WatchEvent | null) => {
        if (waiter) {
          const fn = waiter;
          waiter = null;
          fn(ev);
        } else {
          eventQueue.push(ev);
        }
      };

      try {
        const res = await conn.call(OP_WATCH, reqPayload, timeoutMs, signal);
        if (res.status === STATUS_COMPACTED) {
          throw new CompactedError();
        }
        if (res.status === STATUS_MAX_WATCHERS) {
          this.markTargetFailed(target);
          lastErr = new MaxWatchersLimitError();
          continue;
        }
        if (res.status !== STATUS_OK) {
          throw decodeBinaryStatusError(key, res.status, res.payload);
        }
        const watchId = decodeWatchID(res.payload);
        conn.registerWatch(watchId, pushEvent);
        return {
          conn,
          watchId,
          nextEvent: () => {
            if (eventQueue.length > 0) {
              return Promise.resolve(eventQueue.shift()!);
            }
            return new Promise<WatchEvent | null>((resolve) => {
              waiter = resolve;
            });
          },
        };
      } catch (err) {
        if (
          err instanceof CompactedError ||
          err instanceof AuthenticationError ||
          err instanceof ClientClosedError
        ) {
          throw err;
        }
        this.evictConn(target.key, conn);
        this.markTargetFailed(target);
        lastErr = err;
      }
    }

    if (lastErr instanceof Error) {
      throw lastErr;
    }
    throw new NoLeaderError();
  }

  async do(
    opCode: number,
    payload: Uint8Array | undefined,
    options?: RequestOptions,
  ): Promise<{ status: number; payload: Uint8Array }> {
    if (this.closed) {
      throw new ClientClosedError();
    }
    if (this.unsupported) {
      throw new NotBinaryServerError();
    }

    const prevStats = { ...this.httpTransport.stats };
    this.httpTransport.stats.totalOperations += 1;
    const timeoutMs = options?.timeoutMs ?? this.config.requestTimeoutMs;
    const n = this.targets.length;
    const attempts = Math.max(this.config.retryAttempts, n);
    const startIdx = this.rrIdx;
    let lastErr: unknown;

    for (let attempt = 0; attempt < attempts; attempt++) {
      this.httpTransport.stats.rawHttpAttempts += 1;

      if (this.closed) {
        this.httpTransport.stats.finalFailures += 1;
        throw new ClientClosedError();
      }
      if (options?.signal?.aborted) {
        this.httpTransport.stats.finalFailures += 1;
        throw new KairoError('kairo: request aborted by caller', {
          code: 'ABORTED',
          cause: options.signal.reason,
        });
      }

      const target = this.pickTarget(startIdx, attempt);
      let conn: BinaryConn;
      try {
        conn = await this.getConn(target, timeoutMs);
      } catch (err) {
        if (err instanceof NotBinaryServerError) {
          this.unsupported = true;
          // Roll back probe stats completely so HTTP fallback records the op cleanly
          Object.assign(this.httpTransport.stats, prevStats);
          throw err;
        }
        if (err instanceof AuthenticationError || err instanceof ClientClosedError) {
          this.httpTransport.stats.finalFailures += 1;
          throw err;
        }
        this.markTargetFailed(target);
        this.rrIdx = (this.rrIdx + 1) % n;
        this.httpTransport.stats.absorbedFailures += 1;
        this.httpTransport.stats.networkDropErrors += 1;
        lastErr = err;
        if (attempt + 1 < attempts && attempt + 1 >= n) {
          await sleepWithSignal(this.config.retryBackoffMs * (1 << (attempt + 1 - n)), options?.signal);
        }
        continue;
      }

      try {
        const res = await conn.call(opCode, payload, timeoutMs, options?.signal);
        if (res.status === STATUS_NOT_LEADER && attempt + 1 < attempts) {
          const redir = decodeRedirect(res.payload);
          if (redir && redir.addr) {
            const existingIdx = this.targets.findIndex((t) => t.key === redir.addr);
            if (existingIdx >= 0) {
              this.rrIdx = existingIdx;
            } else {
              const parts = redir.addr.split(':');
              const port = Number(parts[parts.length - 1]);
              const host = parts.slice(0, -1).join(':');
              if (host && Number.isInteger(port) && port > 0) {
                this.targets.push({
                  host,
                  port,
                  useTls: target.useTls,
                  key: redir.addr,
                  cooldownUntil: 0,
                });
                this.rrIdx = this.targets.length - 1;
              } else {
                this.rrIdx = (this.rrIdx + 1) % n;
              }
            }
          } else {
            this.rrIdx = (this.rrIdx + 1) % n;
          }
          this.httpTransport.stats.absorbedFailures += 1;
          this.httpTransport.stats.leaderElectionErrors += 1;
          lastErr = new NoLeaderError();
          if (!redir && attempt + 1 >= n) {
            await sleepWithSignal(this.config.retryBackoffMs * (1 << (attempt + 1 - n)), options?.signal);
          }
          continue;
        }
        if (attempt > 0) {
          this.httpTransport.stats.retriedOperations += 1;
        }
        return res;
      } catch (err) {
        this.evictConn(target.key, conn);
        this.markTargetFailed(target);
        if (err instanceof ClientClosedError || options?.signal?.aborted) {
          this.httpTransport.stats.finalFailures += 1;
          throw err;
        }
        this.rrIdx = (this.rrIdx + 1) % n;
        this.httpTransport.stats.absorbedFailures += 1;
        this.httpTransport.stats.networkDropErrors += 1;
        lastErr = err;
        if (attempt + 1 < attempts && attempt + 1 >= n) {
          await sleepWithSignal(this.config.retryBackoffMs * (1 << (attempt + 1 - n)), options?.signal);
        }
      }
    }

    this.httpTransport.stats.finalFailures += 1;
    if (lastErr instanceof Error) {
      throw lastErr;
    }
    throw new NoLeaderError();
  }
}


const TXN_FLAG_CLIENT_ID = 1 << 0;
const TXN_OP_FLAG_EXPECTED_VERSION = 1 << 0;
const TXN_OP_FLAG_TTL = 1 << 1;
const TXN_OP_FLAG_LEASE = 1 << 2;

function txnTargetCode(t: TxnCompare['target']): number {
  switch (t) {
    case 'version':
      return 1;
    case 'mod_revision':
      return 2;
    case 'value':
      return 3;
    case 'exists':
      return 4;
    case 'lease':
      return 5;
  }
}

function txnCmpOpCode(op: TxnCompare['op']): number {
  switch (op) {
    case '==':
      return 1;
    case '!=':
      return 2;
    case '<':
      return 3;
    case '<=':
      return 4;
    case '>':
      return 5;
    case '>=':
      return 6;
  }
}

function txnOpCode(op: TxnOp['op']): number {
  switch (op) {
    case 'GET':
      return 1;
    case 'PUT':
      return 2;
    case 'DELETE':
      return 3;
  }
}

function txnOpFromCode(code: number): 'GET' | 'PUT' | 'DELETE' {
  switch (code) {
    case 1:
      return 'GET';
    case 2:
      return 'PUT';
    case 3:
      return 'DELETE';
    default:
      throw new KairoError(`kairo: unknown txn op code ${code}`);
  }
}

export function encodeTxnReq(
  cmps: TxnCompare[],
  thenOps: TxnOp[],
  elseOps: TxnOp[],
  clientId?: string,
  seqNum?: bigint,
): Uint8Array {
  const chunks: Uint8Array[] = [];
  const pushU8 = (v: number) => chunks.push(Uint8Array.of(v));
  const pushU16 = (v: number) => {
    const b = new Uint8Array(2);
    new DataView(b.buffer).setUint16(0, v, false);
    chunks.push(b);
  };
  const pushU32 = (v: number) => {
    const b = new Uint8Array(4);
    new DataView(b.buffer).setUint32(0, v, false);
    chunks.push(b);
  };
  const pushU64 = (v: bigint | number) => {
    const b = new Uint8Array(8);
    new DataView(b.buffer).setBigUint64(0, BigInt(v), false);
    chunks.push(b);
  };
  const pushU16Str = (s: string) => {
    const bytes = textEncoder.encode(s);
    assertMaxBytes('key', bytes, MAX_KEY_BYTES);
    pushU16(bytes.length);
    chunks.push(bytes);
  };
  const pushU32Str = (s: string) => {
    const bytes = textEncoder.encode(s);
    pushU32(bytes.length);
    chunks.push(bytes);
  };

  const hasClient = Boolean(clientId) && seqNum !== undefined && seqNum > 0n;
  pushU8(hasClient ? TXN_FLAG_CLIENT_ID : 0);
  if (hasClient) {
    pushU16Str(clientId!);
    pushU64(seqNum!);
  }

  pushU16(cmps.length);
  for (const c of cmps) {
    pushU8(txnTargetCode(c.target));
    pushU8(txnCmpOpCode(c.op));
    pushU16Str(c.key);
    switch (c.target) {
      case 'version':
        pushU64(c.version ?? 0n);
        break;
      case 'mod_revision':
        pushU64(c.modRevision ?? 0n);
        break;
      case 'lease':
        pushU64(c.leaseId ?? 0n);
        break;
      case 'exists':
        pushU8(c.exists ? 1 : 0);
        break;
      case 'value':
        pushU32Str(c.value ?? '');
        break;
    }
  }

  const pushOps = (ops: TxnOp[]) => {
    pushU16(ops.length);
    for (const o of ops) {
      let flags = 0;
      if (o.expectedVersion !== undefined) flags |= TXN_OP_FLAG_EXPECTED_VERSION;
      if (o.ttlMs !== undefined && o.ttlMs > 0) flags |= TXN_OP_FLAG_TTL;
      if (o.leaseId !== undefined && BigInt(o.leaseId) !== 0n) flags |= TXN_OP_FLAG_LEASE;
      pushU8(txnOpCode(o.op));
      pushU8(flags);
      pushU16Str(o.key);
      if (o.op === 'PUT') {
        pushU32Str(o.value ?? '');
      }
      if (flags & TXN_OP_FLAG_EXPECTED_VERSION) {
        pushU64(o.expectedVersion!);
      }
      if (flags & TXN_OP_FLAG_TTL) {
        pushU64(o.ttlMs!);
      }
      if (flags & TXN_OP_FLAG_LEASE) {
        pushU64(o.leaseId!);
      }
    }
  };

  pushOps(thenOps);
  pushOps(elseOps);

  let total = 0;
  for (const c of chunks) total += c.length;
  const out = new Uint8Array(total);
  let off = 0;
  for (const c of chunks) {
    out.set(c, off);
    off += c.length;
  }
  return out;
}

export function decodeTxnResp(payload: Uint8Array): TxnResult {
  if (payload.length < 11) {
    throw new KairoError('kairo: truncated binary txn response');
  }
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
  const succeeded = payload[0]! !== 0;
  const revision = view.getBigUint64(1, false);
  const count = view.getUint16(9, false);
  let pos = 11;
  const results: TxnOpResult[] = [];
  for (let i = 0; i < count; i++) {
    if (pos + 4 > payload.length) {
      throw new KairoError('kairo: truncated binary txn op result header');
    }
    const op = txnOpFromCode(payload[pos]!);
    const found = payload[pos + 1]! !== 0;
    pos += 2;
    const kLen = view.getUint16(pos, false);
    pos += 2;
    if (pos + kLen + 4 > payload.length) {
      throw new KairoError('kairo: truncated binary txn op result key');
    }
    const key = textDecoder.decode(payload.subarray(pos, pos + kLen));
    pos += kLen;
    const vLen = view.getUint32(pos, false);
    pos += 4;
    if (pos + vLen + 16 > payload.length) {
      throw new KairoError('kairo: truncated binary txn op result value');
    }
    const value = textDecoder.decode(payload.subarray(pos, pos + vLen));
    pos += vLen;
    const version = view.getBigUint64(pos, false);
    const modRevision = view.getBigUint64(pos + 8, false);
    pos += 16;
    const item: TxnOpResult = { op, key, found, version, modRevision };
    if (found) {
      item.value = value;
    }
    results.push(item);
  }
  return { succeeded, revision, results };
}
