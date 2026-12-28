import { type ResolvedConfig } from './config.js';
import {
  AuthenticationError,
  ClientClosedError,
  KairoError,
  KeyNotFoundError,
  MemoryLimitExceededError,
  NoLeaderError,
  TimeoutError,
  VersionMismatchError,
} from './errors.js';
import { type HttpTransport, sleepWithSignal } from './transport.js';
import { type KeyValue, type RequestOptions } from './types.js';

export const OP_GET = 1;
export const OP_PUT = 2;
export const OP_DELETE = 3;
export const OP_PING = 4;
export const OP_SCAN_PREFIX = 5;
export const OP_BATCH = 6;
export const OP_WATCH = 7;
export const OP_UNWATCH = 8;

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
const FRAME_HEADER_SIZE = 13;
const MAX_CLIENT_FRAME_SIZE = 16 * 1024 * 1024; // 16 MB DoS bound

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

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
  expectedVersion?: number,
  clientId?: string,
  seqNum?: bigint,
): Uint8Array {
  const kBytes = textEncoder.encode(key);
  const vBytes = textEncoder.encode(value);
  const hasExp = expectedVersion !== undefined;
  const hasClient = Boolean(clientId) && seqNum !== undefined && seqNum > 0n;
  const cBytes = hasClient ? textEncoder.encode(clientId) : null;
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
  const hasClient = Boolean(clientId) && seqNum !== undefined && seqNum > 0n;
  const cBytes = hasClient ? textEncoder.encode(clientId) : null;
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
  const buf = new Uint8Array(2 + pBytes.length + (stale ? 1 : 0));
  const view = new DataView(buf.buffer);
  view.setUint16(0, pBytes.length, true);
  buf.set(pBytes, 2);
  if (stale) {
    buf[2 + pBytes.length] = SCAN_FLAG_STALE;
  }
  return buf;
}

export function decodeItemResp(key: string, payload: Uint8Array): KeyValue {
  if (payload.length < 20) {
    throw new KairoError('kairo: truncated binary item response');
  }
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
  const version = Number(view.getBigUint64(0, true));
  const modRevision = Number(view.getBigUint64(8, true));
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
    const version = Number(view.getBigUint64(pos, true));
    pos += 8;
    const modRevision = Number(view.getBigUint64(pos, true));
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
  expectedVersion?: number,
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

function concatBytes(a: Uint8Array, b: Uint8Array): Uint8Array {
  if (a.length === 0) return b;
  const out = new Uint8Array(a.length + b.length);
  out.set(a, 0);
  out.set(b, a.length);
  return out;
}

class BinaryConn {
  private readonly socket: NetSocket;
  private readonly pending = new Map<bigint, PendingCall>();
  private seq = 0n;
  private buf: Uint8Array = new Uint8Array(0);
  private closed = false;
  private corked = false;

  constructor(socket: NetSocket, initialRemainder: Uint8Array) {
    this.socket = socket;
    this.buf = initialRemainder;
    socket.on('data', (chunk) => this.onData(chunk));
    socket.on('error', (err) => this.closeWithError(err));
    socket.on('close', () => this.closeWithError(new KairoError('kairo: binary connection closed', { code: 'NETWORK_ERROR' })));
    if (this.buf.length > 0) {
      this.drainFrames();
    }
  }

  isClosed(): boolean {
    return this.closed;
  }

  private onData(chunk: Uint8Array): void {
    this.buf = concatBytes(this.buf, chunk);
    this.drainFrames();
  }

  private drainFrames(): void {
    while (this.buf.length >= FRAME_HEADER_SIZE) {
      const view = new DataView(this.buf.buffer, this.buf.byteOffset, this.buf.byteLength);
      const pLen = view.getUint32(0, true);
      if (pLen > MAX_CLIENT_FRAME_SIZE) {
        this.closeWithError(
          new KairoError('kairo: binary frame payload exceeds maximum allowed size', {
            code: 'NETWORK_ERROR',
          }),
        );
        return;
      }
      const total = FRAME_HEADER_SIZE + pLen;
      if (this.buf.length < total) {
        return;
      }
      const reqID = view.getBigUint64(4, true);
      const status = this.buf[12]!;
      const payload = this.buf.slice(FRAME_HEADER_SIZE, total);
      this.buf = this.buf.subarray(total);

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

    const onHandshakeData = (chunk: Uint8Array) => {
      if (settled) return;
      buf = concatBytes(buf, chunk);
      if (buf.length < 5) return;

      const status = buf[0]!;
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
      const remainder = buf.subarray(5);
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
}

/**
 * Multiplexed KRP1 binary TCP (optionally TLS 1.3) transport for Node.js runtimes.
 * Transparently falls back to HttpTransport if the target server does not speak KRP1.
 * @internal
 */
export class BinaryTransport {
  private readonly config: ResolvedConfig;
  private readonly httpTransport: HttpTransport;
  private readonly targets: ParsedTarget[];
  private readonly conns = new Map<string, BinaryConn>();
  private readonly dialing = new Map<string, Promise<BinaryConn>>();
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
        this.targets.push({ host: u.hostname, port, useTls, key: `${u.hostname}:${port}` });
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
    for (const conn of this.conns.values()) {
      conn.close();
    }
    this.conns.clear();
  }

  private async getConn(target: ParsedTarget, timeoutMs: number): Promise<BinaryConn> {
    const existing = this.conns.get(target.key);
    if (existing && !existing.isClosed()) {
      return existing;
    }
    const inFlight = this.dialing.get(target.key);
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
        this.dialing.delete(target.key);
        if (this.closed) {
          conn.close();
          throw new ClientClosedError();
        }
        this.conns.set(target.key, conn);
        return conn;
      })
      .catch((err) => {
        this.dialing.delete(target.key);
        throw err;
      });

    this.dialing.set(target.key, promise);
    return promise;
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

      const target = this.targets[(startIdx + attempt) % n]!;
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
                this.targets.push({ host, port, useTls: target.useTls, key: redir.addr });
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
        if (this.conns.get(target.key) === conn) {
          this.conns.delete(target.key);
          conn.close();
        }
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
