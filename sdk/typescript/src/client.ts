import { ClusterClient } from './cluster.js';
import {
  DEFAULT_MAX_OCC_RETRIES,
  DEFAULT_OCC_BACKOFF_MS,
  type KairoConfig,
  resolveConfig,
} from './config.js';
import {
  BadRequestError,
  ClientClosedError,
  KairoError,
  KeyNotFoundError,
  MaxRetriesExceededError,
  MemoryLimitExceededError,
  NoLeaderError,
  VersionMismatchError,
} from './errors.js';
import { extractErrorMessage, HttpTransport, sleepWithSignal } from './transport.js';
import {
  type BinaryKeyValue,
  type ClientStats,
  type GetOptions,
  type JsonKeyValue,
  type KeyValue,
  type LeaseInfo,
  mapKeyValue,
  type PutOptions,
  type RangeOptions,
  type RangeResult,
  type RequestOptions,
  type TxnCompare,
  type TxnOp,
  type TxnResult,
  type UpdateOptions,
  type WatchOptions,
  type WireKeyValue,
} from './types.js';
import { WatchStream } from './watch.js';
import {
  BinaryTransport,
  decodeBatchResp,
  decodeBinaryStatusError,
  decodeItemBytesResp,
  decodeItemResp,
  decodeRangeResp,
  decodeScanResp,
  decodeTxnResp,
  encodeBatchReq,
  encodeDeleteReq,
  encodeGetReq,
  encodePutBytesReq,
  encodePutReq,
  encodeRangeReq,
  encodeScanReq,
  encodeTxnReq,
  NotBinaryServerError,
  OP_BATCH,
  OP_DELETE,
  OP_GET,
  OP_PUT,
  OP_RANGE,
  OP_SCAN_PREFIX,
  OP_TXN,
  STATUS_NOT_FOUND,
  STATUS_OK,
} from './wire.js';

/**
 * Production-grade TypeScript client for a Kairo distributed key-value cluster.
 *
 * Supports linearizable and stale reads, atomic Compare-And-Swap (CAS),
 * Optimistic Concurrency Control (OCC) retry loops, JSON value helpers,
 * zero-loss SSE streaming watches, endpoint failover pooling, and full
 * cluster/admin operations via `client.cluster`.
 */
export class KairoClient implements Disposable {
  private readonly transport: HttpTransport;
  private readonly binaryTransport: BinaryTransport | null;
  private readonly clientId: string;
  private writeSeq = 0n;

  /** Cluster observability, health, snapshot, and dynamic membership API. */
  readonly cluster: ClusterClient;

  constructor(config: KairoConfig) {
    const resolved = resolveConfig(config);
    this.clientId =
      typeof globalThis.crypto?.randomUUID === 'function'
        ? globalThis.crypto.randomUUID()
        : `${Date.now().toString(16)}-${Math.random().toString(16).slice(2)}`;
    this.transport = new HttpTransport(resolved);
    this.binaryTransport = resolved.forceHttp
      ? null
      : new BinaryTransport(resolved, this.transport);
    this.cluster = new ClusterClient(this.transport);
  }

  private nextWriteSeq(): bigint {
    this.writeSeq += 1n;
    return this.writeSeq;
  }

  /**
   * Retrieves the current value and version metadata for `key`.
   *
   * Performs a strictly linearizable Raft §8 ReadIndex read by default.
   * Pass `{ stale: true }` for sub-millisecond eventual-consistency reads
   * directly from local node memory.
   *
   * Throws `KeyNotFoundError` if the key does not exist.
   */
  async get(key: string, options?: GetOptions): Promise<KeyValue> {
    if (!key) {
      throw new BadRequestError('kairo: key cannot be empty');
    }

    if (this.binaryTransport?.isAvailable()) {
      try {
        const res = await this.binaryTransport.do(
          OP_GET,
          encodeGetReq(key, Boolean(options?.stale)),
          options,
        );
        if (res.status === STATUS_OK) {
          return decodeItemResp(key, res.payload);
        }
        throw decodeBinaryStatusError(key, res.status, res.payload);
      } catch (err) {
        if (!(err instanceof NotBinaryServerError)) {
          throw err;
        }
      }
    }

    const params = new URLSearchParams();
    params.set('key', key);
    if (options?.stale) {
      params.set('stale', 'true');
    }

    const res = await this.transport.request('GET', `/get?${params.toString()}`, undefined, options);

    if (res.status === 200) {
      return mapKeyValue(JSON.parse(res.bodyText) as WireKeyValue);
    }
    if (res.status === 404) {
      throw new KeyNotFoundError(key);
    }
    if (res.status === 503) {
      if (res.bodyText.includes('no elected leader')) {
        throw new NoLeaderError();
      }
      throw new KairoError(extractErrorMessage(res.bodyText), { statusCode: 503 });
    }
    throw new KairoError(
      `kairo: get failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
      { statusCode: res.status },
    );
  }

  /**
   * Convenience wrapper around `get()` that returns `null` instead of throwing
   * `KeyNotFoundError` when the key does not exist.
   */
  async getOrNull(key: string, options?: GetOptions): Promise<KeyValue | null> {
    try {
      return await this.get(key, options);
    } catch (err) {
      if (err instanceof KeyNotFoundError) {
        return null;
      }
      throw err;
    }
  }

  /**
   * Retrieves all key-value records whose keys start with `prefix`.
   * Performs a strictly linearizable, point-in-time atomic scan by default;
   * pass `{ stale: true }` for local stale prefix scans.
   */
  async prefixScan(prefix: string, options?: GetOptions): Promise<KeyValue[]> {
    if (!prefix) {
      throw new BadRequestError('kairo: prefix cannot be empty');
    }

    if (this.binaryTransport?.isAvailable()) {
      try {
        const res = await this.binaryTransport.do(
          OP_SCAN_PREFIX,
          encodeScanReq(prefix, Boolean(options?.stale)),
          options,
        );
        if (res.status === STATUS_OK) {
          return decodeScanResp(res.payload);
        }
        throw decodeBinaryStatusError(prefix, res.status, res.payload);
      } catch (err) {
        if (!(err instanceof NotBinaryServerError)) {
          throw err;
        }
      }
    }

    const params = new URLSearchParams();
    params.set('key', prefix);
    params.set('prefix', 'true');
    if (options?.stale) {
      params.set('stale', 'true');
    }

    const res = await this.transport.request('GET', `/get?${params.toString()}`, undefined, options);

    if (res.status !== 200) {
      throw new KairoError(
        `kairo: prefixScan failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
        { statusCode: res.status },
      );
    }

    const parsed = JSON.parse(res.bodyText) as { kvs?: WireKeyValue[] | null };
    return (parsed.kvs ?? []).map(mapKeyValue);
  }

  /**
   * Executes a sorted, point-in-time atomic half-open `[startKey, endKey)` range query
   * with optional `limit`, `cursor` pagination, `keysOnly`, and `stale` reads.
   */
  async range(
    startKey: string,
    endKey = '',
    options?: RangeOptions,
  ): Promise<RangeResult> {
    if (this.binaryTransport?.isAvailable()) {
      try {
        const res = await this.binaryTransport.do(
          OP_RANGE,
          encodeRangeReq(
            startKey,
            endKey,
            options?.cursor ?? '',
            options?.limit ?? 0,
            Boolean(options?.stale),
            Boolean(options?.keysOnly),
          ),
          options,
        );
        if (res.status === STATUS_OK) {
          return decodeRangeResp(res.payload);
        }
        throw decodeBinaryStatusError(startKey, res.status, res.payload);
      } catch (err) {
        if (!(err instanceof NotBinaryServerError)) {
          throw err;
        }
      }
    }

    const params = new URLSearchParams();
    if (startKey) params.set('start', startKey);
    if (endKey) params.set('end', endKey);
    if (options?.cursor) params.set('cursor', options.cursor);
    if (options?.limit && options.limit > 0) params.set('limit', String(options.limit));
    if (options?.keysOnly) params.set('keys_only', 'true');
    if (options?.stale) params.set('stale', 'true');

    const res = await this.transport.request('GET', `/range?${params.toString()}`, undefined, options);
    if (res.status !== 200) {
      throw new KairoError(
        `kairo: range failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
        { statusCode: res.status },
      );
    }
    const parsed = JSON.parse(res.bodyText) as {
      kvs?: WireKeyValue[] | null;
      mod_revision?: number;
      more?: boolean;
      next_cursor?: string;
    };
    return {
      kvs: (parsed.kvs ?? []).map(mapKeyValue),
      modRevision: BigInt(parsed.mod_revision ?? 0),
      more: Boolean(parsed.more),
      nextCursor: parsed.next_cursor ?? '',
    };
  }

  /**
   * Retrieves arbitrary raw binary bytes for `key` without UTF-8 encoding loss.
   */
  async getBytes(key: string, options?: GetOptions): Promise<BinaryKeyValue> {
    if (!key) {
      throw new BadRequestError('kairo: key cannot be empty');
    }

    if (this.binaryTransport?.isAvailable()) {
      try {
        const res = await this.binaryTransport.do(
          OP_GET,
          encodeGetReq(key, Boolean(options?.stale)),
          options,
        );
        if (res.status === STATUS_OK) {
          return decodeItemBytesResp(key, res.payload);
        }
        throw decodeBinaryStatusError(key, res.status, res.payload);
      } catch (err) {
        if (!(err instanceof NotBinaryServerError)) {
          throw err;
        }
      }
    }

    const params = new URLSearchParams();
    params.set('key', key);
    params.set('encoding', 'base64');
    if (options?.stale) params.set('stale', 'true');

    const res = await this.transport.request('GET', `/get?${params.toString()}`, undefined, options);
    if (res.status === 404) {
      throw new KeyNotFoundError(key);
    }
    if (res.status !== 200) {
      throw new KairoError(
        `kairo: getBytes failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
        { statusCode: res.status },
      );
    }
    const parsed = JSON.parse(res.bodyText) as {
      key: string;
      value_base64?: string;
      version: number;
      mod_revision: number;
    };
    const raw = Buffer.from(parsed.value_base64 ?? '', 'base64');
    return {
      key: parsed.key,
      value: new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength),
      version: BigInt(parsed.version),
      modRevision: BigInt(parsed.mod_revision),
    };
  }

  /**
   * Stores arbitrary raw binary bytes for `key` without UTF-8 encoding loss.
   */
  async putBytes(key: string, value: Uint8Array, options?: PutOptions): Promise<BinaryKeyValue> {
    if (!key) {
      throw new BadRequestError('kairo: key cannot be empty');
    }
    const seqNum = this.nextWriteSeq();
    const hasTtlOrLease = Boolean(options?.ttlMs) || options?.leaseId !== undefined;

    if (this.binaryTransport?.isAvailable() && !hasTtlOrLease) {
      try {
        const res = await this.binaryTransport.do(
          OP_PUT,
          encodePutBytesReq(key, value, undefined, this.clientId, seqNum),
          options,
        );
        if (res.status === STATUS_OK) {
          return decodeItemBytesResp(key, res.payload);
        }
        throw decodeBinaryStatusError(key, res.status, res.payload);
      } catch (err) {
        if (!(err instanceof NotBinaryServerError)) {
          throw err;
        }
      }
    }

    const payload: Record<string, unknown> = {
      key,
      value_base64: Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString('base64'),
    };
    if (options?.ttlMs !== undefined && options.ttlMs > 0) payload.ttl_ms = options.ttlMs;
    if (options?.leaseId !== undefined) payload.lease_id = Number(options.leaseId);

    const res = await this.transport.request(
      'POST',
      '/put',
      JSON.stringify(payload),
      options,
      {
        'X-Kairo-Client-Id': this.clientId,
        'X-Kairo-Seq-Num': seqNum.toString(),
      },
    );
    if (res.status !== 200) {
      throw new KairoError(
        `kairo: putBytes failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
        { statusCode: res.status },
      );
    }
    const parsed = JSON.parse(res.bodyText) as { version: number; mod_revision: number };
    return {
      key,
      value: new Uint8Array(value),
      version: BigInt(parsed.version),
      modRevision: BigInt(parsed.mod_revision),
    };
  }

  /**
   * Unconditionally creates or replaces `key` with `value` via Raft consensus.
   * Pass `{ ttlMs }` or `{ leaseId }` for expiring keys or distributed locks.
   */
  async put(key: string, value: string, options?: PutOptions): Promise<KeyValue> {
    return this.putInternal(key, value, undefined, options);
  }

  /**
   * Grants a new distributed lease with TTL in milliseconds (`POST /lease/grant`).
   */
  async grantLease(ttlMs: number, options?: RequestOptions): Promise<LeaseInfo> {
    if (!Number.isInteger(ttlMs) || ttlMs <= 0) {
      throw new BadRequestError('kairo: lease ttlMs must be a positive integer');
    }
    const res = await this.transport.request(
      'POST',
      '/lease/grant',
      JSON.stringify({ ttl_ms: ttlMs }),
      options,
    );
    if (res.status !== 200) {
      throw new KairoError(
        `kairo: grantLease failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
        { statusCode: res.status },
      );
    }
    const parsed = JSON.parse(res.bodyText) as { lease_id: number; ttl_ms: number; expires_at: number };
    return {
      leaseId: BigInt(parsed.lease_id),
      ttlMs: parsed.ttl_ms,
      expiresAt: BigInt(parsed.expires_at),
    };
  }

  /**
   * Refreshes an active distributed lease (`POST /lease/keepalive`).
   */
  async keepAliveLease(leaseId: bigint | number, options?: RequestOptions): Promise<LeaseInfo> {
    const res = await this.transport.request(
      'POST',
      '/lease/keepalive',
      JSON.stringify({ lease_id: Number(leaseId) }),
      options,
    );
    if (res.status !== 200) {
      throw new KairoError(
        `kairo: keepAliveLease failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
        { statusCode: res.status },
      );
    }
    const parsed = JSON.parse(res.bodyText) as { lease_id: number; ttl_ms: number; expires_at: number };
    return {
      leaseId: BigInt(parsed.lease_id),
      ttlMs: parsed.ttl_ms,
      expiresAt: BigInt(parsed.expires_at),
    };
  }

  /**
   * Revokes a distributed lease and deletes all attached keys (`POST /lease/revoke`).
   */
  async revokeLease(leaseId: bigint | number, options?: RequestOptions): Promise<void> {
    const res = await this.transport.request(
      'POST',
      '/lease/revoke',
      JSON.stringify({ lease_id: Number(leaseId) }),
      options,
    );
    if (res.status !== 200) {
      throw new KairoError(
        `kairo: revokeLease failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
        { statusCode: res.status },
      );
    }
  }

  /**
   * Atomically sets `key` to `newValue` only if its current version matches
   * `expectedVersion`.
   *
   * - `expectedVersion === 0`: Creates the key only if it does not already exist.
   * - `expectedVersion > 0`: Updates the key only if `current.version === expectedVersion`.
   *
   * Throws `VersionMismatchError` on HTTP 409 Conflict.
   */
  async compareAndSwap(
    key: string,
    expectedVersion: bigint | number,
    newValue: string,
    options?: RequestOptions,
  ): Promise<KeyValue> {
    if (
      (typeof expectedVersion === 'number' &&
        (!Number.isInteger(expectedVersion) || expectedVersion < 0)) ||
      (typeof expectedVersion === 'bigint' && expectedVersion < 0n)
    ) {
      throw new BadRequestError('kairo: expectedVersion must be a non-negative integer');
    }
    return this.putInternal(key, newValue, expectedVersion, options);
  }

  /**
   * Retrieves multiple keys in a single multiplexed KRP1 `OpBatch` frame (falling back to HTTP if needed).
   * Missing keys are returned as `null` at their corresponding index.
   */
  async batchGet(keys: string[], options?: GetOptions): Promise<Array<KeyValue | null>> {
    if (keys.length === 0) {
      return [];
    }
    for (const k of keys) {
      if (!k) {
        throw new BadRequestError('kairo: key cannot be empty');
      }
    }

    if (this.binaryTransport?.isAvailable()) {
      try {
        const subReqs = keys.map((k) => ({
          opCode: OP_GET,
          payload: encodeGetReq(k, Boolean(options?.stale)),
        }));
        const res = await this.binaryTransport.do(OP_BATCH, encodeBatchReq(subReqs), options);
        if (res.status !== STATUS_OK) {
          throw decodeBinaryStatusError(keys[0]!, res.status, res.payload);
        }
        const subResps = decodeBatchResp(res.payload);
        return subResps.map((sr, i) => {
          if (sr.status === STATUS_NOT_FOUND) {
            return null;
          }
          if (sr.status === STATUS_OK) {
            return decodeItemResp(keys[i]!, sr.payload);
          }
          throw decodeBinaryStatusError(keys[i]!, sr.status, sr.payload);
        });
      } catch (err) {
        if (!(err instanceof NotBinaryServerError)) {
          throw err;
        }
      }
    }

    return Promise.all(keys.map((k) => this.getOrNull(k, options)));
  }

  /**
   * Writes multiple key-value items in a single multiplexed KRP1 `OpBatch` frame (falling back to HTTP if needed).
   */
  async batchPut(
    items: Array<{ key: string; value: string; expectedVersion?: bigint | number }>,
    options?: RequestOptions,
  ): Promise<KeyValue[]> {
    if (items.length === 0) {
      return [];
    }
    for (const it of items) {
      if (!it.key) {
        throw new BadRequestError('kairo: key cannot be empty');
      }
    }

    if (this.binaryTransport?.isAvailable()) {
      try {
        const subReqs = items.map((it) => ({
          opCode: OP_PUT,
          payload: encodePutReq(
            it.key,
            it.value,
            it.expectedVersion,
            this.clientId,
            this.nextWriteSeq(),
          ),
        }));
        const res = await this.binaryTransport.do(OP_BATCH, encodeBatchReq(subReqs), options);
        if (res.status !== STATUS_OK) {
          throw decodeBinaryStatusError(items[0]!.key, res.status, res.payload);
        }
        const subResps = decodeBatchResp(res.payload);
        return subResps.map((sr, i) => {
          if (sr.status === STATUS_OK) {
            return decodeItemResp(items[i]!.key, sr.payload);
          }
          throw decodeBinaryStatusError(
            items[i]!.key,
            sr.status,
            sr.payload,
            items[i]!.expectedVersion,
          );
        });
      } catch (err) {
        if (!(err instanceof NotBinaryServerError)) {
          throw err;
        }
      }
    }

    const out: KeyValue[] = [];
    for (const it of items) {
      out.push(await this.putInternal(it.key, it.value, it.expectedVersion, options));
    }
    return out;
  }

  /**
   * Removes `key` from Kairo via Raft consensus and returns its last known metadata.
   *
   * Throws `KeyNotFoundError` if the key does not exist.
   */
  async delete(key: string, options?: RequestOptions): Promise<KeyValue> {
    if (!key) {
      throw new BadRequestError('kairo: key cannot be empty');
    }

    const seqNum = this.nextWriteSeq();

    if (this.binaryTransport?.isAvailable()) {
      try {
        const res = await this.binaryTransport.do(
          OP_DELETE,
          encodeDeleteReq(key, this.clientId, seqNum),
          options,
        );
        if (res.status === STATUS_OK) {
          return decodeItemResp(key, res.payload);
        }
        throw decodeBinaryStatusError(key, res.status, res.payload);
      } catch (err) {
        if (!(err instanceof NotBinaryServerError)) {
          throw err;
        }
      }
    }

    const res = await this.transport.request(
      'POST',
      '/delete',
      JSON.stringify({ key }),
      options,
      {
        'X-Kairo-Client-Id': this.clientId,
        'X-Kairo-Seq-Num': seqNum.toString(),
      },
    );

    if (res.status === 200) {
      return mapKeyValue(JSON.parse(res.bodyText) as WireKeyValue);
    }
    if (res.status === 404) {
      throw new KeyNotFoundError(key);
    }
    if (res.status === 503) {
      if (res.bodyText.includes('no elected leader')) {
        throw new NoLeaderError();
      }
      throw new KairoError(extractErrorMessage(res.bodyText), { statusCode: 503 });
    }
    throw new KairoError(
      `kairo: delete failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
      { statusCode: res.status },
    );
  }

  /**
   * Executes an Optimistic Concurrency Control (OCC) read-modify-CAS loop on `key`.
   *
   * 1. Reads the latest `KeyValue` via linearizable `getOrNull` (`null` if absent).
   * 2. Calls `updateFn(current)`. Any error thrown by `updateFn` aborts immediately.
   * 3. Proposes an atomic `compareAndSwap` using `current?.version ?? 0`.
   * 4. On `VersionMismatchError`, sleeps with jittered backoff and retries up to `maxRetries` times.
   */
  async update(
    key: string,
    updateFn: (current: KeyValue | null) => string | Promise<string>,
    options?: UpdateOptions,
  ): Promise<KeyValue> {
    if (!key) {
      throw new BadRequestError('kairo: key cannot be empty');
    }

    const maxRetries =
      options?.maxRetries && options.maxRetries > 0 ? options.maxRetries : DEFAULT_MAX_OCC_RETRIES;
    const backoffMs =
      options?.backoffMs && options.backoffMs > 0 ? options.backoffMs : DEFAULT_OCC_BACKOFF_MS;

    for (let attempt = 0; attempt <= maxRetries; attempt++) {
      if (this.transport.isClosed()) {
        throw new ClientClosedError();
      }
      if (options?.signal?.aborted) {
        throw new KairoError('kairo: update aborted by caller', {
          code: 'ABORTED',
          cause: options.signal.reason,
        });
      }

      const current = await this.getOrNull(key, options);
      const nextValue = await updateFn(current);
      const expectedVersion = current?.version ?? 0;

      try {
        return await this.compareAndSwap(key, expectedVersion, nextValue, options);
      } catch (err) {
        if (err instanceof VersionMismatchError) {
          this.transport.stats.occRetries += 1;
          if (attempt < maxRetries) {
            const jitter = Math.floor(Math.random() * backoffMs);
            await sleepWithSignal(backoffMs + jitter, options?.signal);
            continue;
          }
          throw new MaxRetriesExceededError(maxRetries);
        }
        throw err;
      }
    }

    throw new MaxRetriesExceededError(maxRetries);
  }

  /**
   * Retrieves `key` and parses its string payload as JSON of type `T`.
   * Throws `KeyNotFoundError` if the key does not exist.
   */
  async getJson<T = unknown>(key: string, options?: GetOptions): Promise<JsonKeyValue<T>> {
    const kv = await this.get(key, options);
    try {
      return {
        key: kv.key,
        value: JSON.parse(kv.value) as T,
        version: kv.version,
        modRevision: kv.modRevision,
      };
    } catch (err) {
      throw new KairoError(`kairo: failed to parse JSON value for key "${key}"`, {
        cause: err,
      });
    }
  }

  /**
   * Serializes `value` with `JSON.stringify` and writes it to `key`.
   */
  async putJson<T>(key: string, value: T, options?: RequestOptions): Promise<JsonKeyValue<T>> {
    const serialized = JSON.stringify(value);
    const kv = await this.put(key, serialized, options);
    return {
      key: kv.key,
      value,
      version: kv.version,
      modRevision: kv.modRevision,
    };
  }

  /**
   * Executes an OCC read-modify-CAS loop on a JSON-encoded value of type `T`.
   */
  async updateJson<T>(
    key: string,
    updateFn: (current: JsonKeyValue<T> | null) => T | Promise<T>,
    options?: UpdateOptions,
  ): Promise<JsonKeyValue<T>> {
    let lastProduced: T | undefined;
    const kv = await this.update(
      key,
      async (current) => {
        let parsedCurrent: JsonKeyValue<T> | null = null;
        if (current !== null) {
          try {
            parsedCurrent = {
              key: current.key,
              value: JSON.parse(current.value) as T,
              version: current.version,
              modRevision: current.modRevision,
            };
          } catch (err) {
            throw new KairoError(`kairo: failed to parse JSON value for key "${key}"`, {
              cause: err,
            });
          }
        }
        lastProduced = await updateFn(parsedCurrent);
        return JSON.stringify(lastProduced);
      },
      options,
    );

    return {
      key: kv.key,
      value: lastProduced as T,
      version: kv.version,
      modRevision: kv.modRevision,
    };
  }

  /**
   * Subscribes to real-time mutations on `key` (or all keys matching `key` when
   * `{ prefix: true }` is passed) via Server-Sent Events (SSE).
   *
   * Returns a `WatchStream` implementing `AsyncIterable<WatchEvent>` and `AsyncDisposable`.
   */
  watch(key: string, options?: WatchOptions): WatchStream {
    if (this.transport.isClosed()) {
      throw new ClientClosedError();
    }
    return new WatchStream(this.transport, this, key, options, this.binaryTransport);
  }

  /**
   * Returns a snapshot of client-side resilience metrics, absorbed failures, and retries.
   */
  stats(): ClientStats {
    return this.transport.snapshotStats();
  }

  /**
   * Closes the client and cancels all active requests and streaming watches.
   */
  close(): void {
    this.binaryTransport?.close();
    this.transport.close();
  }

  [Symbol.dispose](): void {
    this.close();
  }

  private async putInternal(
    key: string,
    value: string,
    expectedVersion?: bigint | number,
    options?: PutOptions,
  ): Promise<KeyValue> {
    if (!key) {
      throw new BadRequestError('kairo: key cannot be empty');
    }

    const seqNum = this.nextWriteSeq();
    const hasTtlOrLease = Boolean(options?.ttlMs) || options?.leaseId !== undefined;

    if (this.binaryTransport?.isAvailable() && !hasTtlOrLease) {
      try {
        const res = await this.binaryTransport.do(
          OP_PUT,
          encodePutReq(key, value, expectedVersion, this.clientId, seqNum),
          options,
        );
        if (res.status === STATUS_OK) {
          return decodeItemResp(key, res.payload);
        }
        throw decodeBinaryStatusError(key, res.status, res.payload, expectedVersion);
      } catch (err) {
        if (!(err instanceof NotBinaryServerError)) {
          throw err;
        }
      }
    }

    const payload: Record<string, unknown> = { key, value };
    if (expectedVersion !== undefined) {
      payload.expected_version = Number(expectedVersion);
    }
    if (options?.ttlMs !== undefined && options.ttlMs > 0) {
      payload.ttl_ms = options.ttlMs;
    }
    if (options?.leaseId !== undefined) {
      payload.lease_id = Number(options.leaseId);
    }

    const res = await this.transport.request(
      'POST',
      '/put',
      JSON.stringify(payload),
      options,
      {
        'X-Kairo-Client-Id': this.clientId,
        'X-Kairo-Seq-Num': seqNum.toString(),
      },
    );

    if (res.status === 200) {
      return mapKeyValue(JSON.parse(res.bodyText) as WireKeyValue);
    }
    if (res.status === 409) {
      throw new VersionMismatchError(key, expectedVersion);
    }
    if (res.status === 507) {
      throw new MemoryLimitExceededError();
    }
    if (res.status === 503) {
      if (res.bodyText.includes('no elected leader')) {
        throw new NoLeaderError();
      }
      throw new KairoError(extractErrorMessage(res.bodyText), { statusCode: 503 });
    }
    throw new KairoError(
      `kairo: put failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
      { statusCode: res.status },
    );
  }

  /**
   * Starts a fluent atomic multi-key If / Then / Else transaction builder.
   */
  txn(): TxnBuilder {
    return new TxnBuilder(this);
  }

  /** @internal */
  async executeTxn(
    cmps: TxnCompare[],
    thenOps: TxnOp[],
    elseOps: TxnOp[],
    options?: RequestOptions,
  ): Promise<TxnResult> {
    const seqNum = this.nextWriteSeq();

    if (this.binaryTransport?.isAvailable()) {
      try {
        const res = await this.binaryTransport.do(
          OP_TXN,
          encodeTxnReq(cmps, thenOps, elseOps, this.clientId, seqNum),
          options,
        );
        if (res.status === STATUS_OK) {
          return decodeTxnResp(res.payload);
        }
        throw decodeBinaryStatusError('', res.status, res.payload);
      } catch (err) {
        if (!(err instanceof NotBinaryServerError)) {
          throw err;
        }
      }
    }

    const toWireOp = (o: TxnOp): Record<string, unknown> => {
      const m: Record<string, unknown> = { op: o.op, key: o.key };
      if (o.value !== undefined) m.value = o.value;
      if (o.expectedVersion !== undefined) m.expected_version = Number(o.expectedVersion);
      if (o.ttlMs !== undefined && o.ttlMs > 0) m.ttl_ms = o.ttlMs;
      if (o.leaseId !== undefined) m.lease_id = Number(o.leaseId);
      return m;
    };
    const toWireCmp = (c: TxnCompare): Record<string, unknown> => {
      const m: Record<string, unknown> = { key: c.key, target: c.target, op: c.op };
      if (c.version !== undefined) m.version = Number(c.version);
      if (c.modRevision !== undefined) m.mod_revision = Number(c.modRevision);
      if (c.value !== undefined) m.value = c.value;
      if (c.exists !== undefined) m.exists = c.exists;
      if (c.leaseId !== undefined) m.lease_id = Number(c.leaseId);
      return m;
    };

    const res = await this.transport.request(
      'POST',
      '/txn',
      JSON.stringify({
        if: cmps.map(toWireCmp),
        then: thenOps.map(toWireOp),
        else: elseOps.map(toWireOp),
      }),
      options,
      {
        'X-Kairo-Client-Id': this.clientId,
        'X-Kairo-Seq-Num': seqNum.toString(),
      },
    );
    if (res.status === 200) {
      const raw = JSON.parse(res.bodyText) as {
        succeeded: boolean;
        revision: number;
        results: Array<{
          op: 'GET' | 'PUT' | 'DELETE';
          key: string;
          found: boolean;
          value?: string;
          version?: number;
          mod_revision?: number;
        }>;
      };
      return {
        succeeded: raw.succeeded,
        revision: BigInt(raw.revision ?? 0),
        results: (raw.results ?? []).map((r) => ({
          op: r.op,
          key: r.key,
          found: r.found,
          value: r.value,
          version: BigInt(r.version ?? 0),
          modRevision: BigInt(r.mod_revision ?? 0),
        })),
      };
    }
    if (res.status === 409) {
      throw new VersionMismatchError('txn');
    }
    if (res.status === 507) {
      throw new MemoryLimitExceededError();
    }
    throw new KairoError(
      `kairo: txn failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
      { statusCode: res.status },
    );
  }
}

/**
 * Fluent builder for atomic multi-key If / Then / Else transactions.
 */
export class TxnBuilder {
  private readonly cmps: TxnCompare[] = [];
  private readonly thenOps: TxnOp[] = [];
  private readonly elseOps: TxnOp[] = [];

  constructor(private readonly client: KairoClient) {}

  if(...predicates: TxnCompare[]): this {
    this.cmps.push(...predicates);
    return this;
  }

  then(...ops: TxnOp[]): this {
    this.thenOps.push(...ops);
    return this;
  }

  else(...ops: TxnOp[]): this {
    this.elseOps.push(...ops);
    return this;
  }

  commit(options?: RequestOptions): Promise<TxnResult> {
    return this.client.executeTxn(this.cmps, this.thenOps, this.elseOps, options);
  }
}
