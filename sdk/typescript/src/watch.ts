import {
  AuthenticationError,
  BadRequestError,
  CompactedError,
  KairoError,
  SlowConsumerError,
} from './errors.js';
import { parseSSE } from './sse.js';
import {
  createCombinedSignal,
  extractErrorMessage,
  type HttpTransport,
  sleepWithSignal,
} from './transport.js';
import {
  type KeyValue,
  mapWatchEvent,
  type RequestOptions,
  type WatchEvent,
  type WatchOptions,
  type WireWatchEvent,
} from './types.js';
import {
  type BinaryTransport,
  encodeWatchID,
  NotBinaryServerError,
  OP_UNWATCH,
} from './wire.js';

/** @internal */
export interface WatchResyncProvider {
  getOrNull(key: string, options?: RequestOptions): Promise<KeyValue | null>;
  prefixScan(prefix: string, options?: RequestOptions): Promise<KeyValue[]>;
}

/**
 * A real-time Server-Sent Events (SSE) watch stream over a Kairo key or prefix.
 *
 * Implements `AsyncIterable<WatchEvent>` and `AsyncDisposable` (`await using`),
 * and automatically reconnects across cluster nodes using `since_rev` to ensure
 * zero missed events across transient network drops or node failovers.
 */
export class WatchStream implements AsyncIterable<WatchEvent>, AsyncDisposable {
  private readonly transport: HttpTransport;
  private readonly binaryTransport: BinaryTransport | null;
  private readonly resyncProvider: WatchResyncProvider;
  private readonly key: string;
  private readonly options: WatchOptions;
  private readonly streamController = new AbortController();
  private closed = false;
  private started = false;

  /** @internal */
  constructor(
    transport: HttpTransport,
    resyncProvider: WatchResyncProvider,
    key: string,
    options: WatchOptions = {},
    binaryTransport: BinaryTransport | null = null,
  ) {
    if (!key) {
      throw new BadRequestError('kairo: watch key cannot be empty');
    }
    this.transport = transport;
    this.binaryTransport = binaryTransport;
    this.resyncProvider = resyncProvider;
    this.key = key;
    this.options = options;
  }

  /**
   * Stops the watch stream and aborts any active HTTP connection.
   */
  close(): void {
    if (!this.closed) {
      this.closed = true;
      this.streamController.abort();
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.close();
  }

  [Symbol.asyncIterator](): AsyncIterator<WatchEvent> {
    if (this.started) {
      throw new KairoError('kairo: WatchStream can only be iterated once');
    }
    this.started = true;
    return this.run();
  }

  private async *run(): AsyncGenerator<WatchEvent, void, undefined> {
    const { signal, cleanup } = createCombinedSignal([
      this.streamController.signal,
      this.options.signal,
      this.transport.closeSignal,
    ]);

    let lastSeenRev: bigint =
      this.options.sinceRevision !== undefined ? BigInt(this.options.sinceRevision) : 0n;

    try {
      // Prefer multiplexed KRP1 binary watch when available; fall back to HTTP SSE on NotBinaryServerError.
      if (this.binaryTransport?.isAvailable()) {
        let fallbackToHttp = false;
        while (!signal.aborted) {
          let opened: Awaited<ReturnType<BinaryTransport['openWatch']>>;
          try {
            opened = await this.binaryTransport.openWatch(this.key, this.options, lastSeenRev, signal);
          } catch (err) {
            if (signal.aborted) return;
            if (err instanceof NotBinaryServerError) {
              fallbackToHttp = true;
              break;
            }
            if (err instanceof CompactedError) {
              if (this.options.autoResync) {
                const resynced = await this.performResync(signal, lastSeenRev);
                lastSeenRev = resynced.lastSeenRev;
                for (const ev of resynced.events) {
                  if (signal.aborted) return;
                  yield ev;
                }
                continue;
              }
              throw err;
            }
            if (err instanceof AuthenticationError) {
              throw err;
            }
            await this.safeSleep(200, signal);
            continue;
          }

          const { conn, watchId, nextEvent } = opened;
          let termErr: Error | null = null;
          const onAbort = () => {
            conn.unregisterWatch(watchId);
            void conn.call(OP_UNWATCH, encodeWatchID(watchId), 500).catch(() => {});
          };
          signal.addEventListener('abort', onAbort, { once: true });

          try {
            while (!signal.aborted) {
              const ev = await nextEvent();
              if (ev === null || signal.aborted) {
                break;
              }
              if (ev.type === 'PROGRESS') {
                if (ev.modRevision > lastSeenRev) lastSeenRev = ev.modRevision;
                if (!this.options.progressNotify) continue;
              } else if (ev.type === 'ERROR') {
                const msg = (ev.value ?? '').toLowerCase();
                termErr = msg.includes('compacted')
                  ? new CompactedError()
                  : new SlowConsumerError();
                break;
              } else if (ev.modRevision > lastSeenRev) {
                lastSeenRev = ev.modRevision;
              }
              yield ev;
            }
          } finally {
            signal.removeEventListener('abort', onAbort);
            conn.unregisterWatch(watchId);
            if (!conn.isClosed()) {
              void conn.call(OP_UNWATCH, encodeWatchID(watchId), 500).catch(() => {});
            }
          }

          if (signal.aborted) return;
          if (termErr) {
            if (this.options.autoResync) {
              const resynced = await this.performResync(signal, lastSeenRev);
              lastSeenRev = resynced.lastSeenRev;
              for (const ev of resynced.events) {
                if (signal.aborted) return;
                yield ev;
              }
              continue;
            }
            throw termErr;
          }
          await this.safeSleep(100, signal);
        }
        if (!fallbackToHttp) {
          return;
        }
      }

      while (!signal.aborted) {
        const picked = this.transport.pool.pick();
        if (!picked) {
          await this.safeSleep(500, signal);
          continue;
        }

        const params = new URLSearchParams();
        params.set('key', this.key);
        if (this.options.prefix) {
          params.set('prefix', 'true');
        }
        if (this.options.progressNotify) {
          params.set('progress', 'true');
        }
        if (lastSeenRev > 0) {
          params.set('since_rev', String(lastSeenRev));
        }
        params.set('stream', 'true');

        const reqUrl = `${picked.url}/watch?${params.toString()}`;
        const headers = this.transport.buildHeaders({ Accept: 'text/event-stream' });

        let response: Response;
        try {
          response = await this.transport.config.fetchImpl(reqUrl, {
            method: 'GET',
            headers,
            signal,
          });
        } catch {
          if (signal.aborted) {
            return;
          }
          this.transport.pool.markFailed(picked.index);
          await this.safeSleep(200, signal);
          continue;
        }

        if (response.status === 401) {
          const text = await response.text().catch(() => '');
          throw new AuthenticationError(
            `kairo: authentication failed: ${extractErrorMessage(text)}`,
          );
        }

        if (response.status === 410) {
          await response.body?.cancel().catch(() => {});
          if (this.options.autoResync) {
            const resynced = await this.performResync(signal, lastSeenRev);
            lastSeenRev = resynced.lastSeenRev;
            for (const ev of resynced.events) {
              if (signal.aborted) return;
              yield ev;
            }
            continue;
          }
          throw new CompactedError();
        }

        if (response.status === 429) {
          this.transport.pool.markFailed(picked.index);
          await response.body?.cancel().catch(() => {});
          await this.safeSleep(200, signal);
          continue;
        }

        if (response.status !== 200 || !response.body) {
          this.transport.pool.markFailed(picked.index);
          await response.body?.cancel().catch(() => {});
          await this.safeSleep(300, signal);
          continue;
        }

        this.transport.pool.markSuccess(picked.index);

        let needsResync = false;
        try {
          for await (const msg of parseSSE(response.body, signal)) {
            if (signal.aborted) {
              return;
            }

            let wire: WireWatchEvent;
            try {
              wire = JSON.parse(msg.data) as WireWatchEvent;
            } catch (err) {
              throw new KairoError(`kairo: failed to parse watch event JSON: ${msg.data}`, {
                cause: err,
              });
            }

            const event = mapWatchEvent(wire);

            if (event.type === 'PROGRESS') {
              if (event.modRevision > lastSeenRev) {
                lastSeenRev = event.modRevision;
              }
              if (!this.options.progressNotify) {
                continue;
              }
              yield event;
              continue;
            }

            if (event.type === 'ERROR') {
              if (this.options.autoResync) {
                needsResync = true;
                break;
              }
              throw new SlowConsumerError();
            }

            if (event.modRevision > lastSeenRev) {
              lastSeenRev = event.modRevision;
            }
            yield event;
          }
        } catch (err) {
          if (signal.aborted) {
            return;
          }
          if (err instanceof KairoError) {
            throw err;
          }
          // Transient stream read error: fall through and reconnect with since_rev
          this.transport.pool.markFailed(picked.index);
        }

        if (signal.aborted) {
          return;
        }

        if (needsResync) {
          const resynced = await this.performResync(signal, lastSeenRev);
          lastSeenRev = resynced.lastSeenRev;
          for (const ev of resynced.events) {
            if (signal.aborted) return;
            yield ev;
          }
          continue;
        }

        // Stream closed cleanly or dropped by server: brief backoff and reconnect
        await this.safeSleep(100, signal);
      }
    } finally {
      this.close();
      cleanup();
    }
  }

  private async performResync(
    signal: AbortSignal,
    currentRev: bigint,
  ): Promise<{ events: WatchEvent[]; lastSeenRev: bigint }> {
    let lastSeenRev = currentRev;
    const events: WatchEvent[] = [];

    if (this.options.prefix) {
      const kvs = await this.resyncProvider.prefixScan(this.key, { signal });
      for (const kv of kvs) {
        if (kv.modRevision > lastSeenRev) {
          lastSeenRev = kv.modRevision;
        }
        events.push({
          type: 'SYNC',
          key: kv.key,
          value: kv.value,
          version: kv.version,
          modRevision: kv.modRevision,
        });
      }
      return { events, lastSeenRev };
    }

    const kv = await this.resyncProvider.getOrNull(this.key, { signal });
    if (kv) {
      if (kv.modRevision > lastSeenRev) {
        lastSeenRev = kv.modRevision;
      }
      events.push({
        type: 'SYNC',
        key: kv.key,
        value: kv.value,
        version: kv.version,
        modRevision: kv.modRevision,
      });
    }
    return { events, lastSeenRev };
  }

  private async safeSleep(ms: number, signal: AbortSignal): Promise<void> {
    try {
      await sleepWithSignal(ms, signal);
    } catch {
      // Aborted — loop will exit cleanly
    }
  }
}
