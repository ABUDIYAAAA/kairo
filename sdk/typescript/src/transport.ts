import { type ResolvedConfig } from './config.js';
import {
  AuthenticationError,
  ClientClosedError,
  KairoError,
  NoHealthyEndpointsError,
  TimeoutError,
} from './errors.js';
import { EndpointPool } from './pool.js';
import { type ClientStats, type RequestOptions } from './types.js';

/** @internal */
export interface RawHttpResponse {
  status: number;
  bodyText: string;
  headers: Headers;
}

/** @internal */
export function extractErrorMessage(bodyText: string): string {
  const trimmed = bodyText.trim();
  if (!trimmed) {
    return 'empty error response';
  }
  try {
    const parsed = JSON.parse(trimmed) as { error?: unknown };
    if (typeof parsed.error === 'string' && parsed.error.length > 0) {
      return parsed.error;
    }
  } catch {
    // Non-JSON response body
  }
  return trimmed;
}

/**
 * Sleeps for `ms` milliseconds, rejecting early if `signal` is aborted.
 * @internal
 */
export function sleepWithSignal(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) {
    return Promise.reject(signal.reason ?? new KairoError('kairo: operation aborted', { code: 'ABORTED' }));
  }

  return new Promise<void>((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason ?? new KairoError('kairo: operation aborted', { code: 'ABORTED' }));
    };

    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);

    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

/**
 * Combines multiple optional AbortSignals and an optional timeout into a single
 * managed AbortController with cleanup.
 * @internal
 */
export function createCombinedSignal(
  signals: Array<AbortSignal | undefined>,
  timeoutMs?: number,
): { signal: AbortSignal; didTimeout: () => boolean; cleanup: () => void } {
  const controller = new AbortController();
  let timedOut = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const listeners: Array<{ sig: AbortSignal; fn: () => void }> = [];

  for (const sig of signals) {
    if (!sig) continue;
    if (sig.aborted) {
      controller.abort(sig.reason);
      return {
        signal: controller.signal,
        didTimeout: () => false,
        cleanup: () => {},
      };
    }
    const fn = () => {
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      controller.abort(sig.reason);
    };
    sig.addEventListener('abort', fn, { once: true });
    listeners.push({ sig, fn });
  }

  if (timeoutMs !== undefined && timeoutMs > 0) {
    timer = setTimeout(() => {
      timedOut = true;
      controller.abort(new TimeoutError(timeoutMs));
    }, timeoutMs);
  }

  const cleanup = () => {
    if (timer !== undefined) {
      clearTimeout(timer);
      timer = undefined;
    }
    for (const { sig, fn } of listeners) {
      sig.removeEventListener('abort', fn);
    }
  };

  return {
    signal: controller.signal,
    didTimeout: () => timedOut,
    cleanup,
  };
}

/**
 * Resilient HTTP transport handling endpoint rotation, retries, exponential
 * backoff, auth headers, timeouts, and observability stats.
 * @internal
 */
export class HttpTransport {
  readonly config: ResolvedConfig;
  readonly pool: EndpointPool;
  private readonly closeController = new AbortController();
  private closed = false;

  readonly stats: ClientStats = {
    totalOperations: 0,
    rawHttpAttempts: 0,
    retriedOperations: 0,
    absorbedFailures: 0,
    leaderElectionErrors: 0,
    networkDropErrors: 0,
    occRetries: 0,
    endpointsCooledDown: 0,
    finalFailures: 0,
  };

  constructor(config: ResolvedConfig) {
    this.config = config;
    this.pool = new EndpointPool(config.endpoints, config.endpointCooldownMs);
  }

  get closeSignal(): AbortSignal {
    return this.closeController.signal;
  }

  isClosed(): boolean {
    return this.closed;
  }

  close(): void {
    if (!this.closed) {
      this.closed = true;
      this.closeController.abort(new ClientClosedError());
    }
  }

  snapshotStats(): ClientStats {
    return { ...this.stats };
  }

  buildHeaders(extra?: Record<string, string>): Record<string, string> {
    const headers: Record<string, string> = {};
    if (this.config.protocol) {
      headers['X-Kairo-Protocol'] = this.config.protocol;
    }
    if (this.config.authHeader) {
      headers['Authorization'] = this.config.authHeader;
    }
    if (extra) {
      Object.assign(headers, extra);
    }
    return headers;
  }

  /**
   * Executes an HTTP request with automatic endpoint failover, circuit-breaking
   * cooldowns, and exponential backoff retries on network errors and 5xx responses.
   */
  async request(
    method: 'GET' | 'POST',
    path: string,
    body?: string,
    options?: RequestOptions,
    extraHeaders?: Record<string, string>,
  ): Promise<RawHttpResponse> {
    this.stats.totalOperations += 1;

    if (this.closed) {
      this.stats.finalFailures += 1;
      throw new ClientClosedError();
    }

    const timeoutMs = options?.timeoutMs ?? this.config.requestTimeoutMs;
    const attempts = Math.max(1, this.config.retryAttempts);
    const { signal, didTimeout, cleanup } = createCombinedSignal(
      [options?.signal, this.closeController.signal],
      timeoutMs,
    );

    let lastErr: unknown;

    try {
      for (let attempt = 0; attempt < attempts; attempt++) {
        this.stats.rawHttpAttempts += 1;

        if (this.closed) {
          this.stats.finalFailures += 1;
          throw new ClientClosedError();
        }
        if (signal.aborted) {
          this.stats.finalFailures += 1;
          throw this.normalizeAbortError(didTimeout(), timeoutMs, options?.signal);
        }

        const picked = this.pool.pick();
        if (!picked) {
          this.stats.finalFailures += 1;
          throw new NoHealthyEndpointsError();
        }

        const url = picked.url + path;
        const headers = this.buildHeaders({
          ...(body !== undefined ? { 'Content-Type': 'application/json' } : {}),
          ...(extraHeaders ?? {}),
        });

        let response: Response;
        try {
          response = await this.config.fetchImpl(url, {
            method,
            headers,
            body,
            signal,
          });
        } catch (err) {
          if (this.closed) {
            this.stats.finalFailures += 1;
            throw new ClientClosedError();
          }
          if (signal.aborted) {
            this.stats.finalFailures += 1;
            throw this.normalizeAbortError(didTimeout(), timeoutMs, options?.signal, err);
          }

          this.pool.markFailed(picked.index);
          this.stats.absorbedFailures += 1;
          this.stats.networkDropErrors += 1;
          this.stats.endpointsCooledDown += 1;
          lastErr = err;

          if (attempt + 1 < attempts) {
            await this.backoff(attempt, signal, didTimeout, timeoutMs, options?.signal);
          }
          continue;
        }

        let bodyText: string;
        try {
          bodyText = await response.text();
        } catch (err) {
          if (this.closed) {
            this.stats.finalFailures += 1;
            throw new ClientClosedError();
          }
          if (signal.aborted) {
            this.stats.finalFailures += 1;
            throw this.normalizeAbortError(didTimeout(), timeoutMs, options?.signal, err);
          }

          this.pool.markFailed(picked.index);
          this.stats.absorbedFailures += 1;
          this.stats.networkDropErrors += 1;
          this.stats.endpointsCooledDown += 1;
          lastErr = err;

          if (attempt + 1 < attempts) {
            await this.backoff(attempt, signal, didTimeout, timeoutMs, options?.signal);
          }
          continue;
        }

        if (response.status === 401) {
          this.stats.finalFailures += 1;
          throw new AuthenticationError(
            `kairo: authentication failed: ${extractErrorMessage(bodyText)}`,
          );
        }

        // HTTP 507 Insufficient Storage is a terminal cluster memory quota error — do not retry
        if (response.status === 507) {
          this.pool.markSuccess(picked.index);
          return { status: response.status, bodyText, headers: response.headers };
        }

        // Retry other 5xx errors across alternate cluster endpoints
        if (response.status >= 500) {
          this.pool.markFailed(picked.index);
          this.stats.absorbedFailures += 1;
          this.stats.endpointsCooledDown += 1;
          if (response.status === 503 || bodyText.includes('leader')) {
            this.stats.leaderElectionErrors += 1;
          } else {
            this.stats.networkDropErrors += 1;
          }
          lastErr = new KairoError(
            `kairo: server error (HTTP ${response.status}): ${extractErrorMessage(bodyText)}`,
            { statusCode: response.status },
          );

          if (attempt + 1 < attempts) {
            await this.backoff(attempt, signal, didTimeout, timeoutMs, options?.signal);
            continue;
          }

          this.stats.finalFailures += 1;
          return { status: response.status, bodyText, headers: response.headers };
        }

        this.pool.markSuccess(picked.index);
        if (attempt > 0) {
          this.stats.retriedOperations += 1;
        }
        return { status: response.status, bodyText, headers: response.headers };
      }

      this.stats.finalFailures += 1;
      const causeMsg = lastErr instanceof Error ? lastErr.message : String(lastErr);
      throw new KairoError(`kairo: all ${attempts} retry attempts failed: ${causeMsg}`, {
        code: 'NETWORK_ERROR',
        cause: lastErr,
      });
    } finally {
      cleanup();
    }
  }

  private async backoff(
    attempt: number,
    signal: AbortSignal,
    didTimeout: () => boolean,
    timeoutMs: number,
    callerSignal?: AbortSignal,
  ): Promise<void> {
    const delayMs = this.config.retryBackoffMs * (1 << attempt);
    try {
      await sleepWithSignal(delayMs, signal);
    } catch (err) {
      this.stats.finalFailures += 1;
      if (this.closed) {
        throw new ClientClosedError();
      }
      throw this.normalizeAbortError(didTimeout(), timeoutMs, callerSignal, err);
    }
  }

  private normalizeAbortError(
    timedOut: boolean,
    timeoutMs: number,
    callerSignal?: AbortSignal,
    cause?: unknown,
  ): Error {
    if (this.closed) {
      return new ClientClosedError();
    }
    if (timedOut) {
      return new TimeoutError(timeoutMs, cause);
    }
    if (callerSignal?.aborted) {
      return new KairoError('kairo: request aborted by caller', {
        code: 'ABORTED',
        cause: callerSignal.reason ?? cause,
      });
    }
    return new KairoError('kairo: request aborted', { code: 'ABORTED', cause });
  }
}
