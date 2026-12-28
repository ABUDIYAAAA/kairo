export type KairoErrorCode =
  | 'KAIRO_ERROR'
  | 'KEY_NOT_FOUND'
  | 'VERSION_MISMATCH'
  | 'COMPACTED'
  | 'SLOW_CONSUMER'
  | 'MAX_WATCHERS_LIMIT'
  | 'NO_LEADER'
  | 'NO_HEALTHY_ENDPOINTS'
  | 'CLIENT_CLOSED'
  | 'MAX_RETRIES_EXCEEDED'
  | 'MEMORY_LIMIT_EXCEEDED'
  | 'AUTHENTICATION_FAILED'
  | 'CONFLICT'
  | 'BAD_REQUEST'
  | 'TIMEOUT'
  | 'ABORTED'
  | 'NETWORK_ERROR';

export interface KairoErrorOptions {
  code?: KairoErrorCode;
  statusCode?: number;
  cause?: unknown;
}

/**
 * Base error class for all errors thrown by `@abudiyaaaa/kairo-js`.
 */
export class KairoError extends Error {
  readonly code: KairoErrorCode;
  readonly statusCode?: number;

  constructor(message: string, options: KairoErrorOptions = {}) {
    super(message, options.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = new.target.name;
    this.code = options.code ?? 'KAIRO_ERROR';
    this.statusCode = options.statusCode;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

/**
 * Thrown when a requested key does not exist in Kairo (HTTP 404).
 */
export class KeyNotFoundError extends KairoError {
  readonly key?: string;

  constructor(key?: string, message?: string) {
    super(message ?? (key ? `kairo: key not found: ${key}` : 'kairo: key not found'), {
      code: 'KEY_NOT_FOUND',
      statusCode: 404,
    });
    this.key = key;
  }
}

/**
 * Thrown when an atomic Compare-And-Swap (`compareAndSwap`) fails because the key's
 * current version does not match `expectedVersion` (HTTP 409).
 */
export class VersionMismatchError extends KairoError {
  readonly key?: string;
  readonly expectedVersion?: bigint | number;

  constructor(key?: string, expectedVersion?: bigint | number, message?: string) {
    super(message ?? 'kairo: version mismatch', {
      code: 'VERSION_MISMATCH',
      statusCode: 409,
    });
    this.key = key;
    this.expectedVersion = expectedVersion;
  }
}

/**
 * Thrown when a watch stream's requested `sinceRevision` has been pruned by Raft
 * snapshotting and log compaction (HTTP 410).
 */
export class CompactedError extends KairoError {
  constructor(message = 'kairo: requested revision has been compacted') {
    super(message, { code: 'COMPACTED', statusCode: 410 });
  }
}

/**
 * Thrown when a watch consumer falls behind and is evicted by the server due to
 * watcher buffer overflow.
 */
export class SlowConsumerError extends KairoError {
  constructor(message = 'kairo: watcher buffer overflow: slow consumer evicted') {
    super(message, { code: 'SLOW_CONSUMER' });
  }
}

/**
 * Thrown when the target node has reached its maximum active watchers limit (HTTP 429).
 */
export class MaxWatchersLimitError extends KairoError {
  constructor(message = 'kairo: maximum active watchers limit reached') {
    super(message, { code: 'MAX_WATCHERS_LIMIT', statusCode: 429 });
  }
}

/**
 * Thrown when the Kairo cluster currently has no elected Raft leader (HTTP 503).
 */
export class NoLeaderError extends KairoError {
  constructor(message = 'kairo: cluster has no elected leader') {
    super(message, { code: 'NO_LEADER', statusCode: 503 });
  }
}

/**
 * Thrown when no healthy endpoints are available to serve a request.
 */
export class NoHealthyEndpointsError extends KairoError {
  constructor(message = 'kairo: no healthy endpoints available') {
    super(message, { code: 'NO_HEALTHY_ENDPOINTS' });
  }
}

/**
 * Thrown when an operation is invoked on a `KairoClient` that has already been closed.
 */
export class ClientClosedError extends KairoError {
  constructor(message = 'kairo: client is closed') {
    super(message, { code: 'CLIENT_CLOSED' });
  }
}

/**
 * Thrown when an optimistic concurrency control (`update` / `updateJson`) loop
 * exhausts its maximum retry budget due to sustained write contention.
 */
export class MaxRetriesExceededError extends KairoError {
  readonly maxRetries: number;

  constructor(maxRetries: number, message?: string) {
    super(message ?? `kairo: max OCC retries (${maxRetries}) exceeded`, {
      code: 'MAX_RETRIES_EXCEEDED',
    });
    this.maxRetries = maxRetries;
  }
}

/**
 * Thrown when a write mutation is rejected because the cluster reached its configured
 * memory quota limit (HTTP 507).
 */
export class MemoryLimitExceededError extends KairoError {
  constructor(message = 'kairo: memory limit exceeded: quota exhausted') {
    super(message, { code: 'MEMORY_LIMIT_EXCEEDED', statusCode: 507 });
  }
}

/**
 * Thrown when HTTP Basic Authentication credentials are missing or invalid (HTTP 401).
 */
export class AuthenticationError extends KairoError {
  constructor(message = 'kairo: authentication failed') {
    super(message, { code: 'AUTHENTICATION_FAILED', statusCode: 401 });
  }
}

/**
 * Thrown on HTTP 409 Conflict for non-CAS operations (e.g., pending cluster membership change).
 */
export class ConflictError extends KairoError {
  constructor(message = 'kairo: conflict') {
    super(message, { code: 'CONFLICT', statusCode: 409 });
  }
}

/**
 * Thrown on HTTP 400 Bad Request or invalid client arguments.
 */
export class BadRequestError extends KairoError {
  constructor(message: string) {
    super(message, { code: 'BAD_REQUEST', statusCode: 400 });
  }
}

/**
 * Thrown when a request exceeds its configured timeout.
 */
export class TimeoutError extends KairoError {
  constructor(timeoutMs: number, cause?: unknown) {
    super(`kairo: request timed out after ${timeoutMs}ms`, {
      code: 'TIMEOUT',
      cause,
    });
  }
}
