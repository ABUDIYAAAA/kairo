import { BadRequestError } from './errors.js';

export const DEFAULT_PROXY_PORT = '8999';
export const DEFAULT_PROTOCOL = 'kairo/1.0';
export const DEFAULT_USERNAME = 'kairo';
export const DEFAULT_PASSWORD = 'kairo-secret';
export const DEFAULT_REQUEST_TIMEOUT_MS = 5_000;
export const DEFAULT_RETRY_ATTEMPTS = 3;
export const DEFAULT_RETRY_BACKOFF_MS = 50;
export const DEFAULT_ENDPOINT_COOLDOWN_MS = 500;
export const DEFAULT_MAX_OCC_RETRIES = 10;
export const DEFAULT_OCC_BACKOFF_MS = 10;

/**
 * Configuration options for creating a `KairoClient`.
 */
export interface KairoConfig {
  /**
   * One or more Kairo node HTTP base URLs or Smart Proxy endpoints.
   * Supports `http://`, `https://`, `kairo://`, and `kairos://` schemes,
   * optional embedded credentials (`kairo://user:pass@host:8999`), and
   * defaults to port `8999` if omitted.
   */
  endpoints: string[];

  /** Username for HTTP Basic Authentication. Defaults to `"kairo"` when both username and password are omitted. */
  username?: string;

  /** Password for HTTP Basic Authentication. Defaults to `"kairo-secret"` when both username and password are omitted. */
  password?: string;

  /** Protocol identifier sent via `X-Kairo-Protocol`. Default: `"kairo/1.0"`. */
  protocol?: string;

  /** Default request timeout in milliseconds when no per-call timeout is specified. Default: `5000`. */
  requestTimeoutMs?: number;

  /** Maximum number of attempts across cluster endpoints on network or 5xx errors. Default: `3`. */
  retryAttempts?: number;

  /** Base exponential backoff delay in milliseconds between retries. Default: `50`. */
  retryBackoffMs?: number;

  /** Cooldown duration in milliseconds before retrying a failed endpoint. Default: `500`. */
  endpointCooldownMs?: number;

  /** Optional custom `fetch` implementation (defaults to `globalThis.fetch`). */
  fetch?: typeof globalThis.fetch;

  /**
   * Disable the default KRP1 multiplexed binary TCP protocol and force HTTP/1.1 JSON transport.
   * Automatically enabled when a custom `fetch` implementation is provided.
   */
  forceHttp?: boolean;

  /** Optional TLS 1.3 / mTLS options for Node.js `kairos://` / `https://` KRP1 connections. */
  tls?: {
    ca?: string;
    cert?: string;
    key?: string;
    rejectUnauthorized?: boolean;
  };
}

/** @internal */
export interface ResolvedConfig {
  endpoints: string[];
  username: string;
  password: string;
  authHeader: string | null;
  protocol: string;
  requestTimeoutMs: number;
  retryAttempts: number;
  retryBackoffMs: number;
  endpointCooldownMs: number;
  fetchImpl: typeof globalThis.fetch;
  forceHttp: boolean;
  tls?: KairoConfig['tls'];
}

const BASE64_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';

/**
 * Pure-JS UTF-8-safe Base64 encoder that works identically in Node, Bun, Deno,
 * Cloudflare Workers, and browsers without importing Node's `Buffer`.
 * @internal
 */
export function encodeBase64Utf8(input: string): string {
  const bytes = new TextEncoder().encode(input);
  let out = '';
  for (let i = 0; i < bytes.length; i += 3) {
    const b0 = bytes[i]!;
    const b1 = bytes[i + 1];
    const b2 = bytes[i + 2];

    const triplet = (b0 << 16) | ((b1 ?? 0) << 8) | (b2 ?? 0);
    out += BASE64_ALPHABET[(triplet >> 18) & 0x3f];
    out += BASE64_ALPHABET[(triplet >> 12) & 0x3f];
    out += b1 !== undefined ? BASE64_ALPHABET[(triplet >> 6) & 0x3f] : '=';
    out += b2 !== undefined ? BASE64_ALPHABET[triplet & 0x3f] : '=';
  }
  return out;
}

/**
 * Normalizes and validates user-provided `KairoConfig`, extracting embedded
 * credentials from `kairo://` / `kairos://` / `http://` / `https://` URIs.
 * @internal
 */
export function resolveConfig(config: KairoConfig): ResolvedConfig {
  if (!config || !Array.isArray(config.endpoints) || config.endpoints.length === 0) {
    throw new BadRequestError('kairo: at least one endpoint URL must be provided in config');
  }

  let username = config.username ?? '';
  let password = config.password ?? '';
  const normalizedEndpoints: string[] = [];

  for (const rawInput of config.endpoints) {
    const trimmed = rawInput.trim();
    if (!trimmed) {
      throw new BadRequestError('kairo: empty endpoint URL provided');
    }

    let scheme: 'http' | 'https' = 'http';
    let urlInput = trimmed;

    if (trimmed.startsWith('kairos://')) {
      scheme = 'https';
      urlInput = 'https://' + trimmed.slice('kairos://'.length);
    } else if (trimmed.startsWith('https://')) {
      scheme = 'https';
      urlInput = trimmed;
    } else if (trimmed.startsWith('kairo://')) {
      scheme = 'http';
      urlInput = 'http://' + trimmed.slice('kairo://'.length);
    } else if (trimmed.startsWith('http://')) {
      scheme = 'http';
      urlInput = trimmed;
    } else {
      urlInput = 'http://' + trimmed;
    }

    let parsed: URL;
    try {
      parsed = new URL(urlInput);
    } catch {
      throw new BadRequestError(`kairo: invalid endpoint URL: ${rawInput}`);
    }

    if (parsed.username || parsed.password) {
      if (!username && parsed.username) {
        username = decodeURIComponent(parsed.username);
      }
      if (!password && parsed.password) {
        password = decodeURIComponent(parsed.password);
      }
      parsed.username = '';
      parsed.password = '';
    }

    if (!parsed.port && parsed.hostname) {
      parsed.port = DEFAULT_PROXY_PORT;
    }

    parsed.protocol = `${scheme}:`;
    const normalized = parsed.toString().replace(/\/+$/, '');
    normalizedEndpoints.push(normalized);
  }

  if (username === '' && password === '') {
    username = DEFAULT_USERNAME;
    password = DEFAULT_PASSWORD;
  }

  const fetchImpl = config.fetch ?? globalThis.fetch;
  if (typeof fetchImpl !== 'function') {
    throw new BadRequestError(
      'kairo: global fetch is not available in this runtime; provide config.fetch',
    );
  }

  const authHeader =
    username !== '' || password !== ''
      ? `Basic ${encodeBase64Utf8(`${username}:${password}`)}`
      : null;

  return {
    endpoints: normalizedEndpoints,
    username,
    password,
    authHeader,
    protocol: config.protocol && config.protocol.length > 0 ? config.protocol : DEFAULT_PROTOCOL,
    requestTimeoutMs:
      config.requestTimeoutMs && config.requestTimeoutMs > 0
        ? config.requestTimeoutMs
        : DEFAULT_REQUEST_TIMEOUT_MS,
    retryAttempts:
      config.retryAttempts && config.retryAttempts > 0
        ? config.retryAttempts
        : DEFAULT_RETRY_ATTEMPTS,
    retryBackoffMs:
      config.retryBackoffMs && config.retryBackoffMs > 0
        ? config.retryBackoffMs
        : DEFAULT_RETRY_BACKOFF_MS,
    endpointCooldownMs:
      config.endpointCooldownMs && config.endpointCooldownMs > 0
        ? config.endpointCooldownMs
        : DEFAULT_ENDPOINT_COOLDOWN_MS,
    fetchImpl,
    forceHttp: Boolean(config.forceHttp || config.fetch !== undefined),
    tls: config.tls,
  };
}
