import { DEFAULT_ENDPOINT_COOLDOWN_MS } from './config.js';

interface EndpointEntry {
  url: string;
  unhealthyUntilMs: number;
}

/**
 * Manages endpoint rotation, fair round-robin load balancing, and temporary
 * failure cooldowns across Kairo cluster nodes.
 * @internal
 */
export class EndpointPool {
  private readonly endpoints: EndpointEntry[];
  private readonly cooldownMs: number;
  private rrIndex = 0;

  constructor(endpoints: string[], cooldownMs = DEFAULT_ENDPOINT_COOLDOWN_MS) {
    this.endpoints = endpoints.map((url) => ({
      url,
      unhealthyUntilMs: 0,
    }));
    this.cooldownMs = cooldownMs;
  }

  /**
   * Picks the next healthy endpoint URL via round-robin rotation.
   * If all endpoints are currently in cooldown, falls back to the next
   * round-robin endpoint to allow recovery.
   */
  pick(): { url: string; index: number } | null {
    const n = this.endpoints.length;
    if (n === 0) {
      return null;
    }

    const start = this.rrIndex % n;
    this.rrIndex = (this.rrIndex + 1) % Number.MAX_SAFE_INTEGER;
    const now = Date.now();

    for (let i = 0; i < n; i++) {
      const idx = (start + i) % n;
      const entry = this.endpoints[idx]!;
      if (now >= entry.unhealthyUntilMs) {
        return { url: entry.url, index: idx };
      }
    }

    // All endpoints in cooldown: fall back to round-robin to allow recovery
    return { url: this.endpoints[start]!.url, index: start };
  }

  /**
   * Marks the endpoint at `index` as temporarily unhealthy for `cooldownMs`.
   */
  markFailed(index: number): void {
    const entry = this.endpoints[index];
    if (entry) {
      entry.unhealthyUntilMs = Date.now() + this.cooldownMs;
    }
  }

  /**
   * Clears any active failure cooldown on the endpoint at `index`.
   */
  markSuccess(index: number): void {
    const entry = this.endpoints[index];
    if (entry) {
      entry.unhealthyUntilMs = 0;
    }
  }

  /**
   * Returns all currently healthy endpoint URLs, or all URLs if none are healthy.
   */
  allHealthy(): string[] {
    const now = Date.now();
    const healthy = this.endpoints
      .filter((ep) => now >= ep.unhealthyUntilMs)
      .map((ep) => ep.url);

    return healthy.length > 0 ? healthy : this.endpoints.map((ep) => ep.url);
  }
}
