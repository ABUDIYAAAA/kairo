import {
  AuthenticationError,
  BadRequestError,
  ConflictError,
  KairoError,
  KeyNotFoundError,
  NoLeaderError,
} from './errors.js';
import { parseSSE } from './sse.js';
import {
  createCombinedSignal,
  extractErrorMessage,
  type HttpTransport,
  sleepWithSignal,
} from './transport.js';
import {
  type ClusterEvent,
  type ClusterEventsOptions,
  type HealthResponse,
  mapClusterEvent,
  mapMemberChangeResponse,
  mapMembersResponse,
  mapStatusResponse,
  type MemberChangeResponse,
  type MembersResponse,
  type RequestOptions,
  type SnapshotResponse,
  type StatusResponse,
  type WireClusterEvent,
  type WireMemberChangeResponse,
  type WireMembersResponse,
  type WireStatusResponse,
} from './types.js';

/**
 * Real-time SSE stream of cluster topology, leader election, and peer health
 * events from `GET /cluster/events`.
 *
 * Implements `AsyncIterable<ClusterEvent>` and `AsyncDisposable` (`await using`).
 */
export class ClusterEventStream implements AsyncIterable<ClusterEvent>, AsyncDisposable {
  private readonly transport: HttpTransport;
  private readonly options: ClusterEventsOptions;
  private readonly streamController = new AbortController();
  private closed = false;
  private started = false;

  /** @internal */
  constructor(transport: HttpTransport, options: ClusterEventsOptions = {}) {
    this.transport = transport;
    this.options = options;
  }

  /**
   * Stops the cluster event stream and aborts any active HTTP connection.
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

  [Symbol.asyncIterator](): AsyncIterator<ClusterEvent> {
    if (this.started) {
      throw new KairoError('kairo: ClusterEventStream can only be iterated once');
    }
    this.started = true;
    return this.run();
  }

  private async *run(): AsyncGenerator<ClusterEvent, void, undefined> {
    const { signal, cleanup } = createCombinedSignal([
      this.streamController.signal,
      this.options.signal,
      this.transport.closeSignal,
    ]);

    try {
      while (!signal.aborted) {
        const picked = this.transport.pool.pick();
        if (!picked) {
          await this.safeSleep(500, signal);
          continue;
        }

        const reqUrl = `${picked.url}/cluster/events`;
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

        if (response.status !== 200 || !response.body) {
          this.transport.pool.markFailed(picked.index);
          await response.body?.cancel().catch(() => {});
          await this.safeSleep(300, signal);
          continue;
        }

        this.transport.pool.markSuccess(picked.index);

        try {
          for await (const msg of parseSSE(response.body, signal)) {
            if (signal.aborted) {
              return;
            }
            let wire: WireClusterEvent;
            try {
              wire = JSON.parse(msg.data) as WireClusterEvent;
            } catch (err) {
              throw new KairoError(`kairo: failed to parse cluster event JSON: ${msg.data}`, {
                cause: err,
              });
            }
            yield mapClusterEvent(wire);
          }
        } catch (err) {
          if (signal.aborted) {
            return;
          }
          if (err instanceof KairoError) {
            throw err;
          }
          this.transport.pool.markFailed(picked.index);
        }

        if (signal.aborted) {
          return;
        }

        await this.safeSleep(100, signal);
      }
    } finally {
      this.close();
      cleanup();
    }
  }

  private async safeSleep(ms: number, signal: AbortSignal): Promise<void> {
    try {
      await sleepWithSignal(ms, signal);
    } catch {
      // Aborted
    }
  }
}

/**
 * Cluster observability, health, snapshot, and dynamic membership administration
 * API exposed on `client.cluster`.
 */
export class ClusterClient {
  private readonly transport: HttpTransport;

  /** @internal */
  constructor(transport: HttpTransport) {
    this.transport = transport;
  }

  /**
   * Liveness probe (`GET /healthz`).
   */
  async healthz(options?: RequestOptions): Promise<HealthResponse> {
    const res = await this.transport.request('GET', '/healthz', undefined, options);
    if (res.status !== 200) {
      throw new KairoError(
        `kairo: healthz failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
        { statusCode: res.status },
      );
    }
    return JSON.parse(res.bodyText) as HealthResponse;
  }

  /**
   * Kubernetes liveness probe (`GET /livez`).
   */
  async livez(options?: RequestOptions): Promise<HealthResponse> {
    const res = await this.transport.request('GET', '/livez', undefined, options);
    if (res.status !== 200) {
      throw new KairoError(
        `kairo: livez failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
        { statusCode: res.status },
      );
    }
    return JSON.parse(res.bodyText) as HealthResponse;
  }

  /**
   * Returns current Raft role, term, leader ID, topology revision, peer health,
   * and memory usage (`GET /status`).
   */
  async status(options?: RequestOptions): Promise<StatusResponse> {
    const res = await this.transport.request('GET', '/status', undefined, options);
    if (res.status !== 200) {
      throw new KairoError(
        `kairo: status failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
        { statusCode: res.status },
      );
    }
    return mapStatusResponse(JSON.parse(res.bodyText) as WireStatusResponse);
  }

  /**
   * Returns current active leader, voters, learners, and peer addresses (`GET /members`).
   */
  async members(options?: RequestOptions): Promise<MembersResponse> {
    const res = await this.transport.request('GET', '/members', undefined, options);
    if (res.status !== 200) {
      throw new KairoError(
        `kairo: members failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
        { statusCode: res.status },
      );
    }
    return mapMembersResponse(JSON.parse(res.bodyText) as WireMembersResponse);
  }

  /**
   * Adds a non-voting learner node to the cluster (`POST /member/add`).
   */
  async addMember(
    id: number,
    addr: string,
    options?: RequestOptions,
  ): Promise<MemberChangeResponse> {
    if (!Number.isInteger(id) || id <= 0) {
      throw new BadRequestError('kairo: member id must be a positive integer');
    }
    if (!addr || !addr.trim()) {
      throw new BadRequestError('kairo: member addr cannot be empty');
    }

    const res = await this.transport.request(
      'POST',
      '/member/add',
      JSON.stringify({ id, addr }),
      options,
    );
    return this.handleMemberChangeResponse('addMember', res.status, res.bodyText);
  }

  /**
   * Promotes a caught-up learner node to a voting member (`POST /member/promote`).
   */
  async promoteMember(id: number, options?: RequestOptions): Promise<MemberChangeResponse> {
    if (!Number.isInteger(id) || id <= 0) {
      throw new BadRequestError('kairo: member id must be a positive integer');
    }

    const res = await this.transport.request(
      'POST',
      '/member/promote',
      JSON.stringify({ id }),
      options,
    );
    return this.handleMemberChangeResponse('promoteMember', res.status, res.bodyText);
  }

  /**
   * Removes a node from the cluster (`POST /member/remove`).
   */
  async removeMember(id: number, options?: RequestOptions): Promise<MemberChangeResponse> {
    if (!Number.isInteger(id) || id <= 0) {
      throw new BadRequestError('kairo: member id must be a positive integer');
    }

    const res = await this.transport.request(
      'POST',
      '/member/remove',
      JSON.stringify({ id }),
      options,
    );
    return this.handleMemberChangeResponse('removeMember', res.status, res.bodyText);
  }

  /**
   * Triggers a manual state machine snapshot and Raft log compaction (`POST /snapshot`).
   */
  async snapshot(options?: RequestOptions): Promise<SnapshotResponse> {
    const res = await this.transport.request('POST', '/snapshot', undefined, options);
    if (res.status !== 200) {
      throw new KairoError(
        `kairo: snapshot failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
        { statusCode: res.status },
      );
    }
    return JSON.parse(res.bodyText) as SnapshotResponse;
  }

  /**
   * Subscribes to real-time cluster topology and membership events (`GET /cluster/events`).
  /**
   * Initiates a graceful Raft §3.10 leadership transfer (`POST /cluster/transfer-leader`).
   */
  async transferLeader(targetId = 0, options?: RequestOptions): Promise<void> {
    const res = await this.transport.request(
      'POST',
      '/cluster/transfer-leader',
      JSON.stringify({ target_id: targetId }),
      options,
    );
    if (res.status !== 200) {
      throw new KairoError(
        `kairo: transferLeader failed with status ${res.status}: ${extractErrorMessage(res.bodyText)}`,
        { statusCode: res.status },
      );
    }
  }

  /**
   * Subscribes to real-time cluster topology events (`GET /cluster/events`).
   */
  events(options?: ClusterEventsOptions): ClusterEventStream {
    return new ClusterEventStream(this.transport, options);
  }

  private handleMemberChangeResponse(
    op: string,
    status: number,
    bodyText: string,
  ): MemberChangeResponse {
    if (status === 200) {
      return mapMemberChangeResponse(JSON.parse(bodyText) as WireMemberChangeResponse);
    }
    const msg = extractErrorMessage(bodyText);
    if (status === 400) {
      throw new BadRequestError(`kairo: ${op}: ${msg}`);
    }
    if (status === 404) {
      throw new KeyNotFoundError(undefined, `kairo: ${op}: ${msg}`);
    }
    if (status === 409) {
      throw new ConflictError(`kairo: ${op}: ${msg}`);
    }
    if (status === 503) {
      throw new NoLeaderError(`kairo: ${op}: ${msg}`);
    }
    throw new KairoError(`kairo: ${op} failed with status ${status}: ${msg}`, {
      statusCode: status,
    });
  }
}
