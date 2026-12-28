/**
 * A versioned key-value record stored in Kairo.
 */
export interface KeyValue {
  /** Unique key identifier. */
  key: string;
  /** String payload associated with the key. */
  value: string;
  /** Per-key mutation counter (lossless 64-bit unsigned integer). */
  version: bigint;
  /** Global monotonic Raft state machine revision at the time of modification (lossless 64-bit). */
  modRevision: bigint;
}

/**
 * A versioned key-value record whose value has been parsed as JSON of type `T`.
 */
export interface JsonKeyValue<T> {
  key: string;
  value: T;
  version: bigint;
  modRevision: bigint;
}

/**
 * Mutation or control event type delivered by a Watch stream.
 */
export type WatchEventType = 'PUT' | 'DELETE' | 'PROGRESS' | 'SYNC' | 'ERROR';

/**
 * A single real-time notification delivered by a Watch stream.
 */
export interface WatchEvent {
  type: WatchEventType;
  key: string;
  value?: string;
  prevValue?: string;
  version: bigint;
  modRevision: bigint;
}

/**
 * Cluster topology event type delivered by `/cluster/events`.
 */
export type ClusterEventType = 'init' | 'leader_change' | 'peer_state' | 'conf_change';

/**
 * A real-time cluster topology or leadership change event.
 */
export interface ClusterEvent {
  type: ClusterEventType;
  leaderId?: number;
  term: number;
  confRev: number;
  peers?: Record<string, string>;
}

/**
 * Raft role of a Kairo node.
 */
export type NodeRole = 'Follower' | 'Candidate' | 'Leader' | 'Learner';

/**
 * Memory eviction policy configured on a Kairo node.
 */
export type EvictionPolicy = 'reject' | 'lru';

/**
 * Response from `GET /healthz` and `GET /livez`.
 */
export interface HealthResponse {
  status: string;
}

/**
 * Response from `POST /snapshot`.
 */
export interface SnapshotResponse {
  status: string;
}

/**
 * Response from `GET /status`.
 */
export interface StatusResponse {
  nodeId: number;
  role: NodeRole;
  term: number;
  leaderId: number;
  confRev: number;
  peerHealth: Record<string, boolean>;
  memoryUsedBytes: number;
  memoryMaxBytes: number;
  evictionPolicy: EvictionPolicy;
}

/**
 * Response from `GET /members`.
 */
export interface MembersResponse {
  leaderId: number;
  term: number;
  confRev: number;
  voters: number[];
  learners: number[];
  peers: Record<string, string>;
  peerHealth: Record<string, boolean>;
  memoryUsedBytes?: number;
  memoryMaxBytes?: number;
  evictionPolicy?: EvictionPolicy;
}

/**
 * Raft configuration state returned by membership change operations.
 */
export interface ConfState {
  voters: number[];
  learners: number[];
}

/**
 * Response from `POST /member/add`, `POST /member/promote`, and `POST /member/remove`.
 */
export interface MemberChangeResponse {
  status: string;
  nodeId: number;
  confState?: ConfState;
}

/**
 * Client-side resilience metrics, absorbed failures, and retry counters.
 */
export interface ClientStats {
  totalOperations: number;
  rawHttpAttempts: number;
  retriedOperations: number;
  absorbedFailures: number;
  leaderElectionErrors: number;
  networkDropErrors: number;
  occRetries: number;
  endpointsCooledDown: number;
  finalFailures: number;
}

/**
 * Common per-request options supported by all Kairo client operations.
 */
export interface RequestOptions {
  /** Optional AbortSignal to cancel the request. */
  signal?: AbortSignal;
  /** Override the client's default `requestTimeoutMs` for this call. */
  timeoutMs?: number;
}

/**
 * Options for `get()`, `getOrNull()`, and `getJson()`.
 */
export interface GetOptions extends RequestOptions {
  /**
   * When `true`, bypasses Raft ReadIndex consensus and reads directly from local
   * node memory for sub-millisecond eventual-consistency reads. Default: `false`.
   */
  stale?: boolean;
}

/**
 * Options for `put()` supporting standalone per-key TTL and distributed leases.
 */
export interface PutOptions extends RequestOptions {
  /** Optional standalone key expiration duration in milliseconds. */
  ttlMs?: number;
  /** Optional distributed lease ID to attach to this key. */
  leaseId?: bigint | number;
}

/**
 * Metadata describing an active distributed lease.
 */
export interface LeaseInfo {
  leaseId: bigint;
  ttlMs: number;
  expiresAt: bigint;
}

/**
 * A versioned key-value record with a lossless raw binary `Uint8Array` value.
 */
export interface BinaryKeyValue {
  key: string;
  value: Uint8Array;
  version: bigint;
  modRevision: bigint;
}

/**
 * Options for sorted half-open `[startKey, endKey)` `range()` queries.
 */
export interface RangeOptions extends RequestOptions {
  /** Maximum number of keys to return (0 or omitted = unlimited). */
  limit?: number;
  /** Optional exclusive resume cursor key. */
  cursor?: string;
  /** Omit values from returned entries when `true`. */
  keysOnly?: boolean;
  /** Allow stale local reads bypassing ReadIndex. */
  stale?: boolean;
}

/**
 * Result of a sorted, paginated `range()` query.
 */
export interface RangeResult {
  kvs: KeyValue[];
  modRevision: bigint;
  more: boolean;
  nextCursor: string;
}

/**
 * Options for optimistic concurrency control (`update()` and `updateJson()`).
 */
export interface UpdateOptions extends RequestOptions {
  /** Maximum number of CAS conflict retry attempts before throwing `MaxRetriesExceededError`. Default: `10`. */
  maxRetries?: number;
  /** Base delay in milliseconds between conflict retries (jittered). Default: `10`. */
  backoffMs?: number;
}

/**
 * Options for real-time `watch()` streams.
 */
export interface WatchOptions {
  /** Watch all keys starting with `key` as a prefix. Default: `false`. */
  prefix?: boolean;
  /** Replay historical mutations committed strictly after this global revision. */
  sinceRevision?: bigint | number;
  /** Deliver periodic `PROGRESS` events advancing the known cluster revision. Default: `false`. */
  progressNotify?: boolean;
  /**
   * Automatically re-synchronize state via `get`/`prefixScan` (emitting `SYNC` events)
   * and restart the watch if evicted due to log compaction (`410`) or slow-consumer overflow.
   * Default: `false`.
   */
  autoResync?: boolean;
  /** Optional AbortSignal to cancel the watch stream. */
  signal?: AbortSignal;
}

/**
 * Options for `cluster.events()` SSE stream.
 */
export interface ClusterEventsOptions {
  /** Optional AbortSignal to cancel the cluster event stream. */
  signal?: AbortSignal;
}

// ---------------------------------------------------------------------------
// Internal wire-format shapes and mappers (snake_case -> camelCase)
// ---------------------------------------------------------------------------

/** @internal */
export interface WireKeyValue {
  key: string;
  value: string;
  version: number;
  mod_revision: number;
}

/** @internal */
export interface WireWatchEvent {
  type: WatchEventType;
  key?: string;
  value?: string;
  prev_value?: string;
  version?: number;
  mod_revision?: number;
}

/** @internal */
export interface WireClusterEvent {
  type: ClusterEventType;
  leader_id?: number;
  term?: number;
  conf_rev?: number;
  peers?: Record<string, string>;
}

/** @internal */
export interface WireStatusResponse {
  node_id: number;
  role: NodeRole;
  term: number;
  leader_id: number;
  conf_rev: number;
  peer_health?: Record<string, boolean> | null;
  memory_used_bytes?: number;
  memory_max_bytes?: number;
  eviction_policy?: EvictionPolicy;
}

/** @internal */
export interface WireMembersResponse {
  leader_id: number;
  term: number;
  conf_rev: number;
  voters?: number[] | null;
  learners?: number[] | null;
  peers?: Record<string, string> | null;
  peer_health?: Record<string, boolean> | null;
  memory_used_bytes?: number;
  memory_max_bytes?: number;
  eviction_policy?: EvictionPolicy;
}

/** @internal */
export interface WireMemberChangeResponse {
  status: string;
  node_id: number;
  conf_state?: {
    Voters?: number[] | null;
    Learners?: number[] | null;
    voters?: number[] | null;
    learners?: number[] | null;
  };
}

/** @internal */
export function mapKeyValue(wire: WireKeyValue): KeyValue {
  return {
    key: wire.key,
    value: wire.value,
    version: BigInt(wire.version ?? 0),
    modRevision: BigInt(wire.mod_revision ?? 0),
  };
}

/** @internal */
export function mapWatchEvent(wire: WireWatchEvent): WatchEvent {
  const ev: WatchEvent = {
    type: wire.type,
    key: wire.key ?? '',
    version: BigInt(wire.version ?? 0),
    modRevision: BigInt(wire.mod_revision ?? 0),
  };
  if (wire.value !== undefined) {
    ev.value = wire.value;
  }
  if (wire.prev_value !== undefined) {
    ev.prevValue = wire.prev_value;
  }
  return ev;
}

/** @internal */
export function mapClusterEvent(wire: WireClusterEvent): ClusterEvent {
  const ev: ClusterEvent = {
    type: wire.type,
    term: wire.term ?? 0,
    confRev: wire.conf_rev ?? 0,
  };
  if (wire.leader_id !== undefined) {
    ev.leaderId = wire.leader_id;
  }
  if (wire.peers !== undefined) {
    ev.peers = wire.peers;
  }
  return ev;
}

/** @internal */
export function mapStatusResponse(wire: WireStatusResponse): StatusResponse {
  return {
    nodeId: wire.node_id,
    role: wire.role,
    term: wire.term,
    leaderId: wire.leader_id,
    confRev: wire.conf_rev,
    peerHealth: wire.peer_health ?? {},
    memoryUsedBytes: wire.memory_used_bytes ?? 0,
    memoryMaxBytes: wire.memory_max_bytes ?? 0,
    evictionPolicy: wire.eviction_policy ?? 'reject',
  };
}

/** @internal */
export function mapMembersResponse(wire: WireMembersResponse): MembersResponse {
  const res: MembersResponse = {
    leaderId: wire.leader_id,
    term: wire.term,
    confRev: wire.conf_rev,
    voters: wire.voters ?? [],
    learners: wire.learners ?? [],
    peers: wire.peers ?? {},
    peerHealth: wire.peer_health ?? {},
  };
  if (wire.memory_used_bytes !== undefined) {
    res.memoryUsedBytes = wire.memory_used_bytes;
  }
  if (wire.memory_max_bytes !== undefined) {
    res.memoryMaxBytes = wire.memory_max_bytes;
  }
  if (wire.eviction_policy !== undefined) {
    res.evictionPolicy = wire.eviction_policy;
  }
  return res;
}

/** @internal */
export function mapMemberChangeResponse(wire: WireMemberChangeResponse): MemberChangeResponse {
  const res: MemberChangeResponse = {
    status: wire.status,
    nodeId: wire.node_id,
  };
  if (wire.conf_state) {
    res.confState = {
      voters: wire.conf_state.voters ?? wire.conf_state.Voters ?? [],
      learners: wire.conf_state.learners ?? wire.conf_state.Learners ?? [],
    };
  }
  return res;
}


export type TxnCompareTarget = 'version' | 'mod_revision' | 'value' | 'exists' | 'lease';
export type TxnCompareOp = '==' | '!=' | '<' | '<=' | '>' | '>=';

export interface TxnCompare {
  key: string;
  target: TxnCompareTarget;
  op: TxnCompareOp;
  version?: bigint | number;
  modRevision?: bigint | number;
  value?: string;
  exists?: boolean;
  leaseId?: bigint | number;
}

export interface TxnOp {
  op: 'GET' | 'PUT' | 'DELETE';
  key: string;
  value?: string;
  expectedVersion?: bigint | number;
  ttlMs?: number;
  leaseId?: bigint | number;
}

export interface TxnOpResult {
  op: 'GET' | 'PUT' | 'DELETE';
  key: string;
  found: boolean;
  value?: string;
  version: bigint;
  modRevision: bigint;
}

export interface TxnResult {
  succeeded: boolean;
  revision: bigint;
  results: TxnOpResult[];
}
