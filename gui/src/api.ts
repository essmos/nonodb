export type Connection = {
  endpoint: string;
  database: string;
  token: string;
  tenant: string;
  keyId: string;
  key: string;
};

export class ApiError extends Error {
  code: string;
  status: number;
  constructor(code: string, message: string, status = 0) {
    super(message);
    this.code = code;
    this.status = status;
  }
}

export type ApiTiming = {
  op: string;
  ms: number;
  ok: boolean;
  at: number;
};

type TimingListener = (timing: ApiTiming) => void;
let timingListener: TimingListener | null = null;

export function subscribeTiming(listener: TimingListener): () => void {
  timingListener = listener;
  return () => {
    if (timingListener === listener) timingListener = null;
  };
}

function reportTiming(timing: ApiTiming): void {
  timingListener?.(timing);
}

const STORAGE_KEY = 'nonodb.gui.connection';
const PROFILES_KEY = 'nonodb.gui.profiles';

export type ConnectionProfile = {
  name: string;
  connection: Connection;
};

export function defaultConnection(): Connection {
  return {
    endpoint: window.location.origin,
    database: 'default',
    token: '',
    tenant: '',
    keyId: '',
    key: '',
  };
}

export function loadConnection(): Connection {
  try {
    const raw = sessionStorage.getItem(STORAGE_KEY);
    if (!raw) return defaultConnection();
    return { ...defaultConnection(), ...JSON.parse(raw) } as Connection;
  } catch {
    return defaultConnection();
  }
}

export function saveConnection(connection: Connection): void {
  sessionStorage.setItem(STORAGE_KEY, JSON.stringify(connection));
}

export function clearConnection(): void {
  sessionStorage.removeItem(STORAGE_KEY);
}

export function loadProfiles(): ConnectionProfile[] {
  try {
    return JSON.parse(localStorage.getItem(PROFILES_KEY) ?? '[]') as ConnectionProfile[];
  } catch {
    return [];
  }
}

export function saveProfiles(profiles: ConnectionProfile[]): void {
  localStorage.setItem(PROFILES_KEY, JSON.stringify(profiles));
}

function headers(connection: Connection): Record<string, string> {
  const out: Record<string, string> = { 'content-type': 'application/json' };
  if (connection.token) out.authorization = `Bearer ${connection.token}`;
  if (connection.tenant) out['x-nonodb-tenant'] = connection.tenant;
  if (connection.keyId) out['x-nonodb-key-id'] = connection.keyId;
  if (connection.key) out['x-nonodb-key'] = connection.key;
  return out;
}

function endpointFor(connection: Connection, path: string): string {
  const endpoint = connection.endpoint.trim().replace(/\/+$/, '');
  return `${endpoint}${path}`;
}

function scopedPath(connection: Connection, path: string): string {
  const database = (connection.database ?? 'default').trim();
  if (!database || database === 'default') return path;
  return `/${encodeURIComponent(database)}${path}`;
}

export async function exec<T = unknown>(
  connection: Connection,
  body: Record<string, unknown>,
): Promise<T> {
  const started = performance.now();
  const op = typeof body.op === 'string' ? body.op : 'request';
  try {
    const response = await fetch(endpointFor(connection, scopedPath(connection, '/v1/exec')), {
      method: 'POST',
      headers: headers(connection),
      body: JSON.stringify(body),
    });
    let payload: any = null;
    try {
      payload = await response.json();
    } catch {
      throw new ApiError('invalid_response', `HTTP ${response.status}`, response.status);
    }
    if (!response.ok || payload?.ok === false) {
      const error = payload?.error ?? {};
      throw new ApiError(
        error.code ?? 'http_error',
        error.message ?? `HTTP ${response.status}`,
        response.status,
      );
    }
    const serverMs = Number(response.headers.get('x-nonodb-server-ms'));
    reportTiming({
      op,
      ms: Number.isFinite(serverMs) && serverMs > 0 ? serverMs : performance.now() - started,
      ok: true,
      at: Date.now(),
    });
    return payload.result as T;
  } catch (error) {
    reportTiming({
      op,
      ms: performance.now() - started,
      ok: false,
      at: Date.now(),
    });
    throw error;
  }
}

export type ServerInfo = {
  version: string;
  tcp?: {
    configured: string;
    bound: string;
    tls: boolean;
  } | null;
  unix?: string | null;
  advertise_url?: string | null;
};

export async function serverInfo(connection: Connection): Promise<ServerInfo> {
  const response = await fetch(endpointFor(connection, '/v1/server'), {
    headers: headers(connection),
  });
  let payload: any = null;
  try {
    payload = await response.json();
  } catch {
    throw new ApiError('invalid_response', `HTTP ${response.status}`, response.status);
  }
  if (!response.ok || payload?.ok === false) {
    const error = payload?.error ?? {};
    throw new ApiError(
      error.code ?? 'http_error',
      error.message ?? `HTTP ${response.status}`,
      response.status,
    );
  }
  return payload.result as ServerInfo;
}

export type FirewallState = {
  available: boolean;
  backend: string;
  apply_enabled: boolean;
  managed: boolean;
  status?: string | null;
  error?: string | null;
  table: string;
};

export type NetworkInfo = {
  listeners: ServerInfo;
  firewall: FirewallState;
  allowed: string[];
  ports: number[];
  preview: string;
};

export function networkInfo(connection: Connection): Promise<NetworkInfo> {
  return authRequest<NetworkInfo>(connection, '/v1/network');
}

export function saveFirewall(
  connection: Connection,
  allowed: string[],
  ports: number[],
): Promise<NetworkInfo> {
  return authRequest<NetworkInfo>(connection, '/v1/network/firewall', 'PUT', {
    allowed,
    ports,
  });
}

export function applyFirewall(connection: Connection): Promise<NetworkInfo> {
  return authRequest<NetworkInfo>(connection, '/v1/network/firewall/apply', 'POST', {});
}

export function disableFirewall(connection: Connection): Promise<NetworkInfo> {
  return authRequest<NetworkInfo>(connection, '/v1/network/firewall', 'DELETE');
}

export type HealthInfo = {
  ok?: boolean;
  status?: string;
  version?: string;
  uptime_seconds?: number;
  [key: string]: unknown;
};

export type HealthState = {
  ok: boolean;
  label: string;
  raw: HealthInfo | null;
  error?: string;
};

export async function health(connection: Connection): Promise<HealthInfo> {
  const response = await fetch(endpointFor(connection, '/healthz'));
  if (!response.ok) throw new ApiError('http_error', `HTTP ${response.status}`, response.status);
  const payload = await response.json();
  return (payload?.result ?? payload) as HealthInfo;
}

/** Normalize the many shapes of `/healthz` into a small sidebar-friendly value. */
export function healthState(raw: HealthInfo | null, error?: unknown): HealthState {
  if (error) return { ok: false, label: 'unreachable', raw, error: errorText(error) };
  if (!raw) return { ok: false, label: 'unknown', raw };
  const status = typeof raw.status === 'string' ? raw.status : raw.ok === true ? 'ok' : 'unknown';
  const ok = raw.ok === true || ['ok', 'healthy', 'up', 'ready'].includes(status.toLowerCase());
  return { ok, label: ok ? status : status || 'unhealthy', raw };
}

// ---------------------------------------------------------------------------
// Sharding-aware collection metadata
// ---------------------------------------------------------------------------

export type ShardState = 'building' | 'active' | 'draining' | 'failed' | 'unknown';

export type ShardInfo = {
  id: number;
  path?: string;
  state: ShardState;
  rows: number;
  buckets: number;
  data_bytes: number;
  id_bytes: number;
  open_bytes: number;
  sealed_bytes: number;
  map_size?: number;
  map_used_bytes?: number;
  map_used_ratio?: number;
  map_headroom_warning?: boolean;
  indexes?: string[];
  catalog_version: number;
  last_update_ms?: number;
};

export type ShardIndexInfo = {
  name: string;
  kind: 'secondary' | 'text' | 'fuzzy' | 'vector';
  unique: boolean;
  global_unique: false;
  shards_present: number;
  shard_total: number;
};

export type ShardedHealthState = 'ok' | 'degraded' | 'building' | 'dropping' | 'failed' | 'unknown';

export type ShardedHealth = {
  state: ShardedHealthState;
  shards_total: number;
  shards_open: number;
  shards_missing: number;
  shards_failed: number;
  active_catalog_version: number;
  repair_required: boolean;
};

export type ShardedInfo = {
  enabled: true;
  key: 'hash' | 'suffix';
  shards: number;
  catalog_version: number;
  target_docs_per_shard?: number | null;
  health?: ShardedHealth;
  stats: {
    rows: number;
    buckets: number;
    data_bytes: number;
    id_bytes: number;
    open_bytes: number;
    sealed_bytes: number;
  };
  shard_list: ShardInfo[];
  consistency: {
    uniform_settings: boolean;
    uniform_events: boolean;
    indexes: ShardIndexInfo[];
  };
};

export type ShardedStats = {
  collection: string;
  shard_count: number;
  catalog_version: number;
  routing_epoch: number;
  state: string;
  health?: ShardedHealth;
  totals: {
    rows: number;
    buckets: number;
    data_bytes: number;
    id_bytes: number;
    open_bytes: number;
    sealed_bytes: number;
  };
  shard_list: ShardInfo[];
  /** Typed `index_missing` / `index_stale` findings with their shard id. */
  index_recheck: ShardIndexRecheck[];
  index_errors: ShardIndexRecheck[];
};

export type ShardIndexRecheck = {
  shard: number;
  path: string;
  code: 'index_missing' | 'index_stale' | null;
  catalog_indexes: string[];
  shard_indexes: string[];
  missing: string[];
  stale: string[];
  files_missing: string[];
};

export type CollectionInfo = {
  name: string;
  profile: 'standard' | 'vault' | 'timeseries' | 'columnar' | string;
  columnar?: Record<string, unknown>;
  timeseries?: Record<string, unknown>;
  sharded?: ShardedInfo | null;
  [key: string]: unknown;
};

export type CollectionList = {
  collections: string[];
  info: CollectionInfo[];
  infoByName: Record<string, CollectionInfo>;
};

function recordOf(value: unknown): Record<string, unknown> | null {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return null;
  return value as Record<string, unknown>;
}

function numberField(value: unknown, fallback = 0): number {
  const numeric = typeof value === 'number' ? value : Number(value);
  return Number.isFinite(numeric) ? numeric : fallback;
}

function stringField(value: unknown): string | undefined {
  return typeof value === 'string' && value.length > 0 ? value : undefined;
}

function optionalNumber(value: unknown): number | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : undefined;
}

function shardStateOf(value: unknown): ShardState {
  return value === 'building' || value === 'active' || value === 'draining' || value === 'failed'
    ? value
    : 'unknown';
}

function shardedHealthStateOf(value: unknown): ShardedHealthState {
  return value === 'ok' ||
    value === 'degraded' ||
    value === 'building' ||
    value === 'dropping' ||
    value === 'failed'
    ? value
    : 'unknown';
}

function parseShardedHealth(raw: unknown): ShardedHealth | undefined {
  const record = recordOf(raw);
  if (!record) return undefined;
  return {
    state: shardedHealthStateOf(record.state),
    shards_total: numberField(record.shards_total),
    shards_open: numberField(record.shards_open),
    shards_missing: numberField(record.shards_missing),
    shards_failed: numberField(record.shards_failed),
    active_catalog_version: numberField(record.active_catalog_version),
    repair_required: record.repair_required === true,
  };
}

function parseShardInfo(raw: unknown, index: number): ShardInfo | null {
  const record = recordOf(raw);
  if (!record) return null;
  return {
    id: numberField(record.id, index),
    ...(typeof record.path === 'string' ? { path: record.path } : {}),
    state: shardStateOf(record.state),
    rows: numberField(record.rows),
    buckets: numberField(record.buckets),
    data_bytes: numberField(record.data_bytes),
    id_bytes: numberField(record.id_bytes),
    open_bytes: numberField(record.open_bytes),
    sealed_bytes: numberField(record.sealed_bytes),
    ...(optionalNumber(record.map_size) === undefined ? {} : { map_size: optionalNumber(record.map_size) }),
    ...(optionalNumber(record.map_used_bytes) === undefined
      ? {}
      : { map_used_bytes: optionalNumber(record.map_used_bytes) }),
    ...(optionalNumber(record.map_used_ratio) === undefined
      ? {}
      : { map_used_ratio: optionalNumber(record.map_used_ratio) }),
    ...(typeof record.map_headroom_warning === 'boolean'
      ? { map_headroom_warning: record.map_headroom_warning }
      : {}),
    ...(Array.isArray(record.indexes)
      ? {
          indexes: record.indexes.filter(
            (name): name is string => typeof name === 'string',
          ),
        }
      : {}),
    catalog_version: numberField(record.catalog_version),
    ...(optionalNumber(record.last_update_ms) === undefined
      ? {}
      : { last_update_ms: optionalNumber(record.last_update_ms) }),
  };
}

/** Parse the `shard_stats` op. Returns `null` when no per-shard rows exist. */
export function parseShardedStats(raw: unknown): ShardedStats | null {
  const record = recordOf(raw);
  if (!record) return null;
  const shardsRaw = Array.isArray(record.shard_list) ? record.shard_list : [];
  const shardList = shardsRaw
    .map((item, index) => parseShardInfo(item, index))
    .filter((item): item is ShardInfo => item !== null);
  if (shardList.length === 0) return null;
  const totalsRecord = recordOf(record.totals) ?? {};
  const codeOf = (value: unknown): ShardIndexRecheck['code'] =>
    value === 'index_missing' || value === 'index_stale' ? value : null;
  const stringList = (value: unknown) =>
    Array.isArray(value) ? value.filter((item): item is string => typeof item === 'string') : [];
  const recheck = (Array.isArray(record.index_recheck) ? record.index_recheck : [])
    .map((item) => {
      const entry = recordOf(item);
      if (!entry) return null;
      return {
        shard: numberField(entry.shard),
        path: typeof entry.path === 'string' ? entry.path : '',
        code: codeOf(entry.code),
        catalog_indexes: stringList(entry.catalog_indexes),
        shard_indexes: stringList(entry.shard_indexes),
        missing: stringList(entry.missing),
        stale: stringList(entry.stale),
        files_missing: stringList(entry.files_missing),
      } satisfies ShardIndexRecheck;
    })
    .filter((item): item is ShardIndexRecheck => item !== null);
  return {
    collection: typeof record.collection === 'string' ? record.collection : '',
    shard_count: numberField(record.shard_count, shardList.length),
    catalog_version: numberField(record.catalog_version),
    routing_epoch: numberField(record.routing_epoch),
    state: typeof record.state === 'string' ? record.state : 'unknown',
    ...(parseShardedHealth(record.health) === undefined
      ? {}
      : { health: parseShardedHealth(record.health) }),
    totals: {
      rows: numberField(totalsRecord.rows),
      buckets: numberField(totalsRecord.buckets),
      data_bytes: numberField(totalsRecord.data_bytes),
      id_bytes: numberField(totalsRecord.id_bytes),
      open_bytes: numberField(totalsRecord.open_bytes),
      sealed_bytes: numberField(totalsRecord.sealed_bytes),
    },
    shard_list: shardList,
    index_recheck: recheck,
    index_errors: recheck.filter((item) => item.code !== null),
  };
}

function parseShardIndex(raw: unknown): ShardIndexInfo | null {
  const record = recordOf(raw);
  if (!record || typeof record.name !== 'string') return null;
  const kind =
    record.kind === 'text' || record.kind === 'fuzzy' || record.kind === 'vector'
      ? record.kind
      : 'secondary';
  return {
    name: record.name,
    kind,
    unique: Boolean(record.unique),
    global_unique: false,
    shards_present: numberField(record.shards_present),
    shard_total: numberField(record.shard_total),
  };
}

/**
 * Parse a sharding block. Accepts both shapes documented in the repo:
 * - `sharding-gui-plan.md` nested: `{ sharded: { enabled, key, shards, ... } }`
 * - `sharding-backend-contract.md` flat: `{ sharded: true, shard_count, shard_key,
 *   catalog_version, health }` on the `collection_info` entry.
 * `fallback` is the parent collection entry, used for the flat contract shape.
 * Returns `null` for non-sharded collections and older daemons without metadata.
 */
export function parseShardedInfo(
  raw: unknown,
  fallback?: Record<string, unknown>,
): ShardedInfo | null {
  const flat = fallback ?? {};
  const record = recordOf(raw);
  const enabledFlag = raw === true || record?.enabled === true;
  if (!enabledFlag && !(record && record.enabled !== false)) return null;
  const source = record ? { ...flat, ...record } : { ...flat };
  const shardListRaw = Array.isArray(source.shard_list)
    ? source.shard_list
    : Array.isArray(source.shard_stats)
      ? source.shard_stats
      : Array.isArray(source.shards)
        ? source.shards
        : [];
  const shardList = shardListRaw
    .map((item, index) => parseShardInfo(item, index))
    .filter((item): item is ShardInfo => item !== null);
  const statsRecord = recordOf(source.stats) ?? {};
  const consistencyRecord = recordOf(source.consistency) ?? {};
  const indexesRaw = Array.isArray(consistencyRecord.indexes) ? consistencyRecord.indexes : [];
  const health = parseShardedHealth(source.health);
  const shards =
    optionalNumber(source.shard_count) ??
    optionalNumber(source.shards) ??
    shardList.length;
  const catalogVersion =
    optionalNumber(source.catalog_version) ?? health?.active_catalog_version ?? 0;
  return {
    enabled: true,
    key: source.shard_key === 'suffix' || source.key === 'suffix' ? 'suffix' : 'hash',
    shards,
    catalog_version: catalogVersion,
    ...(optionalNumber(source.target_docs_per_shard) === undefined
      ? {}
      : { target_docs_per_shard: optionalNumber(source.target_docs_per_shard) }),
    ...(health === undefined ? {} : { health }),
    stats: {
      rows: numberField(statsRecord.rows),
      buckets: numberField(statsRecord.buckets),
      data_bytes: numberField(statsRecord.data_bytes),
      id_bytes: numberField(statsRecord.id_bytes),
      open_bytes: numberField(statsRecord.open_bytes),
      sealed_bytes: numberField(statsRecord.sealed_bytes),
    },
    shard_list: shardList,
    consistency: {
      uniform_settings: consistencyRecord.uniform_settings !== false,
      uniform_events: consistencyRecord.uniform_events !== false,
      indexes: indexesRaw
        .map(parseShardIndex)
        .filter((item): item is ShardIndexInfo => item !== null),
    },
  };
}

export function isShardedCollection(info: CollectionInfo | null | undefined): info is CollectionInfo & { sharded: ShardedInfo } {
  return Boolean(info?.sharded);
}

export function shardCount(info: CollectionInfo | null | undefined): number {
  return info?.sharded?.shards ?? 0;
}

/** Parse `list_collections`, accepting both the legacy `{collections}` and the sharding-aware shape. */
export function parseListCollections(raw: unknown): CollectionList {
  const record = recordOf(raw) ?? {};
  const names = Array.isArray(record.collections)
    ? record.collections.filter((item): item is string => typeof item === 'string')
    : [];
  const infoRaw = Array.isArray(record.collection_info) ? record.collection_info : [];
  const info = infoRaw
    .map((item, index) => {
      const entry = recordOf(item);
      if (!entry) return null;
      const name = typeof entry.name === 'string' ? entry.name : names[index];
      if (!name) return null;
      return {
        ...entry,
        name,
        profile: typeof entry.profile === 'string' ? entry.profile : 'standard',
        columnar: recordOf(entry.columnar) ?? undefined,
        timeseries: recordOf(entry.timeseries) ?? undefined,
        sharded:
          (entry.sharded ?? entry.sharding) === false || (entry.sharded ?? entry.sharding) == null
            ? null
            : parseShardedInfo(entry.sharded ?? entry.sharding, entry),
      } as CollectionInfo;
    })
    .filter((item): item is CollectionInfo => item !== null);
  const known = new Set(info.map((item) => item.name));
  for (const name of names) {
    if (!known.has(name)) {
      info.push({ name, profile: 'standard', sharded: null });
      known.add(name);
    }
  }
  const infoByName: Record<string, CollectionInfo> = {};
  for (const item of info) infoByName[item.name] = item;
  return { collections: names, info, infoByName };
}

// ---------------------------------------------------------------------------
// Capabilities and sharded collection creation
// ---------------------------------------------------------------------------

export type ShardOperationVerdict =
  | { supported: true; group?: string }
  | { supported: false; group?: string; reason: string; owner: string };

export type ShardingCapabilities = {
  enabled: boolean;
  profiles: Array<'columnar' | 'timeseries'>;
  shard_keys: Array<'hash' | 'suffix'>;
  max_shards: number;
  /** Per-operation sharded verdicts from the daemon. Missing means unknown,
   *  which is never treated as support for a sharded collection. */
  operations: Record<string, ShardOperationVerdict>;
  cross_shard_writes: boolean;
  global_unique_indexes: boolean;
  global_sort: boolean;
  cursor_pagination: boolean;
  offset_pagination: 'unsupported_for_scatter' | 'supported';
  bulk_by_ids: boolean;
  async_index_jobs: boolean;
  backup_includes_shards: boolean;
  restore_validates_catalog: boolean;
  replication_catalog_metadata: boolean;
  search: boolean;
  aggregate: boolean;
  sql: boolean;
  graph: boolean;
  streams: boolean;
};

// Keep the fallback in step with `DEFAULT_SHARD_MAX_COUNT` in
// nonodb-daemon/src/sharding.rs: a missing capability must not advertise a
// larger shard count than the daemon will accept.
export const DEFAULT_SHARD_MAX_SHARDS = 64;

export const DEFAULT_SHARDING_CAPABILITIES: ShardingCapabilities = {
  enabled: false,
  profiles: ['columnar'],
  shard_keys: ['hash'],
  max_shards: DEFAULT_SHARD_MAX_SHARDS,
  operations: {},
  cross_shard_writes: false,
  global_unique_indexes: false,
  global_sort: false,
  cursor_pagination: false,
  offset_pagination: 'unsupported_for_scatter',
  bulk_by_ids: false,
  async_index_jobs: false,
  backup_includes_shards: false,
  restore_validates_catalog: false,
  replication_catalog_metadata: false,
  search: false,
  aggregate: false,
  sql: false,
  graph: false,
  streams: false,
};

export type Capabilities = {
  schema_version?: number;
  server_version?: string;
  features?: Record<string, unknown>;
  limits?: Record<string, unknown>;
  [key: string]: unknown;
};

export async function capabilities(connection: Connection): Promise<Capabilities> {
  // `/v1/capabilities` returns the capability document directly (not the
  // `{ ok, result }` envelope used by `/v1/exec`).
  const response = await fetch(
    endpointFor(connection, scopedPath(connection, '/v1/capabilities')),
    { headers: headers(connection) },
  );
  let payload: any = null;
  try {
    payload = await response.json();
  } catch {
    throw new ApiError('invalid_response', `HTTP ${response.status}`, response.status);
  }
  if (!response.ok || payload?.ok === false) {
    const error = payload?.error ?? {};
    throw new ApiError(
      error.code ?? 'http_error',
      error.message ?? `HTTP ${response.status}`,
      response.status,
    );
  }
  return (payload?.result ?? payload) as Capabilities;
}

/** Missing capability is treated as sharding disabled, never as implicit support. */
export function shardingCapabilities(capabilities: Capabilities | null | undefined): ShardingCapabilities {
  const features = recordOf(capabilities?.features);
  const raw = recordOf(features?.sharding);
  if (!raw) return { ...DEFAULT_SHARDING_CAPABILITIES };
  const profiles = Array.isArray(raw.profiles)
    ? raw.profiles.filter(
        (item): item is 'columnar' | 'timeseries' =>
          item === 'columnar' || item === 'timeseries',
      )
    : DEFAULT_SHARDING_CAPABILITIES.profiles;
  const shardKeys = Array.isArray(raw.shard_keys)
    ? raw.shard_keys.filter((item): item is 'hash' | 'suffix' => item === 'hash' || item === 'suffix')
    : DEFAULT_SHARDING_CAPABILITIES.shard_keys;
  return {
    enabled: raw.enabled === true,
    profiles: profiles.length > 0 ? profiles : DEFAULT_SHARDING_CAPABILITIES.profiles,
    shard_keys: shardKeys.length > 0 ? shardKeys : DEFAULT_SHARDING_CAPABILITIES.shard_keys,
    max_shards: numberField(raw.max_shards, DEFAULT_SHARDING_CAPABILITIES.max_shards),
    operations: parseShardOperations(raw.operations),
    cross_shard_writes: raw.cross_shard_writes === true,
    global_unique_indexes: raw.global_unique_indexes === true,
    global_sort: raw.global_sort === true,
    cursor_pagination: raw.cursor_pagination === true,
    offset_pagination:
      raw.offset_pagination === 'supported' ? 'supported' : 'unsupported_for_scatter',
    bulk_by_ids: raw.bulk_by_ids === true,
    async_index_jobs: raw.async_index_jobs === true,
    backup_includes_shards: raw.backup_includes_shards === true,
    restore_validates_catalog: raw.restore_validates_catalog === true,
    replication_catalog_metadata: raw.replication_catalog_metadata === true,
    search: raw.search === true,
    aggregate: raw.aggregate === true,
    sql: raw.sql === true,
    graph: raw.graph === true,
    streams: raw.streams === true,
  };
}

function parseShardOperations(raw: unknown): Record<string, ShardOperationVerdict> {
  const record = recordOf(raw);
  const out: Record<string, ShardOperationVerdict> = {};
  if (!record) return out;
  for (const [op, value] of Object.entries(record)) {
    const entry = recordOf(value);
    if (!entry || typeof entry.supported !== 'boolean') continue;
    if (entry.supported) {
      out[op] = { supported: true, group: stringField(entry.group) };
    } else {
      out[op] = {
        supported: false,
        group: stringField(entry.group),
        reason: stringField(entry.reason) ?? 'unsupported_operation',
        owner: stringField(entry.owner) ?? 'unowned',
      };
    }
  }
  return out;
}

/** The daemon's verdict for one operation on a sharded collection. A missing
 *  verdict is reported as unsupported: an absent capability must never enable
 *  a control the daemon would refuse. */
export function shardOperation(
  capabilities: ShardingCapabilities,
  operation: string,
): ShardOperationVerdict {
  return (
    capabilities.operations[operation] ?? {
      supported: false,
      reason: 'capability_not_declared',
      owner: 'unknown',
    }
  );
}

/** Why a sharded control is disabled, in the form shown to a user: the daemon's
 *  typed reason and the task that owns turning it on. */
export function shardBlockedReason(
  capabilities: ShardingCapabilities,
  operation: string,
): string | null {
  const verdict = shardOperation(capabilities, operation);
  if (verdict.supported) return null;
  return `${operation} is not available for sharded collections (${verdict.reason}; owner ${verdict.owner})`;
}

/** Index uniqueness is global only when the daemon says it is. The label is a
 *  correctness statement, so it is never hard-coded per surface. */
export function shardUniqueLabel(capabilities: ShardingCapabilities): 'unique' | 'unique / shard' {
  return capabilities.global_unique_indexes ? 'unique' : 'unique / shard';
}

export type CreateShardedCollectionInput = {
  coll: string;
  shards: number;
  key?: 'hash' | 'suffix';
  map_size?: number;
  columnar?: Record<string, unknown>;
};

export function createShardedCollection(
  connection: Connection,
  input: CreateShardedCollectionInput,
): Promise<Record<string, unknown>> {
  return exec<Record<string, unknown>>(connection, {
    op: 'create_collection',
    coll: input.coll,
    profile: 'columnar',
    sharded: {
      shards: input.shards,
      shard_key: input.key ?? 'hash',
      ...(input.map_size === undefined ? {} : { map_size: input.map_size }),
    },
    ...(input.columnar === undefined ? {} : { columnar: input.columnar }),
  });
}

/**
 * User-facing collection feature. New collections always use the daemon's
 * columnar storage; `vault` and `timeseries` are optional feature profiles.
 */
export type CollectionFeature = 'default' | 'vault' | 'timeseries';

export type CreateCollectionForm = {
  name: string;
  feature?: CollectionFeature;
  /**
   * Legacy field from older callers. `standard` and `columnar` both mean the
   * default storage and never put a storage choice on the wire.
   */
  profile?: 'standard' | 'vault' | 'timeseries' | 'columnar';
  ttl: string;
  history: string;
  columnar?: Record<string, unknown>;
  timeseries?: Record<string, unknown>;
  /// Field-level vault policy (`profile = "vault"`).
  encryption?: Record<string, unknown>;
  sharded?: { shards: number; mapSize?: string };
};

function createFeature(form: CreateCollectionForm): CollectionFeature {
  if (form.feature) return form.feature;
  if (form.profile === 'vault') return 'vault';
  if (form.profile === 'timeseries') return 'timeseries';
  return 'default';
}

/**
 * Build the ordered `/v1/exec` requests for the New collection dialog.
 *
 * The sharded `create_collection` path only materialises shards and storage
 * settings; TTL and history are applied right after creation through the same
 * per-shard fan-out ops the Settings panel uses (`set_collection_ttl`,
 * `set_collection_history`). That keeps a sharded create behaving like a
 * single-collection create instead of silently dropping the dialog fields.
 */
export function createCollectionRequests(
  form: CreateCollectionForm,
): Array<Record<string, unknown>> {
  const requests: Array<Record<string, unknown>> = [];
  const ttlSeconds = form.ttl.trim() === '' ? null : Number(form.ttl);
  const historyVersions = Number(form.history || 0);

  if (form.sharded) {
    const sharded: Record<string, unknown> = {
      shards: form.sharded.shards,
      shard_key: 'hash',
    };
    const mapSize = form.sharded.mapSize?.trim();
    if (mapSize) sharded.map_size = Number(mapSize);
    requests.push({
      op: 'create_collection',
      coll: form.name,
      profile: 'columnar',
      ...(form.columnar === undefined ? {} : { columnar: form.columnar }),
      sharded,
    });
    if (ttlSeconds !== null) {
      requests.push({
        op: 'set_collection_ttl',
        coll: form.name,
        ttl_seconds: ttlSeconds,
      });
    }
  } else {
    const feature = createFeature(form);
    // The default create sends no storage profile: the daemon stores new
    // collections as columnar. Only feature profiles are named on the wire.
    const request: Record<string, unknown> = {
      op: 'create_collection',
      coll: form.name,
      ttl_seconds: feature === 'timeseries' || ttlSeconds === null ? null : ttlSeconds,
    };
    if (feature === 'default') {
      if (form.columnar !== undefined) request.columnar = form.columnar;
    } else {
      request.profile = feature;
      if (feature === 'vault' && form.encryption !== undefined) {
        request.encryption = form.encryption;
      }
      if (feature === 'timeseries' && form.timeseries !== undefined) {
        request.timeseries = form.timeseries;
      }
    }
    requests.push(request);
  }

  if (Number.isFinite(historyVersions) && historyVersions > 0) {
    requests.push({
      op: 'set_collection_history',
      coll: form.name,
      max_versions: historyVersions,
    });
  }
  return requests;
}

export async function metrics(connection: Connection): Promise<Record<string, unknown>> {
  const response = await fetch(endpointFor(connection, '/metrics'), {
    headers: headers(connection),
  });
  if (!response.ok) throw new ApiError('http_error', `HTTP ${response.status}`, response.status);
  const payload = await response.json();
  return (payload?.result ?? payload) as Record<string, unknown>;
}


export type AuthPrincipal = {
  name: string;
  scopes: string[];
  tokens: number;
  certificates: number;
};

export type AuthToken = {
  kid: string;
  principal: string;
  disabled: boolean;
};

export type AuthCertificate = {
  sha256: string;
  principal: string;
  disabled: boolean;
};

export type AuthSummary = {
  generation: number;
  principals: AuthPrincipal[];
  tokens: AuthToken[];
  certificates: AuthCertificate[];
};

async function authRequest<T>(
  connection: Connection,
  path: string,
  method = 'GET',
  body?: Record<string, unknown>,
): Promise<T> {
  const response = await fetch(endpointFor(connection, path), {
    method,
    headers: headers(connection),
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  let payload: any = null;
  try {
    payload = await response.json();
  } catch {
    throw new ApiError('invalid_response', `HTTP ${response.status}`, response.status);
  }
  if (!response.ok || payload?.ok === false) {
    const error = payload?.error ?? {};
    throw new ApiError(
      error.code ?? 'http_error',
      error.message ?? `HTTP ${response.status}`,
      response.status,
    );
  }
  return payload?.result as T;
}

export function authSummary(connection: Connection): Promise<AuthSummary> {
  return authRequest<AuthSummary>(connection, '/v1/auth');
}

export function createPrincipal(
  connection: Connection,
  name: string,
  scopes: string[],
): Promise<AuthPrincipal> {
  return authRequest<AuthPrincipal>(connection, '/v1/auth/principals', 'POST', {
    name,
    scopes,
  });
}

export function updatePrincipal(
  connection: Connection,
  name: string,
  scopes: string[],
): Promise<AuthPrincipal> {
  return authRequest<AuthPrincipal>(
    connection,
    `/v1/auth/principals/${encodeURIComponent(name)}`,
    'PUT',
    { scopes },
  );
}

export function deletePrincipal(connection: Connection, name: string): Promise<unknown> {
  return authRequest(
    connection,
    `/v1/auth/principals/${encodeURIComponent(name)}`,
    'DELETE',
  );
}

export function createAuthToken(
  connection: Connection,
  principal: string,
  kid?: string,
): Promise<{ kid: string; principal: string; token: string }> {
  return authRequest(connection, '/v1/auth/tokens', 'POST', {
    principal,
    ...(kid ? { kid } : {}),
  });
}

export function updateAuthToken(
  connection: Connection,
  kid: string,
  disabled: boolean,
): Promise<AuthToken> {
  return authRequest<AuthToken>(
    connection,
    `/v1/auth/tokens/${encodeURIComponent(kid)}`,
    'PATCH',
    { disabled },
  );
}

export function createCertificate(
  connection: Connection,
  sha256: string,
  principal: string,
): Promise<AuthCertificate> {
  return authRequest<AuthCertificate>(connection, '/v1/auth/certificates', 'POST', {
    sha256,
    principal,
  });
}

export function updateCertificate(
  connection: Connection,
  sha256: string,
  disabled: boolean,
): Promise<AuthCertificate> {
  return authRequest<AuthCertificate>(
    connection,
    `/v1/auth/certificates/${encodeURIComponent(sha256)}`,
    'PATCH',
    { disabled },
  );
}

export function collectionMetrics(
  connection: Connection,
  collection: string,
): Promise<Record<string, unknown>> {
  return exec<Record<string, unknown>>(connection, {
    op: 'get_collection_metrics',
    coll: collection,
  });
}

export type CollectionStorageStats = {
  collection: string;
  records: number;
  data_bytes: number;
  index_bytes: number;
  indexes: number;
  history_bytes: number;
  ttl_bytes: number;
  total_bytes: number;
  requests_last_minute: number;
  avg_requests_per_second: number;
};

export type DatabaseStorageStats = {
  database: string;
  map_size: number;
  used_bytes: number;
  free_bytes: number;
  page_size: number;
  total_records: number;
  collection_bytes: number;
  collections: CollectionStorageStats[];
};

export function databaseStats(connection: Connection): Promise<DatabaseStorageStats> {
  return exec<DatabaseStorageStats>(connection, { op: 'database_stats' });
}

export type BackupDestination =
  | { kind: 'local'; path: string }
  | {
      kind: 's3';
      endpoint: string;
      bucket: string;
      region: string;
      prefix: string;
      access_key_env: string;
      secret_key_env: string;
      session_token_env?: string;
    }
  | {
      kind: 'restic';
      repository: string;
      password_file: string;
      binary: string;
    };

export type BackupEncryption = {
  kind: 'age';
  recipient_file: string;
};

export type BackupJob = {
  id: string;
  database: string;
  databases?: string[];
  enabled: boolean;
  every_minutes: number;
  destination: BackupDestination;
  encryption?: BackupEncryption;
  keep_last: number;
  verify: boolean;
  compression?: 'none' | 'gzip';
  exclude_collections?: string[];
  include_search_sidecars?: boolean;
};

export type BackupJobState = {
  last_run_unix: number;
  next_run_unix: number;
  last_status: string;
  last_error?: string | null;
  last_size_bytes: number;
  last_duration_ms: number;
  last_destination: string;
  running: boolean;
};

export type BackupItem = {
  job: BackupJob;
  state: BackupJobState;
};

export type BackupsView = {
  config_path: string;
  staging_path: string;
  key_dir: string;
  default_identity_file: string;
  default_recipient_file: string;
  default_restic_password_file: string;
  default_local_path: string;
  default_restic_repository: string;
  jobs: BackupItem[];
};

async function backupRequest<T>(
  connection: Connection,
  path: string,
  method = 'GET',
  body?: Record<string, unknown>,
): Promise<T> {
  const response = await fetch(endpointFor(connection, path), {
    method,
    headers: headers(connection),
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  let payload: any = null;
  try {
    payload = await response.json();
  } catch {
    throw new ApiError('invalid_response', `HTTP ${response.status}`, response.status);
  }
  if (!response.ok || payload?.ok === false) {
    const error = payload?.error ?? {};
    throw new ApiError(
      error.code ?? 'http_error',
      error.message ?? `HTTP ${response.status}`,
      response.status,
    );
  }
  return payload?.result as T;
}

export function backupsList(connection: Connection): Promise<BackupsView> {
  return backupRequest<BackupsView>(connection, '/v1/backups');
}

export function saveBackupJob(connection: Connection, job: BackupJob): Promise<BackupItem> {
  return backupRequest<BackupItem>(connection, '/v1/backups/jobs', 'POST', job as unknown as Record<string, unknown>);
}

export function deleteBackupJob(connection: Connection, id: string): Promise<unknown> {
  return backupRequest(connection, `/v1/backups/jobs/${encodeURIComponent(id)}`, 'DELETE');
}

export function runBackupJob(connection: Connection, id: string): Promise<unknown> {
  return backupRequest(connection, `/v1/backups/jobs/${encodeURIComponent(id)}/run`, 'POST');
}

export type BackupKey = {
  identity_file: string;
  recipient_file: string;
  recipient: string;
};

export function generateBackupKey(
  connection: Connection,
  identity_file: string,
  recipient_file: string,
): Promise<BackupKey> {
  return backupRequest<BackupKey>(connection, '/v1/backups/keygen', 'POST', {
    identity_file,
    recipient_file,
  });
}

export function generateBackupSecret(
  connection: Connection,
  path: string,
): Promise<{ path: string }> {
  return backupRequest<{ path: string }>(connection, '/v1/backups/secret', 'POST', { path });
}

export type ImportSource =
  | { kind: 'local'; path: string }
  | {
      kind: 's3';
      endpoint: string;
      bucket: string;
      region: string;
      prefix: string;
      access_key_env: string;
      secret_key_env: string;
      session_token_env?: string;
    };

export type DiscoveredImport = {
  location: string;
  manifest: {
    version: number;
    created_at_ms: number;
    source: string;
    job_id?: string;
    excluded_collections?: string[];
    data_file: string;
    data_size: number;
    sha256: string;
    plain_sha256?: string;
    plain_size?: number;
    encryption?: { kind: string };
    compression?: { kind: string };
  };
  info?: string | null;
};

export type RestorePreflight = {
  database: string;
  source: string;
  location: string;
  backup_bytes: number;
  manifest: DiscoveredImport['manifest'];
  info?: string | null;
  confirmation: string;
  safety_root: string;
};

export type RestoreResult = {
  database: string;
  backup: string;
  source: string;
  backup_bytes: number;
  manifest: DiscoveredImport['manifest'];
  safety_snapshot: string;
  rollback: string;
};

export type ImportStatus = {
  id: string;
  status: string;
  source: string;
  location: string;
  target_database: string;
  error?: string | null;
  bytes: number;
  started_at_ms: number;
  finished_at_ms?: number | null;
};

export type ImportOverview = {
  roots: string[];
  default_root?: string | null;
  jobs: ImportStatus[];
};

export function importOverview(connection: Connection): Promise<ImportOverview> {
  return backupRequest<ImportOverview>(connection, '/v1/import');
}

export function browseImports(
  connection: Connection,
  source: ImportSource,
): Promise<{ backups: DiscoveredImport[] }> {
  return backupRequest<{ backups: DiscoveredImport[] }>(connection, '/v1/import/browse', 'POST', {
    source,
  });
}

export function runImport(
  connection: Connection,
  source: ImportSource,
  location: string,
  target_database: string,
): Promise<ImportStatus> {
  return backupRequest<ImportStatus>(connection, '/v1/import/run', 'POST', {
    source,
    location,
    target_database,
  });
}

export function restorePreflight(
  connection: Connection,
  source: ImportSource,
  location: string,
  database: string,
): Promise<RestorePreflight> {
  return backupRequest<RestorePreflight>(connection, '/v1/restore/preflight', 'POST', {
    source,
    location,
    database,
  });
}

export function restoreInPlace(
  connection: Connection,
  source: ImportSource,
  location: string,
  database: string,
  confirmation: string,
): Promise<RestoreResult> {
  return backupRequest<RestoreResult>(connection, '/v1/restore', 'POST', {
    source,
    location,
    database,
    confirmation,
  });
}

export function importStatus(connection: Connection, id: string): Promise<ImportStatus> {
  return backupRequest<ImportStatus>(connection, `/v1/import/status/${encodeURIComponent(id)}`);
}

export type ShardReplicationProgress = {
  database: string;
  collection: string;
  shard: number;
  relative: string;
  origin?: string | null;
  epoch: number;
  head: number;
  applied: number;
  lag: number;
  replica_present: boolean;
  catalog_version: number;
  routing_epoch: number;
  state: ShardState;
  index_count: number;
};

export type ShardIndexReplicationStatus = {
  name: string;
  unique: boolean;
  shards_present: number;
  shard_total: number;
};

export type ShardedCollectionStatus = {
  database: string;
  collection: string;
  collection_root: string;
  catalog_version: number;
  routing_epoch: number;
  map_size?: number;
  shard_key: 'hash' | 'suffix';
  state: string;
  shard_count: number;
  shards_present: number;
  missing_shards: number;
  failed_shards: number;
  degraded: boolean;
  health?: ShardedHealth;
  max_lag: number;
  watermark: number;
  caught_up: boolean;
  indexes: ShardIndexReplicationStatus[];
  shards: ShardReplicationProgress[];
};

export type ShardedReplicationStatus = {
  enabled: boolean;
  collections: ShardedCollectionStatus[];
  max_lag: number;
  missing_shards: number;
  caught_up: boolean;
  degraded: boolean;
};

export type ReplicationStatus = {
  database: string;
  enabled: boolean;
  origin?: string | null;
  role: string;
  epoch?: number;
  read_only?: boolean;
  lease_valid?: boolean;
  write_url?: string | null;
  head: number;
  paused?: boolean;
  catalog_version?: number;
  routing_epoch?: number;
  shards?: ShardReplicationProgress[];
  sharded?: ShardedReplicationStatus;
  replication?: {
    role?: string;
    paused?: boolean;
    epoch?: number;
    source?: string | null;
    databases?: string[];
    interval_secs?: number;
    bootstrap?: string;
    last_success_unix?: number;
    last_error_unix?: number;
    last_transport_error?: string | null;
    last_apply_error?: string | null;
  };
  applied?: Array<{
    origin: string;
    applied: number;
    source_head: number;
    lag: number;
    epoch?: number;
  }>;
  acks?: Array<{
    node: string;
    seq: number;
    at_ms: number;
    age_seconds: number;
    url?: string | null;
  }>;
  min_ack?: number;
};

function parseShardReplicationProgress(raw: unknown, index: number): ShardReplicationProgress | null {
  const record = recordOf(raw);
  if (!record) return null;
  return {
    database: typeof record.database === 'string' ? record.database : 'default',
    collection: typeof record.collection === 'string' ? record.collection : '',
    shard: numberField(record.shard, index),
    relative: typeof record.relative === 'string' ? record.relative : '',
    origin: typeof record.origin === 'string' ? record.origin : null,
    epoch: numberField(record.epoch),
    head: numberField(record.head),
    applied: numberField(record.applied),
    lag: numberField(record.lag),
    replica_present: record.replica_present !== false,
    catalog_version: numberField(record.catalog_version),
    routing_epoch: numberField(record.routing_epoch),
    state: shardStateOf(record.state),
    index_count: numberField(record.index_count),
  };
}

function parseShardIndexReplicationStatus(raw: unknown): ShardIndexReplicationStatus | null {
  const record = recordOf(raw);
  if (!record || typeof record.name !== 'string') return null;
  return {
    name: record.name,
    unique: record.unique === true,
    shards_present: numberField(record.shards_present),
    shard_total: numberField(record.shard_total),
  };
}

function parseShardedCollectionStatus(raw: unknown): ShardedCollectionStatus | null {
  const record = recordOf(raw);
  if (!record || typeof record.collection !== 'string') return null;
  const shardsRaw = Array.isArray(record.shards) ? record.shards : [];
  const shards = shardsRaw
    .map((item, index) => parseShardReplicationProgress(item, index))
    .filter((item): item is ShardReplicationProgress => item !== null);
  const indexesRaw = Array.isArray(record.indexes) ? record.indexes : [];
  const health = parseShardedHealth(record.health);
  return {
    database: typeof record.database === 'string' ? record.database : 'default',
    collection: record.collection,
    collection_root: typeof record.collection_root === 'string' ? record.collection_root : record.collection,
    catalog_version: numberField(record.catalog_version),
    routing_epoch: numberField(record.routing_epoch),
    ...(optionalNumber(record.map_size) === undefined ? {} : { map_size: optionalNumber(record.map_size) }),
    shard_key: record.shard_key === 'suffix' ? 'suffix' : 'hash',
    state: typeof record.state === 'string' ? record.state : 'unknown',
    shard_count: numberField(record.shard_count, shards.length),
    shards_present: numberField(record.shards_present, shards.filter((shard) => shard.replica_present).length),
    missing_shards: numberField(record.missing_shards, shards.filter((shard) => !shard.replica_present).length),
    failed_shards: numberField(record.failed_shards),
    degraded: record.degraded === true,
    ...(health === undefined ? {} : { health }),
    max_lag: numberField(record.max_lag, shards.reduce((max, shard) => Math.max(max, shard.lag), 0)),
    watermark: numberField(record.watermark),
    caught_up: record.caught_up === true,
    indexes: indexesRaw
      .map(parseShardIndexReplicationStatus)
      .filter((item): item is ShardIndexReplicationStatus => item !== null),
    shards,
  };
}

/**
 * Parse `/v1/replication/status`. The standard fields are passed through, and
 * the optional sharded block is normalised so a missing shard, a lagging shard,
 * a catalog/routing epoch mismatch, or per-shard index metadata is visible to
 * the GUI instead of being silently dropped.
 */
export function parseReplicationStatus(raw: unknown): ReplicationStatus {
  const record = recordOf(raw) ?? {};
  const shardsRaw = Array.isArray(record.shards) ? record.shards : [];
  const shards = shardsRaw
    .map((item, index) => parseShardReplicationProgress(item, index))
    .filter((item): item is ShardReplicationProgress => item !== null);
  const shardedRecord = recordOf(record.sharded);
  const collectionsRaw = Array.isArray(shardedRecord?.collections)
    ? (shardedRecord?.collections as unknown[])
    : [];
  let collections = collectionsRaw
    .map(parseShardedCollectionStatus)
    .filter((item): item is ShardedCollectionStatus => item !== null);
  if (collections.length === 0 && shards.length > 0) {
    // Older daemons expose only the flat shard array. Group it into logical
    // collections so the same panel renders both shapes.
    const grouped = new Map<string, ShardedCollectionStatus>();
    for (const shard of shards) {
      const key = `${shard.database}/${shard.collection}`;
      const existing = grouped.get(key);
      if (existing) {
        existing.shards.push(shard);
        existing.max_lag = Math.max(existing.max_lag, shard.lag);
        continue;
      }
      const parts = shard.relative.split('/');
      grouped.set(key, {
        database: shard.database,
        collection: shard.collection,
        collection_root: parts.slice(0, -1).join('/'),
        catalog_version: shard.catalog_version,
        routing_epoch: shard.routing_epoch,
        shard_key: 'hash',
        state: 'active',
        shard_count: 0,
        shards_present: 0,
        missing_shards: 0,
        failed_shards: 0,
        degraded: false,
        max_lag: shard.lag,
        watermark: 0,
        caught_up: false,
        indexes: [],
        shards: [shard],
      });
    }
    collections = [...grouped.values()];
    for (const collection of collections) {
      collection.shard_count = collection.shards.length;
      collection.shards_present = collection.shards.filter((shard) => shard.replica_present).length;
      collection.missing_shards = collection.shards.filter((shard) => !shard.replica_present).length;
      collection.degraded = collection.max_lag > 0 || collection.missing_shards > 0;
      collection.caught_up = !collection.degraded;
    }
  }
  const maxLag = optionalNumber(shardedRecord?.max_lag) ??
    collections.reduce((max, collection) => Math.max(max, collection.max_lag), 0);
  const missingShards = optionalNumber(shardedRecord?.missing_shards) ??
    collections.reduce((sum, collection) => sum + collection.missing_shards, 0);
  const sharded: ShardedReplicationStatus | undefined =
    shardedRecord || collections.length > 0
      ? {
          enabled: shardedRecord?.enabled === true || collections.length > 0,
          collections,
          max_lag: maxLag,
          missing_shards: missingShards,
          caught_up: maxLag === 0 && missingShards === 0,
          degraded: maxLag > 0 || missingShards > 0 || collections.some((collection) => collection.degraded),
        }
      : undefined;
  return {
    ...(record as ReplicationStatus),
    shards,
    catalog_version: optionalNumber(record.catalog_version) ??
      collections.reduce((max, collection) => Math.max(max, collection.catalog_version), 0),
    routing_epoch: optionalNumber(record.routing_epoch) ??
      collections.reduce((max, collection) => Math.max(max, collection.routing_epoch), 0),
    ...(sharded === undefined ? {} : { sharded }),
  };
}

export type ClusterNode = {
  name: string;
  url: string;
  ok: boolean;
  error?: string;
  status?: ReplicationStatus;
  metrics?: Record<string, any>;
};

export type ClusterStatus = {
  nodes: ClusterNode[];
  generated_at_ms?: number;
  message?: string;
};

export type TestProgress = {
  active: boolean;
  phase: string;
  message?: string;
  loaded?: number;
  total?: number;
  docs_per_second?: number;
  elapsed_seconds?: number;
  nodes_online?: number;
  new_primary?: string;
  epoch?: number;
  written?: number;
  result_file?: string;
  started_at_ms?: number;
  updated_at_ms?: number;
};

export async function testProgress(connection: Connection): Promise<TestProgress | null> {
  try {
    const response = await fetch(endpointFor(connection, '/gui/test/progress'), {
      headers: headers(connection),
    });
    if (!response.ok) return null;
    const payload: any = await response.json();
    return (payload?.progress ?? null) as TestProgress | null;
  } catch {
    return null;
  }
}

export async function clusterStatus(connection: Connection): Promise<ClusterStatus> {
  const response = await fetch(endpointFor(connection, '/gui/cluster/status'), {
    headers: headers(connection),
  });
  let payload: any = null;
  try {
    payload = await response.json();
  } catch {
    throw new ApiError('invalid_response', `HTTP ${response.status}`, response.status);
  }
  if (!response.ok || payload?.ok === false) {
    throw new ApiError('cluster_error', `HTTP ${response.status}`, response.status);
  }
  const nodes = Array.isArray(payload?.nodes) ? payload.nodes : [];
  return {
    ...(payload as ClusterStatus),
    nodes: nodes.map((node: any) => ({
      ...node,
      status: node?.status ? parseReplicationStatus(node.status) : undefined,
    })),
  };
}

export function promoteReplication(
  connection: Connection,
  expectedEpoch: number,
): Promise<Record<string, unknown>> {
  return replicationWrite(connection, '/v1/replication/promote', 'POST', {
    expected_epoch: expectedEpoch,
  });
}

export function demoteReplication(
  connection: Connection,
  expectedEpoch: number,
  role = 'replica',
  successor?: string,
): Promise<Record<string, unknown>> {
  return replicationWrite(connection, '/v1/replication/demote', 'POST', {
    expected_epoch: expectedEpoch,
    role,
    successor: successor || null,
  });
}

export type ReplicationChangeTxn = {
  seq: number;
  origin: string;
  created_at_ms: number;
  changes: Array<{
    collection: string;
    op: string;
    id: string;
    before?: Record<string, unknown> | null;
    after?: Record<string, unknown> | null;
  }>;
};

export async function replicationStatus(connection: Connection): Promise<ReplicationStatus> {
  const raw = await replicationRequest<unknown>(
    connection,
    scopedPath(connection, '/v1/replication/status'),
  );
  return parseReplicationStatus(raw);
}

export type PairingView = {
  code: string;
  name: string;
  databases: string[];
  expires_at_ms: number;
  join_command?: string;
};

export function createReplicaPairing(
  connection: Connection,
  name: string,
  databases: string[],
): Promise<PairingView> {
  return replicationWrite(connection, '/v1/replication/pairings', 'POST', {
    name,
    databases,
  }) as Promise<PairingView>;
}

export function listReplicaPairings(connection: Connection): Promise<{ pending: PairingView[] }> {
  return replicationRequest(connection, '/v1/replication/pairings');
}

export function revokeReplicaPairing(
  connection: Connection,
  code: string,
): Promise<{ revoked: boolean }> {
  return replicationWrite(
    connection,
    `/v1/replication/pairings/${encodeURIComponent(code)}`,
    'DELETE',
    {},
  ) as Promise<{ revoked: boolean }>;
}

export function forgetReplicaAck(connection: Connection, node: string): Promise<unknown> {
  return authRequest(
    connection,
    `/v1/replication/acks/${encodeURIComponent(node)}`,
    'DELETE',
  );
}

export function pauseReplication(connection: Connection): Promise<unknown> {
  return authRequest(connection, '/v1/replication/pause', 'POST', {});
}

export function resumeReplication(connection: Connection): Promise<unknown> {
  return authRequest(connection, '/v1/replication/resume', 'POST', {});
}

export function disconnectReplication(connection: Connection): Promise<unknown> {
  return authRequest(connection, '/v1/replication/disconnect', 'POST', {});
}

export function updateReplicationSource(
  connection: Connection,
  source: string,
  databases: string[],
  intervalSecs: number,
  bootstrap: string,
): Promise<Record<string, unknown>> {
  return replicationWrite(connection, '/v1/replication/source', 'PUT', {
    source,
    databases,
    interval_secs: intervalSecs,
    bootstrap,
  });
}

async function replicationWrite(
  connection: Connection,
  path: string,
  method: string,
  body: Record<string, unknown>,
): Promise<Record<string, unknown>> {
  // Role/source controls are instance-wide; do not database-scope them.
  const response = await fetch(endpointFor(connection, path), {
    method,
    headers: { ...headers(connection), 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
  let payload: any = null;
  try {
    payload = await response.json();
  } catch {
    throw new ApiError('invalid_response', `HTTP ${response.status}`, response.status);
  }
  if (!response.ok || payload?.ok === false) {
    const error = payload?.error ?? {};
    throw new ApiError(
      error.code ?? 'http_error',
      error.message ?? `HTTP ${response.status}`,
      response.status,
    );
  }
  return payload?.result as Record<string, unknown>;
}

export function replicationChanges(
  connection: Connection,
  after = 0,
  limit = 50,
): Promise<{ database: string; after: number; changes: ReplicationChangeTxn[] }> {
  return replicationRequest(
    connection,
    `${scopedPath(connection, '/v1/replication/changes')}?after=${after}&limit=${limit}`,
  );
}

async function replicationRequest<T>(connection: Connection, path: string): Promise<T> {
  const response = await fetch(endpointFor(connection, path), { headers: headers(connection) });
  let payload: any = null;
  try {
    payload = await response.json();
  } catch {
    throw new ApiError('invalid_response', `HTTP ${response.status}`, response.status);
  }
  if (!response.ok || payload?.ok === false) {
    const error = payload?.error ?? {};
    throw new ApiError(
      error.code ?? 'http_error',
      error.message ?? `HTTP ${response.status}`,
      response.status,
    );
  }
  return payload?.result as T;
}

export function errorText(error: unknown): string {
  if (error instanceof ApiError) return `${error.code}: ${error.message}`;
  if (error instanceof Error) return error.message;
  return String(error);
}

export async function watchStream(
  connection: Connection,
  body: Record<string, unknown>,
  onEvent: (event: Record<string, unknown>) => void,
  signal: AbortSignal,
): Promise<void> {
  const response = await fetch(endpointFor(connection, scopedPath(connection, '/v1/watch')), {
    method: 'POST',
    headers: { ...headers(connection), accept: 'application/x-ndjson' },
    body: JSON.stringify(body),
    signal,
  });
  if (!response.ok || !response.body) {
    throw new ApiError('stream_error', `HTTP ${response.status}`, response.status);
  }
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });
    for (;;) {
      const newline = buffer.indexOf('\n');
      if (newline < 0) break;
      const line = buffer.slice(0, newline).trim();
      buffer = buffer.slice(newline + 1);
      if (!line) continue;
      let item: any;
      try {
        item = JSON.parse(line);
      } catch {
        continue;
      }
      if (item.heartbeat || item.stream) continue;
      if (item.error) {
        throw new ApiError(
          item.error.code ?? 'stream_error',
          item.error.message ?? 'stream error',
        );
      }
      onEvent(item as Record<string, unknown>);
    }
  }
}

export async function sessionDefaults(): Promise<{ token: string }> {
  try {
    const response = await fetch('/gui/session', { headers: { accept: 'application/json' } });
    if (!response.ok) return { token: '' };
    const payload = await response.json();
    return { token: typeof payload?.token === 'string' ? payload.token : '' };
  } catch {
    return { token: '' };
  }
}
