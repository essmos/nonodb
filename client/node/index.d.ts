export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

export interface Capabilities {
  schema_version: number;
  server_version: string;
  api: Record<string, Json>;
  features: Record<string, Json>;
  limits: Record<string, Json>;
}

export interface ClientOptions {
  socketPath?: string;
  baseUrl?: string;
  token?: string;
  timeoutMs?: number;
  verify?: boolean;
  clientCert?: string;
  clientKey?: string;
  caCert?: string;
  /** Separate primary endpoint for writes; reads keep using socketPath/baseUrl. */
  writeUrl?: string;
  /** Discover `/readyz.replication.write_url` and retry one write after read_only. */
  autoPrimary?: boolean;
}

export interface QueryOptions {
  comment?: string;
  maxTimeMS?: number;
}

export interface AggregateOptions extends QueryOptions {
  durability?: 'full' | 'relaxed' | 'unsafe';
}

export interface FindOptions extends QueryOptions {
  projection?: Record<string, 0 | 1>;
  sort?: Array<[string, 1 | -1]>;
  skip?: number;
  limit?: number;
  hint?: string | Record<string, 1 | -1>;
}

export interface CursorFindOptions extends FindOptions {
  batchSize?: number;
}

export interface CursorAggregateOptions extends QueryOptions {
  limit?: number;
  batchSize?: number;
}

export interface ShardedCreateOptions {
  shards?: number;
  shardKey?: 'hash' | 'suffix' | Record<string, unknown>;
  mapSize?: number;
  profile?: string;
  columnar?: Record<string, unknown> | null;
  timeseries?: Record<string, unknown> | null;
  ttlSeconds?: number;
}

export interface FindOneOptions extends QueryOptions {
  projection?: Record<string, 0 | 1>;
  hint?: string | Record<string, 1 | -1>;
}

export interface UpdateOptions {
  multi?: boolean;
  upsert?: boolean;
}

export interface IndexOptions {
  unique?: boolean;
  include?: string[];
}

export interface WatchBatch {
  events: any[];
  next: string;
  timed_out: boolean;
  has_more: boolean;
  truncated: boolean;
  oldest: string | null;
}

export interface WatchOptions {
  limit?: number;
  timeoutMs?: number;
  types?: Iterable<string>;
  filter?: Record<string, unknown>;
  projection?: Record<string, unknown>;
  retry?: boolean;
  retryDelayMs?: number;
  maxRetryDelayMs?: number;
}

export type InsertedId = string | { $oid: string };

export interface UpdateResult {
  matched: number;
  modified: number;
  upserted_id: InsertedId | null;
}

export class NonoDBError extends Error {
  code: string;
  statusCode: number;
  oldest?: string | null;
  /** Primary endpoint advertised on `read_only`. */
  writeUrl?: string;
  /** True for the daemon's typed sharded refusal (`unsupported_operation`). */
  readonly isUnsupported: boolean;
}

export class Cursor {
  readonly cursorId: number;
  /** Opaque daemon-minted resume token; identical on single and sharded stores. */
  readonly resumeToken: string | null;
  readonly batchSize?: number;
  nextBatch(): Promise<any[]>;
  close(): Promise<boolean>;
  [Symbol.asyncIterator](): AsyncGenerator<any, void, unknown>;
}

export class NonoDB {
  constructor(options?: ClientOptions | string);
  close(): void;
  health(): Promise<boolean>;
  capabilities(): Promise<Capabilities>;
  exec(payload: Record<string, unknown>): Promise<any>;
  collections(): Promise<string[]>;
  listCollections(): Promise<{ collections: string[]; collection_info: Array<Record<string, any>> }>;
  collectionInfo(name: string): Promise<Record<string, any> | null>;
  shardedInfo(name: string): Promise<Record<string, any>>;
  shardingCapability(coll: string, operation: string): Promise<Record<string, any>>;
  createShardedCollection(name: string, options?: ShardedCreateOptions): Promise<any>;
  /** Create a collection. Storage is columnar by default; `profile` is only
   *  needed for the `vault` and `timeseries` features (legacy `standard` is
   *  accepted but never sent). */
  createCollection(name: string, profile?: string | null, ttlSeconds?: number | null, purgeHistory?: boolean | null, timeseries?: Record<string, unknown> | null, columnar?: Record<string, unknown> | null): Promise<any>;
  getCollectionColumnar(name: string): Promise<any>;
  setCollectionColumnar(name: string, settings: Record<string, unknown>): Promise<any>;
  setCollectionTtl(name: string, ttlSeconds: number | null, purgeHistory?: boolean | null): Promise<any>;
  collectionTtl(name: string): Promise<number | null>;
  sql(query: string, params?: unknown[]): Promise<Record<string, any>[]>;
  explainSql(query: string, params?: unknown[]): Promise<Record<string, any>>;
  batch(ops: Record<string, unknown>[]): Promise<any[]>;
  writeBatch(ops: Record<string, unknown>[]): Promise<any[]>;
  collection(name: string): Collection;
}

export interface BatchEntry {
  ok: boolean;
  result?: any;
  error?: { code: string; message: string; write_url?: string };
}

export class Collection {
  readonly name: string;
  insert(doc: Record<string, unknown>): Promise<InsertedId>;
  insertMany(docs: Iterable<Record<string, unknown>>): Promise<InsertedId[]>;
  update(filter: Record<string, unknown>, update: Record<string, unknown>, options?: UpdateOptions): Promise<number>;
  updateResult(filter: Record<string, unknown>, update: Record<string, unknown>, options?: UpdateOptions): Promise<UpdateResult>;
  delete(filter: Record<string, unknown>, options?: { multi?: boolean }): Promise<number>;
  writeBatch(ops: Record<string, unknown>[]): Promise<any[]>;
  createIndex(fields: string | string[], options?: IndexOptions): Promise<boolean>;
  createFieldIndex(field: string, unique?: boolean): Promise<boolean>;
  dropIndex(field: string): Promise<boolean>;
  listIndexes(): Promise<any[]>;
  lookup(
    by: string | string[],
    values: Iterable<unknown>,
    options?: {
      fields?: string[];
      projection?: Record<string, unknown>;
    },
  ): Promise<Array<any | null>>;
  lookupChunked(
    by: string | string[],
    values: Iterable<unknown>,
    options?: {
      chunkSize?: number;
      fields?: string[];
      projection?: Record<string, unknown>;
    },
  ): Promise<Array<any | null>>;
  lookupJoin(
    foreign: Collection,
    docs: Iterable<Record<string, unknown>>,
    options?: {
      localField: string;
      foreignBy?: string | string[];
      asField?: string;
      fields?: string[];
      projection?: Record<string, unknown>;
      chunkSize?: number;
    },
  ): Promise<Array<Record<string, unknown>>>;
  lookupOne(
    by: string | string[],
    value: unknown,
    options?: {
      fields?: string[];
      projection?: Record<string, unknown>;
    },
  ): Promise<any | null>;
  getMany(ids: Iterable<string>): Promise<any[]>;
  history(id: InsertedId, options?: { limit?: number; includeDocs?: boolean }): Promise<any[]>;
  getVersion(id: InsertedId, version: number): Promise<any | null>;
  createTextIndex(field: string): Promise<boolean>;
  dropTextIndex(field: string): Promise<boolean>;
  listTextIndexes(): Promise<string[]>;
  createFuzzyIndex(field: string): Promise<boolean>;
  dropFuzzyIndex(field: string): Promise<boolean>;
  listFuzzyIndexes(): Promise<string[]>;
  createVectorIndex(field: string, dims: number, metric?: 'cosine' | 'dot' | 'l2'): Promise<boolean>;
  dropVectorIndex(field: string): Promise<boolean>;
  listVectorIndexes(): Promise<Array<{ field: string; dims: number; metric: string; format: number }>>;
  vectorSearch(field: string, vector: number[], options?: { filter?: Record<string, unknown>; skip?: number; limit?: number }): Promise<any[]>;
  search(field: string, query: string, options?: { filter?: Record<string, unknown>; skip?: number; limit?: number }): Promise<any[]>;
  searchAll(options?: {
    mode?: 'lexical' | 'fuzzy' | 'vector' | 'hybrid';
    query?: string;
    fields?: string[];
    vector?: number[];
    vectorField?: string;
    filter?: Record<string, unknown>;
    skip?: number;
    limit?: number;
    maxDistance?: number;
    rrfK?: number;
  }): Promise<any[]>;
  fuzzy(field: string, query: string, options?: { maxDistance?: number; filter?: Record<string, unknown>; limit?: number }): Promise<any[]>;
  watchOnce(after?: string | null, options?: WatchOptions): Promise<WatchBatch>;
  watch(after?: string | null, options?: WatchOptions): AsyncGenerator<any, void, unknown>;
  find(filter?: Record<string, unknown>, options?: FindOptions): Promise<any[]>;
  findOne(filter?: Record<string, unknown>, options?: FindOneOptions): Promise<any | null>;
  count(filter?: Record<string, unknown>, options?: QueryOptions): Promise<number>;
  aggregate(pipeline: Record<string, unknown>[], options?: AggregateOptions): Promise<any[]>;
  findCursor(filter?: Record<string, unknown>, options?: CursorFindOptions): Promise<Cursor>;
  aggregateCursor(pipeline: Record<string, unknown>[], options?: CursorAggregateOptions): Promise<Cursor>;
}
