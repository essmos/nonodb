'use strict';

const fs = require('node:fs');
const http = require('node:http');
const https = require('node:https');

const READ_OPS = new Set([
  'find',
  'find_one',
  'lookup',
  'watch',
  'count',
  'aggregate',
  'cursor_aggregate',
  'cursor_find',
  'get_more',
  'close_cursor',
  'explain',
  'list_indexes',
  'list_collections',
  'list_text_indexes',
  'list_fuzzy_indexes',
  'list_vector_indexes',
  'search',
  'search_all',
  'fuzzy',
  'vector_search',
  'history',
  'get_version',
  'get_collection_ttl',
  'get_collection_history',
  'get_collection_events',
  'list_subscriptions',
  'sql',
  'explain_sql',
  'map_info',
  'sharding_capability',
  'batch',
]);

// Values that name the daemon's columnar storage instead of a feature. They
// are accepted for compatibility but never sent as a `profile`: new
// collections are columnar, so the storage type is not a user choice.
const STORAGE_PROFILES = new Set(['', 'standard', 'columnar']);

/** Map a requested profile to the feature profile sent on the wire. */
function featureProfile(profile, timeseries = null) {
  if (profile === undefined || profile === null) {
    return timeseries !== null ? 'timeseries' : null;
  }
  const value = String(profile).trim().toLowerCase();
  if (STORAGE_PROFILES.has(value)) return null;
  if (value === 'time-series') return 'timeseries';
  return value;
}

/** Error returned by the daemon or by the transport. */
class NonoDBError extends Error {
  constructor(code, message, statusCode = 0, writeUrl = undefined) {
    super(`${code}: ${message}`);
    this.name = 'NonoDBError';
    this.code = code;
    this.message = message;
    this.statusCode = statusCode;
    // Set for read_only: the primary/write endpoint advertised by a replica.
    this.writeUrl = writeUrl;
  }

  /** True for the daemon's typed sharded refusal (`unsupported_operation`). */
  get isUnsupported() {
    return this.code === 'unsupported_operation' || this.code === 'cross_shard';
  }
}

/** Bounded server-side cursor from `findCursor`/`aggregateCursor`.
 *
 * `for await (const doc of cursor)` fetches further batches automatically. The
 * daemon mints the page order and the resume token, so a sharded collection
 * pages exactly like a single store; call `close()` when stopping early. */
class Cursor {
  constructor(db, result, batchSize) {
    this.db = db;
    this.cursorId = result.cursor_id;
    this.resumeToken = result.resume_token ?? null;
    this.batchSize = batchSize;
    this.docs = result.docs ?? [];
    this.hasMore = Boolean(result.has_more);
    this.closed = false;
  }

  static async open(db, payload, batchSize) {
    const result = await db.exec(payload);
    return new Cursor(db, result, batchSize);
  }

  /** Return the next page, or `[]` once the cursor is exhausted. */
  async nextBatch() {
    if (this.docs.length > 0) {
      const docs = this.docs;
      this.docs = [];
      return docs;
    }
    if (!this.hasMore || this.closed) return [];
    const payload = { op: 'get_more', cursor_id: this.cursorId };
    if (this.batchSize != null) payload.batch_size = this.batchSize;
    const result = await this.db.exec(payload);
    this.resumeToken = result.resume_token ?? this.resumeToken;
    this.docs = result.docs ?? [];
    this.hasMore = Boolean(result.has_more) && this.docs.length > 0;
    const docs = this.docs;
    this.docs = [];
    return docs;
  }

  /** Release the server-side cursor. */
  async close() {
    if (this.closed) return false;
    this.closed = true;
    this.docs = [];
    this.hasMore = false;
    const result = await this.db.exec({ op: 'close_cursor', cursor_id: this.cursorId });
    return Boolean(result?.closed);
  }

  async *[Symbol.asyncIterator]() {
    while (true) {
      for (const doc of this.docs) yield doc;
      this.docs = [];
      if (!this.hasMore || this.closed) return;
      const docs = await this.nextBatch();
      if (docs.length === 0) return;
      yield* docs;
    }
  }
}

function envAutoPrimary() {
  return ['1', 'true', 'yes', 'on'].includes(
    (process.env.NONODB_AUTO_PRIMARY ?? '').toLowerCase(),
  );
}

function sqlIsRead(query) {
  if (typeof query !== 'string') return false;
  let text = query.trimStart();
  for (;;) {
    if (text.startsWith('--')) {
      const newline = text.indexOf('\n');
      text = newline < 0 ? '' : text.slice(newline + 1).trimStart();
    } else if (text.startsWith('/*')) {
      const end = text.indexOf('*/', 2);
      text = end < 0 ? '' : text.slice(end + 2).trimStart();
    } else {
      const keyword = text.split(/\s+/, 1)[0]?.toLowerCase();
      return ['select', 'explain', 'show', 'values'].includes(keyword);
    }
  }
}

function aggregateIsWrite(pipeline) {
  return (
    Array.isArray(pipeline) &&
    pipeline.some(
      (stage) =>
        stage !== null &&
        typeof stage === 'object' &&
        ('$out' in stage || '$merge' in stage),
    )
  );
}

function isWritePayload(payload) {
  if (payload?.op === 'batch') {
    return (payload.ops ?? []).some((item) => isWritePayload(item));
  }
  if (payload?.op === 'sql') return !sqlIsRead(payload.query);
  if (payload?.op === 'aggregate') return aggregateIsWrite(payload.pipeline);
  return !READ_OPS.has(payload?.op);
}

function envVerify() {
  const value = (process.env.NONODB_TLS_VERIFY ?? '1').toLowerCase();
  return !['0', 'false', 'no'].includes(value);
}

function envTimeoutMs() {
  const seconds = Number(process.env.NONODB_TIMEOUT ?? '10');
  return Number.isFinite(seconds) && seconds > 0 ? seconds * 1000 : 10000;
}

/**
 * Thin async client for nonodb.
 *
 * With `socketPath` (or `NONODB_SOCK`) it uses a Unix domain socket. With
 * `baseUrl` (or `NONODB_URL`) it uses HTTP over TCP/TLS.
 */
class NonoDB {
  constructor(options = {}) {
    if (typeof options === 'string') options = { socketPath: options };

    this.token = options.token ?? process.env.NONODB_TOKEN ?? '';
    this.database = (options.database ?? process.env.NONODB_DB ?? 'default').trim() || 'default';
    this.writeBaseUrl = (options.writeUrl ?? process.env.NONODB_WRITE_URL ?? '')
      .replace(/\/+$/, '');
    this.autoPrimary = options.autoPrimary ?? envAutoPrimary();
    this.timeoutMs = options.timeoutMs ?? envTimeoutMs();
    this.verify = options.verify ?? envVerify();
    this.vaultHeaders = options.vaultHeaders ?? null;
    this.clientCert = options.clientCert ?? process.env.NONODB_TLS_CLIENT_CERT;
    this.clientKey = options.clientKey ?? process.env.NONODB_TLS_CLIENT_KEY;
    this.caCert = options.caCert ?? process.env.NONODB_TLS_CA;
    if (!!this.clientCert !== !!this.clientKey) {
      throw new Error('NONODB_TLS_CLIENT_CERT and NONODB_TLS_CLIENT_KEY must be set together');
    }
    this.tlsData = null;

    const baseUrl = options.baseUrl ?? (options.socketPath ? undefined : process.env.NONODB_URL);
    if (baseUrl) {
      this.baseUrl = baseUrl.replace(/\/+$/, '');
      this.socketPath = undefined;
    } else {
      this.baseUrl = 'http://localhost';
      this.socketPath =
        options.socketPath ??
        process.env.NONODB_SOCK ??
        (process.platform === 'win32' ? undefined : '/run/nonodb.sock');
      if (!this.socketPath) {
        this.baseUrl = (process.env.NONODB_URL ?? 'http://127.0.0.1:7878').replace(/\/+$/, '');
      }
    }
    this.closed = false;
  }

  close() {
    this.closed = true;
  }

  /** Check GET /healthz. */
  async health() {
    try {
      const body = await this._request('GET', '/healthz');
      return body?.ok === true;
    } catch {
      return false;
    }
  }

  /** Read the daemon's public versioned capabilities. */
  async capabilities() {
    return this._request('GET', '/v1/capabilities');
  }

  /** Execute an arbitrary /v1/exec payload and return its `result`. */
  async exec(payload) {
    if (this.closed) throw new NonoDBError('closed', 'client is closed');
    const isWrite = isWritePayload(payload);
    const attempts = isWrite ? 1 : 3;
    let lastError;
    let redirected = false;
    for (let attempt = 0; attempt < attempts; attempt += 1) {
      const target = isWrite ? await this._writeTarget() : null;
      try {
        const body = await this._request('POST', '/v1/exec', payload, target);
        if (body?.ok !== true) {
          const error = body?.error ?? {};
          throw new NonoDBError(
            error.code ?? 'error',
            error.message ?? '',
            0,
            error.write_url,
          );
        }
        return body.result ?? null;
      } catch (error) {
        if (
          isWrite &&
          error instanceof NonoDBError &&
          error.code === 'read_only' &&
          error.writeUrl &&
          !redirected &&
          (this.autoPrimary || Boolean(this.writeBaseUrl)) &&
          error.writeUrl.replace(/\/+$/, '') !== (target?.baseUrl ?? this.baseUrl)
        ) {
          this.writeBaseUrl = error.writeUrl.replace(/\/+$/, '');
          redirected = true;
          attempt -= 1;
          continue;
        }
        if (
          error instanceof NonoDBError &&
          error.code === 'connection' &&
          !isWrite &&
          attempt + 1 < attempts
        ) {
          lastError = error;
          await new Promise((resolve) => setTimeout(resolve, 10 * (attempt + 1)));
          continue;
        }
        throw error;
      }
    }
    throw lastError;
  }

  async _discoverWriteUrl() {
    try {
      const body = await this._request('GET', '/readyz');
      const url = body?.replication?.write_url ?? body?.write_url;
      return typeof url === 'string' ? url.replace(/\/+$/, '') : '';
    } catch {
      return '';
    }
  }

  async _writeTarget() {
    if (!this.writeBaseUrl && this.autoPrimary) {
      const url = await this._discoverWriteUrl();
      if (url) this.writeBaseUrl = url;
    }
    if (this.writeBaseUrl) {
      return { baseUrl: this.writeBaseUrl, socketPath: undefined };
    }
    return { baseUrl: this.baseUrl, socketPath: this.socketPath };
  }

  async _request(method, path, body, target = null) {
    const baseUrl = target?.baseUrl ?? this.baseUrl;
    const socketPath = target ? target.socketPath : this.socketPath;
    const payload = body === undefined ? undefined : Buffer.from(JSON.stringify(body));
    const headers = {};
    if (payload) {
      headers['content-type'] = 'application/json';
      headers['content-length'] = String(payload.length);
    }
    if (this.token) headers.authorization = `Bearer ${this.token}`;
    if (this.vaultHeaders) Object.assign(headers, this.vaultHeaders);

    const dataPath =
      path.startsWith('/v1/') && this.database !== 'default'
        ? `/${encodeURIComponent(this.database)}${path}`
        : path;
    const url = new URL(dataPath, baseUrl);
    const useTls = !socketPath && url.protocol === 'https:';
    const transport = useTls ? https : http;
    const options = {
      method,
      path: `${url.pathname}${url.search}`,
      headers,
      timeout: this.timeoutMs,
    };
    if (socketPath) {
      options.socketPath = socketPath;
      options.host = 'localhost';
    } else {
      options.hostname = url.hostname;
      options.port = url.port || (useTls ? 443 : 80);
      options.rejectUnauthorized = this.verify;
      if (useTls) {
        if (this.tlsData === null) {
          this.tlsData = {};
          if (this.clientCert) this.tlsData.cert = fs.readFileSync(this.clientCert);
          if (this.clientKey) this.tlsData.key = fs.readFileSync(this.clientKey);
          if (this.caCert) this.tlsData.ca = fs.readFileSync(this.caCert);
        }
        Object.assign(options, this.tlsData);
      }
    }

    return new Promise((resolve, reject) => {
      const request = transport.request(options, (response) => {
        const chunks = [];
        response.on('data', (chunk) => chunks.push(chunk));
        response.on('error', (error) =>
          reject(new NonoDBError('connection', error.message)),
        );
        response.on('end', () => {
          const raw = Buffer.concat(chunks).toString('utf8');
          let parsed;
          try {
            parsed = raw ? JSON.parse(raw) : {};
          } catch {
            reject(
              new NonoDBError(
                'invalid_response',
                `HTTP ${response.statusCode}: ${raw.slice(0, 200)}`,
                response.statusCode,
              ),
            );
            return;
          }
          if (response.statusCode < 200 || response.statusCode >= 300) {
            const error = parsed?.error ?? {};
            reject(
              new NonoDBError(
                error.code ?? 'http_error',
                error.message ?? `HTTP ${response.statusCode}`,
                response.statusCode,
                error.write_url ?? response.headers.location,
              ),
            );
            return;
          }
          resolve(parsed);
        });
      });
      request.on('timeout', () => request.destroy(new Error('request timeout')));
      request.on('error', (error) => reject(new NonoDBError('connection', error.message)));
      if (payload) request.write(payload);
      request.end();
    });
  }

  /** Return a clone that sends vault encryption headers on every request. */
  vault(tenant, keyId, key) {
    const clone = Object.create(NonoDB.prototype);
    Object.assign(clone, this);
    clone.vaultHeaders = {
      'x-nonodb-tenant': tenant,
      'x-nonodb-key-id': keyId,
      'x-nonodb-key': key,
    };
    return clone;
  }

  /** Create a collection explicitly.
   *
   * New collections are columnar; no storage profile is sent unless a feature
   * needs one. `profile` exists for `vault` and `timeseries` only: the legacy
   * `standard`/`columnar` values are accepted but never sent.
   */
  async createCollection(name, profile = null, ttlSeconds = null, purgeHistory = null, timeseries = null, columnar = null) {
    const req = { op: 'create_collection', coll: name };
    const resolved = featureProfile(profile, timeseries);
    if (resolved !== null) req.profile = resolved;
    if (ttlSeconds !== null) req.ttl_seconds = ttlSeconds;
    if (purgeHistory !== null) req.ttl_purge_history = purgeHistory;
    if (timeseries !== null) req.timeseries = timeseries;
    if (columnar !== null) req.columnar = columnar;
    return this.exec(req);
  }

  /** Read columnar settings and bucket statistics. */
  async getCollectionColumnar(name) {
    return this.exec({ op: 'get_collection_columnar', coll: name });
  }

  /** Replace columnar bucket/compression settings. */
  async setCollectionColumnar(name, settings) {
    return this.exec({ op: 'set_collection_columnar', coll: name, settings });
  }

  /** Set or clear a collection's default document TTL. */
  async setCollectionTtl(name, ttlSeconds, purgeHistory = null) {
    const req = { op: 'set_collection_ttl', coll: name, ttl_seconds: ttlSeconds };
    if (purgeHistory !== null) req.purge_history = purgeHistory;
    return this.exec(req);
  }

  /** Read a collection's default document TTL. */
  async collectionTtl(name) {
    const result = await this.exec({ op: 'get_collection_ttl', coll: name });
    return result?.ttl_seconds ?? null;
  }

  /** Set a collection's revision history retention. Zero disables it. */
  async setCollectionHistory(name, maxVersions) {
    return this.exec({
      op: 'set_collection_history',
      coll: name,
      max_versions: maxVersions,
    });
  }

  /** Read a collection's revision history retention. Zero means disabled. */
  async collectionHistory(name) {
    const result = await this.exec({ op: 'get_collection_history', coll: name });
    return result?.max_versions ?? 0;
  }

  /** Enable or disable automatic change events for a collection. */
  async setCollectionEvents(name, enabled, fields = []) {
    return this.exec({
      op: 'set_collection_events',
      coll: name,
      enabled: Boolean(enabled),
      fields,
    });
  }

  /** Read automatic change-event settings for a collection. */
  async collectionEvents(name) {
    return this.exec({ op: 'get_collection_events', coll: name });
  }

  /** Create or replace a conditional subscription on a collection. */
  async createSubscription(coll, subscription) {
    return this.exec({ ...subscription, op: 'create_subscription', coll });
  }

  async renewSubscription(coll, name, leaseSeconds) {
    const payload = { op: 'renew_subscription', coll, name };
    if (leaseSeconds != null) payload.lease_seconds = leaseSeconds;
    const result = await this.exec(payload);
    return result.subscription ?? null;
  }

  async deleteSubscription(coll, name) {
    const result = await this.exec({ op: 'delete_subscription', coll, name });
    return result.deleted;
  }

  async listSubscriptions(coll) {
    const result = await this.exec({ op: 'list_subscriptions', coll });
    return result.subscriptions ?? [];
  }

  /** List collection names. */
  async collections() {
    const result = await this.exec({ op: 'list_collections' });
    return result?.collections ?? [];
  }

  /** Full `list_collections` result: names plus one `collection_info` per collection. */
  async listCollections() {
    return this.exec({ op: 'list_collections' });
  }

  /** Metadata for one collection (`sharded`, `shard_count`, `profile`, ...). */
  async collectionInfo(name) {
    const result = await this.listCollections();
    return (result?.collection_info ?? []).find((entry) => entry.name === name) ?? null;
  }

  /** Sharding metadata only; `{sharded: false}` for a single-store collection. */
  async shardedInfo(name) {
    const info = await this.collectionInfo(name);
    if (info === null) throw new NonoDBError('not_found', `collection ${name} does not exist`);
    const out = {};
    for (const key of [
      'sharded',
      'shard_count',
      'shard_key',
      'catalog_version',
      'routing_epoch',
      'health',
    ]) {
      if (key in info) out[key] = info[key];
    }
    return out;
  }

  /** Ask whether one operation is supported on a sharded collection.
   * Rejects with `unsupported_operation` exactly like the real call. */
  async shardingCapability(coll, operation) {
    return this.exec({ op: 'sharding_capability', coll, operation });
  }

  /** Create a logical sharded collection.
   *
   * Sharding is an explicit scale-out mode, not a storage choice: no profile is
   * sent unless `timeseries` settings need one. The daemon routes each `_id` to
   * one shard, so clients keep writing to the same single endpoint. */
  async createShardedCollection(name, options = {}) {
    const {
      shards = 10,
      shardKey = 'hash',
      mapSize,
      profile = null,
      columnar,
      timeseries,
      ttlSeconds,
    } = options;
    const sharded = { shards, shard_key: shardKey };
    if (mapSize !== undefined) sharded.map_size = mapSize;
    const payload = { op: 'create_collection', coll: name, sharded };
    const resolved = featureProfile(profile, timeseries);
    if (resolved !== null) payload.profile = resolved;
    if (columnar !== undefined) payload.columnar = columnar;
    if (timeseries !== undefined) payload.timeseries = timeseries;
    if (ttlSeconds !== undefined) payload.ttl_seconds = ttlSeconds;
    return this.exec(payload);
  }

  /** Execute read-only operations in one LMDB transaction. */
  /**
   * Run a read-only SQL SELECT and return its rows.
   * Parameters are positional and may use `?` or `$1` placeholders.
   */
  async sql(query, params = []) {
    const result = await this.exec({ op: 'sql', query, params });
    return result.results ?? [];
  }

  /** Explain a read-only SQL SELECT. */
  async explainSql(query, params = []) {
    return this.exec({ op: 'explain_sql', query, params });
  }

  async batch(ops) {
    const result = await this.exec({ op: 'batch', ops });
    return result?.results ?? [];
  }

  /** Execute writes atomically: all operations commit or none do. */
  async writeBatch(ops) {
    const result = await this.exec({ op: 'write_batch', ops });
    return result?.results ?? [];
  }

  /** Return a handle for one collection. */
  collection(name) {
    return new Collection(this, name);
  }
}

class Collection {
  constructor(db, name) {
    this.db = db;
    this.name = name;
  }

  async insert(doc) {
    const result = await this.db.exec({ op: 'insert', coll: this.name, doc });
    return result.inserted_id;
  }

  async insertMany(docs) {
    const result = await this.db.exec({
      op: 'insert_many',
      coll: this.name,
      docs: Array.from(docs),
    });
    return result.inserted_ids ?? [];
  }

  async update(filter, update, { multi = false, upsert = false } = {}) {
    return (await this.updateResult(filter, update, { multi, upsert })).modified;
  }

  async updateResult(filter, update, { multi = false, upsert = false } = {}) {
    return this.db.exec({
      op: 'update',
      coll: this.name,
      filter,
      update,
      multi,
      upsert,
    });
  }

  async delete(filter, { multi = false } = {}) {
    const result = await this.db.exec({
      op: 'delete',
      coll: this.name,
      filter,
      multi,
    });
    return result.deleted;
  }

  /** Atomically write several operations in this collection. */
  async writeBatch(ops) {
    return this.db.writeBatch(
      ops.map((op) => ({ coll: this.name, ...op })),
    );
  }

  async createIndex(fields, { unique = false, include = [] } = {}) {
    if (typeof fields === 'string') fields = [fields];
    await this.db.exec({
      op: 'create_index',
      coll: this.name,
      fields,
      unique,
      include,
    });
    return true;
  }

  async createFieldIndex(field, unique = false) {
    return this.createIndex([field], { unique });
  }

  async dropIndex(field) {
    const result = await this.db.exec({
      op: 'drop_index',
      coll: this.name,
      field,
    });
    return result.dropped;
  }

  async listIndexes() {
    const result = await this.db.exec({ op: 'list_indexes', coll: this.name });
    return result.indexes ?? [];
  }

  /**
   * Ordered point lookups by `_id` or a unique index.
   * `by` is one field name or an array of fields for a compound unique index.
   * For compound lookups each value must be an array with the same length.
   * Missing values produce `null`. `fields` is an inclusive projection and can
   * be served from a covering index. `projection` accepts a normal flat
   * projection (including `_id: 0`) and cannot be combined with `fields`.
   */
  async lookup(by, values, { fields, projection } = {}) {
    if (fields !== undefined && projection !== undefined) {
      throw new Error('lookup accepts either fields or projection, not both');
    }
    const payload = {
      op: 'lookup',
      coll: this.name,
      by: Array.isArray(by) ? Array.from(by) : by,
      values: Array.from(values),
    };
    if (fields !== undefined) {
      payload.fields = Array.from(fields);
    }
    if (projection !== undefined) {
      payload.projection = projection;
    }
    const result = await this.db.exec(payload);
    return result.results ?? [];
  }

  /**
   * Ordered lookups split into bounded requests. The concatenated result has
   * the same length and order as `values`, with `null` for missing keys.
   */
  async lookupChunked(by, values, { chunkSize = 1000, fields, projection } = {}) {
    if (!Number.isInteger(chunkSize) || chunkSize < 1 || chunkSize > 10000) {
      throw new Error('chunkSize must be an integer between 1 and 10000');
    }
    const pending = Array.from(values);
    const results = [];
    for (let start = 0; start < pending.length; start += chunkSize) {
      results.push(
        ...(await this.lookup(by, pending.slice(start, start + chunkSize), {
          fields,
          projection,
        })),
      );
    }
    return results;
  }

  /**
   * Attach matching foreign documents to local documents.
   *
   * Keys are read from `localField` and looked up with `lookupChunked`. The
   * returned array preserves input order and length. Missing keys and keys
   * without a match receive `null` in `asField`. Input documents are copied,
   * not modified.
   */
  async lookupJoin(
    foreign,
    docs,
    {
      localField,
      foreignBy = '_id',
      asField = 'joined',
      fields,
      projection,
      chunkSize = 1000,
    } = {},
  ) {
    if (typeof localField !== 'string' || localField.length === 0) {
      throw new Error('localField must be a non-empty string');
    }
    if (typeof asField !== 'string' || asField.length === 0) {
      throw new Error('asField must be a non-empty string');
    }
    if (
      docs === null ||
      typeof docs !== 'object' ||
      typeof docs[Symbol.iterator] !== 'function'
    ) {
      throw new Error('lookupJoin docs must be an iterable of objects');
    }
    const rows = [];
    const keys = [];
    for (const doc of docs) {
      if (doc === null || typeof doc !== 'object' || Array.isArray(doc)) {
        throw new Error('lookupJoin documents must be objects');
      }
      rows.push({ ...doc });
      keys.push(Object.prototype.hasOwnProperty.call(doc, localField) ? doc[localField] : null);
    }
    const matches = await foreign.lookupChunked(foreignBy, keys, {
      chunkSize,
      fields,
      projection,
    });
    rows.forEach((row, index) => {
      row[asField] = matches[index] ?? null;
    });
    return rows;
  }

  /** Return one document by `_id` or a unique index. */
  async lookupOne(by, value, options = {}) {
    const [document] = await this.lookup(by, [value], options);
    return document ?? null;
  }

  async getMany(ids) {
    const results = await this.lookup('_id', ids);
    return results.filter((document) => document != null);
  }

  /** List document revisions, newest first. History must be enabled on the daemon. */
  async history(id, { limit = 50, includeDocs = false } = {}) {
    const result = await this.db.exec({
      op: 'history',
      coll: this.name,
      id,
      limit,
      include_docs: includeDocs,
    });
    return result.revisions ?? [];
  }

  /** Read one exact revision, or null if it is not available. */
  async getVersion(id, version) {
    return this.db.exec({
      op: 'get_version',
      coll: this.name,
      id,
      version,
    });
  }

  async createTextIndex(field) {
    await this.db.exec({ op: 'create_text_index', coll: this.name, field });
    return true;
  }

  async dropTextIndex(field) {
    const result = await this.db.exec({
      op: 'drop_text_index',
      coll: this.name,
      field,
    });
    return result.dropped;
  }

  async listTextIndexes() {
    const result = await this.db.exec({
      op: 'list_text_indexes',
      coll: this.name,
    });
    return result.text_indexes ?? [];
  }

  async createFuzzyIndex(field) {
    await this.db.exec({ op: 'create_fuzzy_index', coll: this.name, field });
    return true;
  }

  async dropFuzzyIndex(field) {
    const result = await this.db.exec({
      op: 'drop_fuzzy_index',
      coll: this.name,
      field,
    });
    return result.dropped;
  }

  async listFuzzyIndexes() {
    const result = await this.db.exec({
      op: 'list_fuzzy_indexes',
      coll: this.name,
    });
    return result.fuzzy_indexes ?? [];
  }

  async createVectorIndex(field, dims, metric = 'cosine') {
    await this.db.exec({
      op: 'create_vector_index',
      coll: this.name,
      field,
      dims,
      metric,
    });
    return true;
  }

  async dropVectorIndex(field) {
    const result = await this.db.exec({
      op: 'drop_vector_index',
      coll: this.name,
      field,
    });
    return result.dropped;
  }

  async listVectorIndexes() {
    const result = await this.db.exec({
      op: 'list_vector_indexes',
      coll: this.name,
    });
    return result.vector_indexes ?? [];
  }

  /** Exact vector search. Results contain `_distance`, lowest first. */
  async vectorSearch(
    field,
    vector,
    { filter = {}, skip = 0, limit = 10 } = {},
  ) {
    const result = await this.db.exec({
      op: 'vector_search',
      coll: this.name,
      field,
      vector,
      filter,
      skip,
      limit,
    });
    return result.results ?? [];
  }

  /** BM25 full-text search. Results contain `_score`, highest first. */
  async search(field, query, { filter = {}, skip = 0, limit = 10 } = {}) {
    const result = await this.db.exec({
      op: 'search',
      coll: this.name,
      field,
      query,
      filter,
      skip,
      limit,
    });
    return result.results ?? [];
  }

  /** Unified lexical/fuzzy/vector/hybrid search with RRF scores. */
  async searchAll({
    mode = 'lexical',
    query = undefined,
    fields = undefined,
    vector = undefined,
    vectorField = undefined,
    filter = {},
    skip = 0,
    limit = 10,
    maxDistance = undefined,
    rrfK = undefined,
  } = {}) {
    const payload = {
      op: 'search_all',
      coll: this.name,
      mode,
      filter,
      skip,
      limit,
    };
    if (query !== undefined) payload.query = query;
    if (fields !== undefined) payload.fields = fields;
    if (vector !== undefined) payload.vector = vector;
    if (vectorField !== undefined) payload.vector_field = vectorField;
    if (maxDistance !== undefined) payload.max_distance = maxDistance;
    if (rrfK !== undefined) payload.rrf_k = rrfK;
    const result = await this.db.exec(payload);
    return result.results ?? [];
  }

  /** Fuzzy search. Results contain `_distance`, lowest first. */
  async fuzzy(
    field,
    query,
    { maxDistance = 2, filter = {}, limit = 10 } = {},
  ) {
    const result = await this.db.exec({
      op: 'fuzzy',
      coll: this.name,
      field,
      query,
      max_distance: maxDistance,
      filter,
      limit,
    });
    return result.results ?? [];
  }

  /** Find documents. `options` accepts projection, sort, skip and limit. */
  /** One long-poll batch from an append-only event collection. */
  async watchOnce(after = null, {
    limit = 100,
    timeoutMs = 1000,
    types,
    filter,
    projection,
  } = {}) {
    const payload = {
      op: 'watch',
      coll: this.name,
      limit,
      timeout_ms: timeoutMs,
    };
    if (after) payload.after = after;
    if (types != null) payload.types = Array.from(types);
    if (filter != null) payload.filter = filter;
    if (projection != null) payload.projection = projection;
    return this.db.exec(payload);
  }

  /**
   * Async generator over an append-only event collection.
   *
   * Reconnects after transport errors with exponential backoff. Throws
   * `stream_truncated` when the resume cursor is older than retained events.
   */
  async *watch(after = null, {
    limit = 100,
    timeoutMs = 1000,
    types,
    filter,
    projection,
    retry = true,
    retryDelayMs = 1000,
    maxRetryDelayMs = 30000,
  } = {}) {
    let cursor = after;
    let delay = Math.max(1, retryDelayMs);
    for (;;) {
      try {
        const batch = await this.watchOnce(cursor, {
          limit,
          timeoutMs,
          types,
          filter,
          projection,
        });
        if (batch.truncated) {
          const error = new NonoDBError(
            'stream_truncated',
            `events before ${batch.oldest ?? cursor} are no longer retained`,
          );
          error.oldest = batch.oldest ?? null;
          throw error;
        }
        for (const event of batch.events ?? []) yield event;
        cursor = batch.next || cursor;
        delay = Math.max(1, retryDelayMs);
      } catch (error) {
        if (
          !retry ||
          !(error instanceof NonoDBError) ||
          error.code !== 'connection'
        ) {
          throw error;
        }
        await new Promise((resolve) => setTimeout(resolve, delay));
        delay = Math.min(maxRetryDelayMs, delay * 2);
      }
    }
  }

  async find(
    filter = {},
    { projection, sort, skip = 0, limit, comment, maxTimeMS, hint } = {},
  ) {
    const payload = {
      op: 'find',
      coll: this.name,
      filter,
      skip,
    };
    if (projection !== undefined) payload.projection = projection;
    if (sort !== undefined) payload.sort = sort;
    if (limit !== undefined) payload.limit = limit;
    if (comment !== undefined) payload.comment = comment;
    if (maxTimeMS !== undefined) payload.max_time_ms = maxTimeMS;
    if (hint !== undefined) payload.hint = hint;
    return this.db.exec(payload);
  }

  async findOne(
    filter = {},
    { projection, comment, maxTimeMS, hint } = {},
  ) {
    const payload = { op: 'find_one', coll: this.name, filter };
    if (projection !== undefined) payload.projection = projection;
    if (comment !== undefined) payload.comment = comment;
    if (maxTimeMS !== undefined) payload.max_time_ms = maxTimeMS;
    if (hint !== undefined) payload.hint = hint;
    const result = await this.db.exec(payload);
    return result ?? null;
  }

  async count(filter = {}, { comment, maxTimeMS } = {}) {
    const payload = { op: 'count', coll: this.name, filter };
    if (comment !== undefined) payload.comment = comment;
    if (maxTimeMS !== undefined) payload.max_time_ms = maxTimeMS;
    const result = await this.db.exec(payload);
    return result.count;
  }

  /** Run an aggregation pipeline. A terminal `$out`/`$merge` performs a write. */
  async aggregate(pipeline, { comment, maxTimeMS, durability } = {}) {
    const payload = {
      op: 'aggregate',
      coll: this.name,
      pipeline,
    };
    if (comment !== undefined) payload.comment = comment;
    if (maxTimeMS !== undefined) payload.max_time_ms = maxTimeMS;
    if (durability !== undefined) payload.durability = durability;
    const result = await this.db.exec(payload);
    return result.results ?? [];
  }

  /** Open a keyset cursor. Sort must be empty or a single `_id` field. */
  async findCursor(
    filter = {},
    { projection, sort, skip = 0, limit, batchSize, comment, maxTimeMS, hint } = {},
  ) {
    const payload = { op: 'cursor_find', coll: this.name, filter, skip };
    if (projection !== undefined) payload.projection = projection;
    if (sort !== undefined) payload.sort = sort;
    if (limit !== undefined) payload.limit = limit;
    if (comment !== undefined) payload.comment = comment;
    if (maxTimeMS !== undefined) payload.max_time_ms = maxTimeMS;
    if (hint !== undefined) payload.hint = hint;
    if (batchSize !== undefined) payload.batch_size = batchSize;
    return Cursor.open(this.db, payload, batchSize);
  }

  /** Open a cursor over an optional leading `$match` and document-local stages. */
  async aggregateCursor(
    pipeline,
    { limit, batchSize, comment, maxTimeMS } = {},
  ) {
    const payload = { op: 'cursor_aggregate', coll: this.name, pipeline };
    if (limit !== undefined) payload.limit = limit;
    if (batchSize !== undefined) payload.batch_size = batchSize;
    if (comment !== undefined) payload.comment = comment;
    if (maxTimeMS !== undefined) payload.max_time_ms = maxTimeMS;
    return Cursor.open(this.db, payload, batchSize);
  }
}

module.exports = { NonoDB, NonoDBError, Collection, Cursor };
