# nonodb-client (Node.js)

Zero-dependency async client for [`nonodb`](../../README.md). Requires Node 18+.

```bash
npm install /path/to/nonodb/client/node
```

```js
const { NonoDB } = require('nonodb-client');

const db = new NonoDB(); // NONODB_SOCK on Unix, NONODB_URL on Windows
const users = db.collection('users');

// `id` is a string, or { $oid: '...' } for ObjectId ids.
const id = await users.insert({ name: 'Ada', age: 36 });
const adults = await users.find(
  { age: { $gte: 18 } },
  { sort: [['age', -1]], limit: 10 },
);
console.log(id, adults);
db.close();
```

TCP/TLS:

```js
const db = new NonoDB({
  baseUrl: 'https://127.0.0.1:7878',
  token: 'secret',
  verify: true,
  caCert: '/etc/nonodb/ca.crt',
  clientCert: '/etc/nonodb/client.crt',
  clientKey: '/etc/nonodb/client.key',
});
```

The same values are read from `NONODB_TLS_CA`, `NONODB_TLS_CLIENT_CERT`, and
`NONODB_TLS_CLIENT_KEY`.

## Databases

One daemon can host several independent databases. Pass `database`, or set
`NONODB_DB`; the default is `default`:

```js
const db = new NonoDB({
  socketPath: '/run/nonodb.sock',
  database: 'app1',
});
```

See [Multiple databases](../../docs/multi-database.md).

`find`/`findOne` accept `comment`, `maxTimeMS`, and `hint`; `count` and
`aggregate` accept `comment` and `maxTimeMS`. `aggregate` also accepts
`durability`, and a terminal `$out`/`$merge` stage is routed as a write.

See [docs/clients.md](../../docs/clients.md) for the full client guide. Run
`NONODB_SOCK=/run/nonodb.sock node smoke_test.js` against a daemon for an
end-to-end check.

## Document history

Enable history per collection with `set_collection_history(coll, max_versions)`, then use `history()` and
`getVersion()` on a collection.

## Document TTL

```js
await db.createCollection('sessions', null, 86400);
await db.setCollectionTtl('sessions', 3600);
const ttl = await db.collectionTtl('sessions');
```

Documents use the reserved `_ttl` field for a per-document override. See
[Document TTL](../../docs/ttl.md).

## Collection storage

New collections are columnar; the storage type is not a choice. Pass no
profile (or `null`) and optionally tune buckets:

```js
await db.createCollection('events', null, null, null, null, {
  bucket_max_docs: 512,
  compression: 'balanced',
});
await db.getCollectionColumnar('events');
await db.setCollectionColumnar('events', { compression: 'max' });
```

`profile` is only for features: `'vault'` and `'timeseries'`. The legacy
`'standard'`/`'columnar'` values are accepted but send no storage profile.
Existing standard collections still work and are migrated offline with
`nonodb-cli migrate-collection`.
See [Columnar collections](../../docs/columnar.md).

## Aggregation

Use `aggregate()` for reporting pipelines. A terminal `$out`/`$merge` stage
writes through the primary:

```js
const rows = await users.aggregate([
  { $match: { active: true } },
  { $group: { _id: '$tenant', total: { $sum: '$amount' } } },
  { $sort: { total: -1 } },
  { $limit: 10 },
]);
```

## SQL

```js
const rows = await db.sql(
  'SELECT name, age FROM users WHERE age >= $1 ORDER BY age DESC LIMIT 10',
  [18],
);
```

SQL supports `SELECT`, `INSERT`, `UPDATE`, and `DELETE` over one collection. `db.explainSql(query, params)`
returns the selected `SELECT` plan. See [SQL queries](../../docs/sql.md).

## Batch lookups

```js
await articles.createIndex(['slug'], {
  unique: true,
  include: ['title', 'status'],
});

const documents = await articles.lookup(
  'slug',
  ['async-rust', 'missing', 'lmdb'],
  { fields: ['title', 'status'] },
);
const article = await articles.lookupOne('slug', 'async-rust', {
  projection: { title: 1, _id: 0 },
});
const byId = await articles.getMany(['a', 'b', 'missing']);

await articles.createIndex(['tenant_id', 'slug'], { unique: true });
const rows = await articles.lookup(
  ['tenant_id', 'slug'],
  [['acme', 'async-rust'], ['other', 'async-rust'], ['acme', 'missing']],
);
```

Results preserve input order and use `null` for missing keys. A non-`_id` lookup
requires a unique index with matching field order; compound values are arrays.
`projection` cannot be combined with `fields`, and the result budget is capped
at 64 MiB. See [Batch lookups](../../docs/clients.md#batch-lookups).

## Vector search

```js
const articles = db.collection('articles');
const queryVector = [0.12, -0.03, 0.44];

await articles.createVectorIndex('embedding', 3, 'cosine');
await articles.insert({ title: 'Async Rust', embedding: queryVector });

const hits = await articles.vectorSearch('embedding', queryVector, {
  filter: { published: true },
  skip: 0,
  limit: 10,
});
const indexes = await articles.listVectorIndexes();
await articles.dropVectorIndex('embedding');
```

`_distance` is lower-is-better. Search is exact by default; an optional IVF
sidecar accelerates unfiltered queries. Missing or wrong-length vectors are
skipped. See [Vector search](../../docs/clients.md#vector-search)
for common semantics and the other clients.

## Sharded collections

```js
await db.createShardedCollection('events', { shards: 10, shardKey: 'hash' });
const info = await db.collectionInfo('events');
assert.equal(info.sharded, true);

const cursor = await db.collection('events').findCursor({}, { batchSize: 500 });
for await (const doc of cursor) consume(doc);
await cursor.close();
```

The daemon routes `_id` to one shard and merges reads, so the client keeps one
endpoint. `err instanceof NonoDBError && err.isUnsupported` is the typed
sharded refusal. `listCollections`, `collectionInfo`, `shardedInfo` and
`shardingCapability` expose the same metadata the other clients use.

## Vault collections

Create the collection with a vault encryption policy first, then bind the
handle:

```js
const vault = db.vault('acme', 'acme:v1', process.env.ACME_VAULT_KEY);
const docs = vault.collection('vault');
```

See [Vault collections](../../docs/vault.md).
