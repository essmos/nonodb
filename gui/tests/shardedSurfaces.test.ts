import test from 'node:test';
import assert from 'node:assert/strict';

import {
  DEFAULT_SHARDING_CAPABILITIES,
  createCollectionRequests,
  parseListCollections,
  parseShardedStats,
  shardBlockedReason,
  shardOperation,
  shardUniqueLabel,
  shardingCapabilities,
} from '../src/api.ts';
import { summarizeShards } from '../src/shardView.ts';

// Captured from a real daemon (`list_collections` on a 3-shard columnar
// collection). This is the shape the console actually receives today.
const FLAT_LIST = {
  collections: ['docs'],
  collection_info: [
    {
      catalog_version: 1,
      columnar: {
        bucket_max_bytes: 65536,
        bucket_max_docs: 64,
        compression: 'max',
        storage: 'segment',
      },
      health: {
        active_catalog_version: 1,
        repair_required: false,
        shards_failed: 0,
        shards_missing: 0,
        shards_open: 3,
        shards_total: 3,
        state: 'ok',
      },
      name: 'docs',
      profile: 'columnar',
      routing_epoch: 1,
      shard_count: 3,
      shard_key: 'hash',
      sharded: true,
      timeseries: null,
      ttl_field: null,
      ttl_purge_history: false,
      ttl_seconds: null,
      write_profile: 'segment',
    },
  ],
};

test('parses the real flat list_collections sharded shape with health', () => {
  const parsed = parseListCollections(FLAT_LIST);
  const info = parsed.infoByName.docs;
  assert.ok(info.sharded, 'docs must be sharded');
  assert.equal(info.sharded.shards, 3);
  assert.equal(info.sharded.key, 'hash');
  assert.equal(info.sharded.catalog_version, 1);
  assert.equal(info.sharded.health?.state, 'ok');
  assert.equal(info.sharded.health?.shards_open, 3);
  assert.equal(info.sharded.shard_list.length, 0, 'no per-shard rows in the flat shape');
  const summary = summarizeShards(info.sharded);
  assert.equal(summary.has_shard_stats, false);
  assert.equal(summary.shard_count, 3);
  assert.equal(summary.max_rows, 0);
  assert.equal(summary.avg_rows, 0);
  assert.equal(summary.failed_shards, 0);
  assert.equal(summary.inconsistent, false);
});

test('parses nested shard_stats rows and summarises per-shard metrics', () => {
  const parsed = parseListCollections({
    collections: ['docs'],
    collection_info: [
      {
        name: 'docs',
        profile: 'columnar',
        sharded: {
          enabled: true,
          key: 'hash',
          shards: 3,
          catalog_version: 9,
          health: {
            state: 'degraded',
            shards_total: 3,
            shards_open: 2,
            shards_missing: 1,
            shards_failed: 0,
            active_catalog_version: 9,
            repair_required: true,
          },
          stats: { rows: 999, buckets: 1, data_bytes: 1, id_bytes: 1, open_bytes: 1, sealed_bytes: 1 },
          shard_stats: [
            { id: 0, state: 'active', rows: 100, buckets: 2, data_bytes: 1000, id_bytes: 10, open_bytes: 100, sealed_bytes: 900, catalog_version: 9 },
            { id: 1, state: 'active', rows: 60, buckets: 2, data_bytes: 800, id_bytes: 8, open_bytes: 100, sealed_bytes: 700, catalog_version: 9 },
            { id: 2, state: 'failed', rows: 40, buckets: 1, data_bytes: 400, id_bytes: 5, open_bytes: 50, sealed_bytes: 350, catalog_version: 8 },
          ],
          consistency: {
            uniform_settings: true,
            uniform_events: false,
            indexes: [
              { name: 'txt', kind: 'text', unique: false, shards_present: 2, shard_total: 3 },
              { name: 'email', kind: 'secondary', unique: true, shards_present: 2, shard_total: 3 },
            ],
          },
        },
      },
    ],
  });
  const info = parsed.infoByName.docs;
  assert.ok(info.sharded);
  assert.equal(info.sharded.shard_list.length, 3);
  assert.equal(info.sharded.shard_list[2].state, 'failed');
  assert.equal(info.sharded.consistency.indexes[0].kind, 'text');
  assert.equal(info.sharded.consistency.indexes[1].global_unique, false);

  const summary = summarizeShards(info.sharded);
  assert.equal(summary.has_shard_stats, true);
  assert.deepEqual(summary.totals, {
    rows: 200,
    buckets: 5,
    data_bytes: 2200,
    id_bytes: 23,
    open_bytes: 250,
    sealed_bytes: 1950,
  });
  assert.equal(summary.max_rows, 100);
  assert.equal(Math.round(summary.avg_rows * 10) / 10, 66.7);
  assert.equal(summary.failed_shards, 0, 'health shards_failed wins over per-row state');
  assert.equal(summary.inconsistent, true, 'non-uniform events degrade the panel');
});

test('missing sharding capability falls back to the daemon default of 64 shards', () => {
  const caps = shardingCapabilities({ schema_version: 1 });
  assert.equal(caps.enabled, false);
  assert.equal(caps.max_shards, 64);
  assert.equal(DEFAULT_SHARDING_CAPABILITIES.max_shards, 64);
});

test('advertised max_shards is used instead of the fallback', () => {
  const caps = shardingCapabilities({
    features: { sharding: { enabled: true, max_shards: 16, shard_keys: ['hash'] } },
  });
  assert.equal(caps.enabled, true);
  assert.equal(caps.max_shards, 16);
});

test('sharded create sends shards and applies TTL/history after creation', () => {
  const requests = createCollectionRequests({
    name: 'docs',
    profile: 'columnar',
    ttl: '3600',
    history: '2',
    columnar: { bucket_max_docs: 64, bucket_max_bytes: 65536, compression: 'max' },
    sharded: { shards: 3, mapSize: '4096' },
  });
  assert.equal(requests.length, 3);
  assert.deepEqual(requests[0], {
    op: 'create_collection',
    coll: 'docs',
    profile: 'columnar',
    columnar: { bucket_max_docs: 64, bucket_max_bytes: 65536, compression: 'max' },
    sharded: { shards: 3, shard_key: 'hash', map_size: 4096 },
  });
  assert.deepEqual(requests[1], { op: 'set_collection_ttl', coll: 'docs', ttl_seconds: 3600 });
  assert.deepEqual(requests[2], { op: 'set_collection_history', coll: 'docs', max_versions: 2 });
});

test('sharded create without TTL/history sends only the create request', () => {
  const requests = createCollectionRequests({
    name: 'docs',
    profile: 'columnar',
    ttl: '',
    history: '0',
    sharded: { shards: 2 },
  });
  assert.equal(requests.length, 1);
  assert.equal(requests[0].op, 'create_collection');
  assert.equal(requests[0].ttl_seconds, undefined);
});

test('single-collection create keeps TTL on the create op', () => {
  const requests = createCollectionRequests({
    name: 'events',
    feature: 'default',
    ttl: '60',
    history: '5',
  });
  assert.equal(requests.length, 2);
  // No storage profile on the wire: new collections are columnar by default.
  assert.deepEqual(requests[0], {
    op: 'create_collection',
    coll: 'events',
    ttl_seconds: 60,
  });
  assert.deepEqual(requests[1], { op: 'set_collection_history', coll: 'events', max_versions: 5 });
});

test('legacy standard/columnar form values never select a storage profile', () => {
  for (const profile of ['standard', 'columnar'] as const) {
    const requests = createCollectionRequests({
      name: 'events',
      profile,
      ttl: '',
      history: '0',
    });
    assert.equal(requests.length, 1);
    assert.equal(requests[0].profile, undefined);
    assert.deepEqual(requests[0], { op: 'create_collection', coll: 'events', ttl_seconds: null });
  }
});

test('feature profiles stay explicit on create', () => {
  const timeseries = createCollectionRequests({
    name: 'metrics',
    feature: 'timeseries',
    ttl: '',
    history: '0',
    timeseries: { timeField: 'ts', granularity: 'seconds', compression: 'balanced' },
  });
  assert.equal(timeseries[0].profile, 'timeseries');
  assert.equal(timeseries[0].ttl_seconds, null);
  assert.deepEqual(timeseries[0].timeseries, {
    timeField: 'ts',
    granularity: 'seconds',
    compression: 'balanced',
  });

  const vault = createCollectionRequests({
    name: 'secrets',
    feature: 'vault',
    ttl: '30',
    history: '0',
  });
  assert.equal(vault[0].profile, 'vault');
  assert.equal(vault[0].ttl_seconds, 30);
});

// Captured from the daemon's `features.sharding` block after T28. Search,
// aggregation, graph and SQL are wired; watch, events and subscriptions are
// refused with a typed reason and an owning task.
const SHARDED_CAPS = shardingCapabilities({
  schema_version: 1,
  features: {
    sharding: {
      enabled: true,
      max_shards: 64,
      profiles: ['columnar', 'timeseries'],
      global_unique_indexes: false,
      search: true,
      aggregate: true,
      graph: true,
      sql: true,
      streams: true,
      operations: {
        find: { supported: true, group: 'query' },
        search: { supported: true, group: 'search' },
        aggregate: { supported: true, group: 'aggregate' },
        watch: {
          supported: false,
          group: 'events',
          reason: 'no_global_sequence',
          owner: 'T10',
        },
        set_collection_events: {
          supported: false,
          group: 'events',
          reason: 'sharded_events_not_wired',
          owner: 'T10',
        },
        create_subscription: {
          supported: true,
          group: 'subscriptions',
        },
        renew_subscription: {
          supported: true,
          group: 'subscriptions',
        },
        delete_subscription: {
          supported: true,
          group: 'subscriptions',
        },
        list_subscriptions: {
          supported: true,
          group: 'subscriptions',
        },
      },
    },
  },
});

test('parses per-operation sharded verdicts and profiles', () => {
  assert.equal(SHARDED_CAPS.enabled, true);
  assert.deepEqual(SHARDED_CAPS.profiles, ['columnar', 'timeseries']);
  assert.equal(shardOperation(SHARDED_CAPS, 'search').supported, true);
  assert.equal(shardOperation(SHARDED_CAPS, 'aggregate').supported, true);
});

test('a disabled sharded control names the typed reason and the owning task', () => {
  const reason = shardBlockedReason(SHARDED_CAPS, 'watch');
  assert.match(reason ?? '', /no_global_sequence/);
  assert.match(reason ?? '', /owner T10/);
  assert.equal(shardBlockedReason(SHARDED_CAPS, 'search'), null);
});

test('a missing verdict is never treated as support', () => {
  const verdict = shardOperation(SHARDED_CAPS, 'future_operation');
  assert.equal(verdict.supported, false);
  assert.match(shardBlockedReason(SHARDED_CAPS, 'future_operation') ?? '', /owner unknown/);
});

test('the unique label is driven by the capability, not a hard-coded string', () => {
  assert.equal(shardUniqueLabel(SHARDED_CAPS), 'unique / shard');
  assert.equal(
    shardUniqueLabel(shardingCapabilities({ features: { sharding: { enabled: true, global_unique_indexes: true } } })),
    'unique',
  );
});

test('parses shard_stats rows with real per-shard bytes and totals', () => {
  const parsed = parseShardedStats({
    collection: 'docs',
    shard_count: 2,
    catalog_version: 4,
    routing_epoch: 1,
    state: 'active',
    health: {
      state: 'ok',
      shards_total: 2,
      shards_open: 2,
      shards_missing: 0,
      shards_failed: 0,
      active_catalog_version: 4,
      repair_required: false,
    },
    totals: { rows: 7, buckets: 2, data_bytes: 2000, id_bytes: 20, open_bytes: 500, sealed_bytes: 1500 },
    shard_list: [
      {
        id: 0,
        path: 'docs/shard-0000',
        state: 'active',
        rows: 5,
        buckets: 1,
        data_bytes: 1500,
        id_bytes: 10,
        open_bytes: 300,
        sealed_bytes: 1200,
        map_size: 1048576,
        map_used_bytes: 4000,
        map_used_ratio: 0.0038,
        map_headroom_warning: false,
        indexes: ['score'],
        catalog_version: 4,
      },
      {
        id: 1,
        path: 'docs/shard-0001',
        state: 'failed',
        rows: 2,
        buckets: 1,
        data_bytes: 500,
        id_bytes: 10,
        open_bytes: 200,
        sealed_bytes: 300,
        indexes: [],
        catalog_version: 3,
      },
    ],
    index_recheck: [
      {
        shard: 0,
        path: 'docs/shard-0000',
        code: null,
        catalog_indexes: ['score'],
        shard_indexes: ['score'],
        missing: [],
        stale: [],
        files_missing: [],
      },
      {
        shard: 1,
        path: 'docs/shard-0001',
        code: 'index_missing',
        catalog_indexes: ['score'],
        shard_indexes: [],
        missing: ['score'],
        stale: [],
        files_missing: [],
      },
    ],
    index_errors: [
      {
        shard: 1,
        path: 'docs/shard-0001',
        code: 'index_missing',
        catalog_indexes: ['score'],
        shard_indexes: [],
        missing: ['score'],
        stale: [],
        files_missing: [],
      },
    ],
  });
  assert.ok(parsed);
  assert.equal(parsed.shard_list.length, 2);
  assert.equal(parsed.shard_list[0].map_used_bytes, 4000);
  assert.deepEqual(parsed.shard_list[0].indexes, ['score']);
  assert.equal(parsed.shard_list[1].state, 'failed');
  assert.deepEqual(parsed.totals, {
    rows: 7,
    buckets: 2,
    data_bytes: 2000,
    id_bytes: 20,
    open_bytes: 500,
    sealed_bytes: 1500,
  });
  assert.equal(parsed.index_errors.length, 1);
  assert.equal(parsed.index_errors[0].code, 'index_missing');
  assert.equal(parsed.index_errors[0].shard, 1);
});

test('shard_stats with no rows parses as null instead of faking zeros', () => {
  assert.equal(parseShardedStats({ collection: 'docs', shard_list: [] }), null);
  assert.equal(parseShardedStats(null), null);
  assert.equal(parseShardedStats({ collection: 'docs' }), null);
});
