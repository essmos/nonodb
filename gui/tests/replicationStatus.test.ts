import test from 'node:test';
import assert from 'node:assert/strict';

import { parseReplicationStatus } from '../src/api.ts';

test('parses sharded replication status with missing shards and index metadata', () => {
  const status = parseReplicationStatus({
    database: 'default',
    enabled: true,
    role: 'replica',
    epoch: 4,
    head: 10,
    catalog_version: 7,
    routing_epoch: 3,
    shards: [
      {
        database: 'default',
        collection: 'docs',
        shard: 0,
        relative: 'docs/shard-0000',
        epoch: 4,
        head: 10,
        applied: 10,
        lag: 0,
        replica_present: true,
        catalog_version: 7,
        routing_epoch: 3,
        state: 'active',
        index_count: 2,
      },
      {
        database: 'default',
        collection: 'docs',
        shard: 1,
        relative: 'docs/shard-0001',
        epoch: 4,
        head: 8,
        applied: 5,
        lag: 3,
        replica_present: false,
        catalog_version: 7,
        routing_epoch: 3,
        state: 'active',
        index_count: 2,
      },
    ],
    sharded: {
      enabled: true,
      max_lag: 3,
      missing_shards: 1,
      collections: [
        {
          database: 'default',
          collection: 'docs',
          collection_root: 'docs',
          catalog_version: 7,
          routing_epoch: 3,
          shard_key: 'hash',
          state: 'active',
          shard_count: 2,
          shards_present: 1,
          missing_shards: 1,
          failed_shards: 0,
          degraded: true,
          max_lag: 3,
          watermark: 5,
          caught_up: false,
          indexes: [{ name: 'by_tenant', unique: false, shards_present: 2, shard_total: 2 }],
          shards: [],
        },
      ],
    },
  });

  assert.equal(status.catalog_version, 7);
  assert.equal(status.routing_epoch, 3);
  assert.equal(status.shards?.length, 2);
  assert.equal(status.sharded?.enabled, true);
  assert.equal(status.sharded?.degraded, true);
  assert.equal(status.sharded?.missing_shards, 1);
  assert.equal(status.sharded?.caught_up, false);
  const collection = status.sharded?.collections[0];
  assert.equal(collection?.shard_count, 2);
  assert.equal(collection?.missing_shards, 1);
  assert.equal(collection?.indexes[0]?.name, 'by_tenant');
  assert.equal(collection?.indexes[0]?.shard_total, 2);
});

test('groups the flat legacy shard array and keeps degraded state visible', () => {
  const status = parseReplicationStatus({
    database: 'default',
    enabled: true,
    role: 'replica',
    head: 5,
    shards: [
      {
        database: 'default',
        collection: 'docs',
        shard: 0,
        relative: 'default/docs/shard-0000',
        epoch: 1,
        head: 5,
        applied: 5,
        lag: 0,
        replica_present: true,
        catalog_version: 2,
        routing_epoch: 1,
        state: 'active',
        index_count: 0,
      },
      {
        database: 'default',
        collection: 'docs',
        shard: 1,
        relative: 'default/docs/shard-0001',
        epoch: 1,
        head: 5,
        applied: 5,
        lag: 0,
        replica_present: false,
        catalog_version: 2,
        routing_epoch: 1,
        state: 'failed',
        index_count: 0,
      },
    ],
  });

  assert.equal(status.sharded?.enabled, true);
  assert.equal(status.sharded?.collections.length, 1);
  assert.equal(status.sharded?.collections[0]?.collection_root, 'default/docs');
  assert.equal(status.sharded?.collections[0]?.shard_count, 2);
  assert.equal(status.sharded?.degraded, true);
  assert.equal(status.sharded?.caught_up, false);
});

test('non-sharded status keeps the sharded block absent', () => {
  const status = parseReplicationStatus({
    database: 'default',
    enabled: true,
    role: 'primary',
    head: 3,
    applied: [{ origin: 'node-a', applied: 3, source_head: 3, lag: 0, epoch: 1 }],
  });
  assert.equal(status.sharded, undefined);
  assert.deepEqual(status.shards, []);
  assert.equal(status.catalog_version, 0);
});
