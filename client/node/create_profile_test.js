'use strict';

// Collection-creation payload tests (no daemon needed):
//
//     node client/node/create_profile_test.js
//
// New collections are columnar in the daemon; the client must never ask
// callers to choose a storage profile and must never send `standard`.

const assert = require('node:assert/strict');
const { NonoDB } = require('./index');

function recorder() {
  const db = new NonoDB();
  const payloads = [];
  db.exec = async (payload) => {
    payloads.push(payload);
    return { ok: true };
  };
  return { db, payloads, last: () => payloads[payloads.length - 1] };
}

async function main() {
  const rec = recorder();

  // Default create sends no storage profile.
  await rec.db.createCollection('docs');
  assert.deepEqual(rec.last(), { op: 'create_collection', coll: 'docs' });

  // Legacy values from old code are accepted but never sent.
  for (const legacy of ['standard', 'Standard', 'columnar', '']) {
    await rec.db.createCollection('docs', legacy);
    assert.equal(rec.last().profile, undefined, String(legacy));
  }

  // TTL and bucket settings still travel; the profile stays hidden.
  await rec.db.createCollection('events', 'standard', 60, true, null, {
    bucket_max_docs: 64,
    compression: 'max',
  });
  let last = rec.last();
  assert.equal(last.profile, undefined);
  assert.equal(last.ttl_seconds, 60);
  assert.equal(last.ttl_purge_history, true);
  assert.deepEqual(last.columnar, { bucket_max_docs: 64, compression: 'max' });

  // Feature profiles stay explicit.
  await rec.db.createCollection('secrets', 'vault');
  assert.equal(rec.last().profile, 'vault');

  await rec.db.createCollection('metrics', null, null, null, { timeField: 'ts' });
  assert.equal(rec.last().profile, 'timeseries');

  await rec.db.createCollection('metrics', 'time-series', null, null, { timeField: 'ts' });
  assert.equal(rec.last().profile, 'timeseries');

  // Sharded creation does not advertise a storage profile either.
  await rec.db.createShardedCollection('events', { shards: 3 });
  last = rec.last();
  assert.equal(last.profile, undefined);
  assert.deepEqual(last.sharded, { shards: 3, shard_key: 'hash' });

  // Unknown/future profiles pass through untouched.
  await rec.db.createCollection('docs', 'some_future_feature');
  assert.equal(rec.last().profile, 'some_future_feature');

  assert.ok(rec.payloads.every((payload) => payload.profile !== 'standard'));

  console.log('node client create-collection payload: ok');
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
