'use strict';

// T27 Node client smoke: sharded creation, metadata, cursor paging, batch
// lookup order and typed errors on a real 3-shard collection.
// Run against a live daemon:
//   NONODB_SOCK=/path/to/nonodb.sock node client/node/sharded_smoke.js
const assert = require('node:assert/strict');
const { NonoDB, NonoDBError, Cursor } = require('./index');

const ROWS = 40;
const SHARDS = 3;
const pad = (i) => `n${String(i).padStart(3, '0')}`;

async function main() {
  const db = new NonoDB();
  assert.equal(await db.health(), true, 'daemon is not healthy');

  const name = `node_sharded_${Date.now()}`;
  await db.createShardedCollection(name, {
    shards: SHARDS,
    shardKey: 'hash',
    columnar: { bucket_max_docs: 64, bucket_max_bytes: 65536, compression: 'max' },
  });
  try {
    const docs = db.collection(name);
    const batch = Array.from({ length: ROWS }, (_, i) => ({
      _id: pad(i),
      g: `g${i % 5}`,
      n: i,
    }));
    await docs.insertMany(batch);

    // -- metadata ---------------------------------------------------
    const info = await db.collectionInfo(name);
    assert.ok(info, 'collectionInfo returned nothing');
    assert.equal(info.sharded, true);
    assert.equal(info.shard_count, SHARDS);
    const meta = await db.shardedInfo(name);
    assert.equal(meta.sharded, true);
    assert.equal(typeof meta.catalog_version, 'number');

    // -- find / count / aggregate -----------------------------------
    assert.equal(await docs.count({}), ROWS);
    const ordered = await docs.find({}, { sort: [['_id', 1]], limit: 5 });
    assert.deepEqual(ordered.map((doc) => doc._id), Array.from({ length: 5 }, (_, i) => pad(i)));
    const aggregate = await docs.aggregate([
      { $match: { n: { $gte: 38 } } },
      { $group: { _id: null, n: { $sum: 1 } } },
    ]);
    assert.equal(aggregate[0].n, 2);

    // -- cursor paging over shards ----------------------------------
    const cursor = await docs.findCursor({}, { sort: [['_id', 1]], batchSize: 7 });
    assert.ok(cursor instanceof Cursor);
    assert.equal(typeof cursor.resumeToken, 'string');
    const seen = [];
    let batches = 0;
    for await (const doc of cursor) {
      seen.push(doc._id);
      if (seen.length % 7 === 0) batches += 1;
    }
    await cursor.close();
    assert.deepEqual(seen, Array.from({ length: ROWS }, (_, i) => pad(i)));
    assert.equal(new Set(seen).size, ROWS, 'cursor returned duplicates');
    assert.ok(batches > 1, `expected several pages, saw ${batches}`);

    const aggCursor = await docs.aggregateCursor([{ $match: { n: { $lt: 12 } } }], {
      batchSize: 5,
    });
    const aggIds = [];
    let page;
    do {
      page = await aggCursor.nextBatch();
      aggIds.push(...page.map((doc) => doc._id));
    } while (page.length > 0);
    await aggCursor.close();
    assert.deepEqual(
      aggIds.sort(),
      Array.from({ length: 12 }, (_, i) => pad(i)),
    );

    // -- batch lookup keeps caller order ---------------------------
    const wanted = [];
    for (let i = 0; i < ROWS; i += 4) wanted.push(pad(i));
    wanted.push('missing', pad(1));
    const lookedUp = await docs.lookup('_id', wanted);
    assert.equal(lookedUp.length, wanted.length);
    assert.equal(lookedUp.at(-2), null);
    assert.equal(lookedUp.at(-1)._id, pad(1));
    assert.deepEqual(
      lookedUp.filter((doc) => doc !== null).map((doc) => doc._id),
      wanted.filter((id) => id !== 'missing'),
    );

    // -- typed errors ----------------------------------------------
    let unsupported = null;
    try {
      await db.exec({
        op: 'write_batch',
        ops: [
          { op: 'insert', coll: name, doc: { _id: 'wb1' } },
          { op: 'insert', coll: name, doc: { _id: 'wb2' } },
        ],
      });
    } catch (err) {
      unsupported = err;
    }
    assert.ok(unsupported instanceof NonoDBError, 'write_batch must reject with NonoDBError');
    assert.equal(unsupported.code, 'unsupported_operation');
    assert.equal(unsupported.isUnsupported, true);

    const supported = await db.shardingCapability(name, 'find');
    assert.equal(supported.supported, true);
    await assert.rejects(
      db.shardingCapability(name, 'watch'),
      (err) => err instanceof NonoDBError && err.code === 'unsupported_operation',
    );

    const capabilities = await db.capabilities();
    assert.equal(capabilities.features.sharding.enabled, true);
    assert.equal(typeof capabilities.features.sharding.max_shards, 'number');

    console.log(`node T27 sharded smoke: ok (${name})`);
  } finally {
    await db
      .exec({ op: 'drop_collection', coll: name })
      .catch(() => undefined);
    db.close();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
