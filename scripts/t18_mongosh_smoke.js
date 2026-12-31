// T18 / T27: real mongosh smoke against the NonoDB Mongo wire listener.
//
// The sharded collection is created beforehand over the HTTP API
// (scripts/t18_mongosh_setup.py); this script only uses mongosh.
//
//   SHARDED_COLL=shard_mongosh_120000 SHARDS=10 \
//   mongosh 'mongodb://nonodb:27017/t18wire?directConnection=true' \
//     --quiet --file /lab/t18_mongosh_smoke.js
//
// Prints one PASS/FAIL line per probe and exits non-zero on any FAIL.

const COLL = process.env.SHARDED_COLL;
const SHARDS = Number(process.env.SHARDS || 10);
const DB_NAME = process.env.SMOKE_DB || 't18wire';
const ROWS = Number(process.env.ROWS || 40);
if (!COLL) {
  print('SHARDED_COLL is required');
  quit(2);
}

const db = db.getSiblingDB(DB_NAME);
const coll = db[COLL];
const results = [];

function check(name, fn) {
  try {
    const detail = fn();
    results.push({ probe: name, status: 'PASS', detail: String(detail) });
    print('PASS ' + name + ': ' + detail);
  } catch (error) {
    results.push({ probe: name, status: 'FAIL', detail: String(error) });
    print('FAIL ' + name + ': ' + error);
  }
}

function assert(condition, message) {
  if (!condition) throw new Error(message || 'assertion failed');
}

// mongosh returns BSON int64 as a Long; normalise for comparisons/printing.
function asNumber(value) {
  if (value === null || value === undefined) return value;
  return typeof value === 'object' ? Number(value.toString()) : Number(value);
}

function expectFailure(fn, expectedText) {
  try {
    fn();
  } catch (error) {
    const text = String(error);
    if (expectedText && !text.includes(expectedText)) {
      throw new Error('unexpected error text: ' + text);
    }
    return text.split('\n')[0];
  }
  throw new Error('operation was expected to fail but succeeded');
}

check('hello/ping', () => {
  const hello = db.runCommand({ hello: 1 });
  assert(hello.ok === 1, JSON.stringify(hello));
  const ping = db.runCommand({ ping: 1 });
  assert(ping.ok === 1, JSON.stringify(ping));
  return 'hello ok=' + hello.ok + ' ping ok=' + ping.ok;
});

check('listCollections(sharded metadata)', () => {
  const reply = db.runCommand({ listCollections: 1, filter: { name: COLL } });
  const entry = reply.cursor.firstBatch[0];
  assert(entry, 'collection missing from listCollections');
  const o = entry.options;
  assert(o.sharded === true, JSON.stringify(o));
  assert(o.shard_count === SHARDS, JSON.stringify(o));
  assert(o.shard_key === 'hash', JSON.stringify(o));
  assert(o.shard_key_field === '_id', JSON.stringify(o));
  return 'shard_count=' + o.shard_count + ' shard_key_field=' + o.shard_key_field;
});

check('find().batchSize() over getMore', () => {
  const docs = coll.find({}, { _id: 1 }).sort({ _id: 1 }).batchSize(5).toArray();
  assert(docs.length === ROWS, 'expected ' + ROWS + ', got ' + docs.length);
  for (let i = 0; i < ROWS; i += 1) {
    assert(docs[i]._id === 'm' + String(i).padStart(3, '0'), 'order broke at ' + i);
  }
  return docs.length + ' documents in _id order through batchSize(5) getMores';
});

check('count/distinct/aggregate', () => {
  const count = asNumber(db.runCommand({ count: COLL, query: {} }).n);
  assert(count === ROWS, 'count=' + count);
  const groups = coll.distinct('group').sort();
  assert(groups.length === 4, JSON.stringify(groups));
  // `$group` must not be the first stage on the columnar store (documented
  // sidecar rule); `$match` + `$group` is the supported sharded path.
  const agg = coll
    .aggregate([{ $match: { n: { $gte: 0 } } }, { $group: { _id: '$group', n: { $sum: 1 } } }, { $sort: { _id: 1 } }])
    .toArray();
  const total = agg.reduce((sum, row) => sum + row.n, 0);
  assert(total === ROWS, 'aggregate total=' + total);
  return 'count=' + count + ' distinct=' + JSON.stringify(groups) + ' aggregate=' + agg.length + ' groups';
});

check('cursor kill releases shards', () => {
  const find = db.runCommand({ find: COLL, batchSize: 3, sort: { _id: 1 } });
  const id = find.cursor.id;
  assert(id > 0, 'no live cursor: ' + JSON.stringify(find.cursor));
  const more = db.runCommand({ getMore: id, collection: COLL, batchSize: 4 });
  assert(more.cursor.nextBatch.length === 4, JSON.stringify(more.cursor));
  const killed = db.runCommand({ killCursors: COLL, cursors: [id] });
  assert(killed.cursorsKilled.length === 1, JSON.stringify(killed));
  try {
    db.runCommand({ getMore: id, collection: COLL });
  } catch (error) {
    assert(error.code === 43, 'expected code 43 after kill, got ' + error.code);
    return 'killed=1, getMore after kill => code 43 CursorNotFound';
  }
  throw new Error('getMore on a killed cursor succeeded');
});

check('100 sharded cursors killed', () => {
  const ids = [];
  for (let i = 0; i < 100; i += 1) {
    ids.push(db.runCommand({ find: COLL, batchSize: 1 }).cursor.id);
  }
  assert(ids.filter((value) => value > 0).length === 100, 'not every cursor is live');
  const killed = db.runCommand({ killCursors: COLL, cursors: ids });
  assert(killed.cursorsKilled.length === 100, JSON.stringify(killed.cursorsKilled.length));
  return '100/100 cursors killed';
});

check('exact-_id point writes', () => {
  const updated = db.runCommand({
    update: COLL,
    updates: [{ q: { _id: 'm005' }, u: { $set: { group: 9 } } }],
  });
  assert(updated.n === 1 && updated.nModified === 1, JSON.stringify(updated));
  const fam = db.runCommand({
    findAndModify: COLL,
    query: { _id: 'm006' },
    update: { $set: { group: 9 } },
    new: true,
  });
  assert(fam.value._id === 'm006' && fam.value.group === 9, JSON.stringify(fam));
  return 'update n=1 nModified=1; findAndModify returned the new image';
});

check('multi-shard update/delete fan-out', () => {
  const expected = asNumber(db.runCommand({ count: COLL, query: { group: 1 } }).n);
  assert(expected > 0, 'no documents in group 1');
  const updated = db.runCommand({
    update: COLL,
    updates: [{ q: { group: 1 }, u: { $set: { flag: 'fanout' } }, multi: true }],
  });
  assert(asNumber(updated.n) === expected, JSON.stringify(updated) + ' expected ' + expected);
  const deleted = db.runCommand({ delete: COLL, deletes: [{ q: { flag: 'fanout' }, limit: 0 }] });
  assert(asNumber(deleted.n) === expected, JSON.stringify(deleted) + ' expected ' + expected);
  return 'update n=' + asNumber(updated.n) + ', delete n=' + asNumber(deleted.n) + ' (count-based)';
});

check('createIndexes/listIndexes/dropIndexes', () => {
  assert(db.runCommand({ createIndexes: COLL, indexes: [{ key: { group: 1 }, name: 'group_1' }] }).ok === 1, 'create failed');
  assert(db.runCommand({ createIndexes: COLL, indexes: [{ key: { n: -1 }, name: 'n_desc' }] }).ok === 1, 'create failed');
  const names = coll.getIndexes().map((entry) => entry.name);
  assert(JSON.stringify(names) === JSON.stringify(['_id_', 'group_1', 'n_desc']), JSON.stringify(names));
  const dropped = db.runCommand({ dropIndexes: COLL, index: 'group_1' });
  assert(dropped.nIndexesWas === 3, JSON.stringify(dropped));
  return 'indexes=' + JSON.stringify(names) + ' -> nIndexesWas=3 after drop';
});

check('collStats/dbStats', () => {
  const stats = db.runCommand({ collStats: COLL });
  assert(stats.sharded === true && asNumber(stats.shardCount) === SHARDS, JSON.stringify(stats));
  const dbStats = db.runCommand({ dbStats: 1 });
  const objects = asNumber(dbStats.objects);
  const dataSize = asNumber(dbStats.dataSize);
  const count = asNumber(stats.count);
  const shardCount = asNumber(stats.shardCount);
  assert(objects >= count, JSON.stringify(dbStats));
  assert(asNumber(dbStats.collections) >= 1 && dataSize > 0, JSON.stringify(dbStats));
  return 'collStats count=' + count + ' shardCount=' + shardCount +
    '; dbStats objects=' + objects + ' collections=' + dbStats.collections;
});

check('typed error: cross-shard single update', () => {
  return expectFailure(
    () => coll.updateOne({ group: 2 }, { $set: { flag: 'nope' } }),
    'multiple shards'
  );
});

check('sharded upsert without exact _id', () => {
  const reply = db.runCommand({
    update: COLL,
    updates: [{ q: { n: 9999 }, u: { $set: { flag: 'upsert' } }, upsert: true }],
  });
  assert(reply.ok === 1 && asNumber(reply.n) === 1, JSON.stringify(reply));
  assert(reply.upserted && reply.upserted.length === 1, JSON.stringify(reply));
  const id = reply.upserted[0]._id;
  assert(id instanceof ObjectId, 'expected an ObjectId upserted id: ' + JSON.stringify(reply));
  const stored = coll.findOne({ _id: id });
  assert(stored && stored.flag === 'upsert', JSON.stringify(stored));
  db.runCommand({ delete: COLL, deletes: [{ q: { _id: id }, limit: 1 }] });
  return 'upserted_id=' + String(id) + ' (ObjectId), routed and deleted';
});

check('typed error: $text unsupported', () => {
  return expectFailure(() => coll.find({ $text: { $search: 'smoke' } }).toArray(), 'not supported');
});

check('typed error: transaction', () => {
  try {
    const session = db.getMongo().startSession();
    session.startTransaction();
    session.getDatabase(DB_NAME)[COLL].insertOne({ _id: 'tx-mongosh' });
    session.commitTransaction();
  } catch (error) {
    return String(error).split('\n')[0];
  }
  throw new Error('sharded transaction was accepted');
});

const failed = results.filter((row) => row.status !== 'PASS');
print('=== mongosh smoke: ' + (results.length - failed.length) + ' PASS / ' + failed.length + ' FAIL / ' + results.length + ' total ===');
quit(failed.length === 0 ? 0 : 1);
