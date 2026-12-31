//! T18: Mongo wire parity on a sharded collection.
//!
//! These tests run the real daemon with the MongoDB wire listener enabled
//! against a 10-shard collection and speak OP_MSG directly. Every assertion is
//! an observed wire reply. The audit test prints the per-command-group table;
//! the paired test runs the identical command sequence against a standard
//! collection in the same database and diffs the observable output, which is
//! the T18 evidence rule (no parity claim from a code read).

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use bson::oid::ObjectId;
use bson::{Bson, Document};
use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::timeseries::Settings as TimeSeriesSettings;
use nonodb_core::{CollectionProfile, Store};

const OP_MSG: i32 = 2013;
const SHARDS: usize = 10;

struct Daemon {
    child: Child,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn start_daemon(data: &Path, port: u16) -> Daemon {
    let sock = data.join("nonodb.sock");
    let child = Command::new(env!("CARGO_BIN_EXE_nonodb-daemon"))
        .env("NONODB_DATA", data)
        .env("NONODB_SOCK", &sock)
        .env("NONODB_MONGO_ADDR", format!("127.0.0.1:{port}"))
        .env("NONODB_MAINTENANCE_INTERVAL_MS", "60000")
        .env("RUST_LOG", "error")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn nonodb-daemon");
    let daemon = Daemon { child };
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return daemon;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("Mongo wire listener did not become ready on port {port}");
}

fn send(stream: &mut TcpStream, request_id: i32, command: &Document) -> Document {
    let body = bson::serialize_to_vec(command).unwrap();
    let length = 16 + 4 + 1 + body.len();
    let mut message = Vec::with_capacity(length);
    message.extend_from_slice(&(length as i32).to_le_bytes());
    message.extend_from_slice(&request_id.to_le_bytes());
    message.extend_from_slice(&0i32.to_le_bytes());
    message.extend_from_slice(&OP_MSG.to_le_bytes());
    message.extend_from_slice(&0u32.to_le_bytes());
    message.push(0);
    message.extend_from_slice(&body);
    stream.write_all(&message).unwrap();

    let mut header = [0u8; 16];
    stream.read_exact(&mut header).unwrap();
    let length = i32::from_le_bytes(header[0..4].try_into().unwrap()) as usize;
    assert!(length > 21);
    let mut payload = vec![0u8; length - 16];
    stream.read_exact(&mut payload).unwrap();
    assert_eq!(payload[4], 0, "expected one OP_MSG body section");
    bson::deserialize_from_slice(&payload[5..]).unwrap()
}

struct Wire {
    stream: TcpStream,
    request_id: i32,
}

impl Wire {
    fn connect(port: u16) -> Self {
        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        Self {
            stream,
            request_id: 1,
        }
    }

    fn run(&mut self, command: Document) -> Document {
        let id = self.request_id;
        self.request_id += 1;
        send(&mut self.stream, id, &command)
    }
}

fn assert_ok(reply: &Document, context: &str) {
    assert_eq!(
        reply.get_f64("ok").unwrap_or(0.0),
        1.0,
        "{context} failed: {reply:?}"
    );
}

fn cursor_of(reply: &Document) -> Document {
    reply.get_document("cursor").unwrap().clone()
}

fn batch_ids(batch: &[Bson]) -> Vec<String> {
    batch
        .iter()
        .map(|item| match item {
            Bson::Document(doc) => doc.get_str("_id").unwrap().to_string(),
            other => panic!("unexpected document {other:?}"),
        })
        .collect()
}

fn n_of(reply: &Document) -> i64 {
    reply
        .get_i64("n")
        .or_else(|_| reply.get_i32("n").map(i64::from))
        .unwrap()
}

fn seed_docs() -> Vec<serde_json::Value> {
    (0..40)
        .map(|i| {
            serde_json::json!({
                "_id": format!("d{i:03}"),
                "group": i % 4,
                "nested": {"v": i},
            })
        })
        .collect()
}

/// Seeds a 10-shard `docs`, a standard `single_docs` with the same documents,
/// and a throw-away sharded `todel` for the drop probe.
fn seed(data: &Path) {
    let root = data.join("default");
    std::fs::create_dir_all(&root).unwrap();
    let docs = seed_docs();
    let collection = ShardedCollection::create(
        &root,
        "docs",
        ShardOptions {
            shards: SHARDS,
            map_size: 64 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    collection.insert_many(&docs).unwrap();
    let catalog = collection.catalog().clone();
    collection.close();

    let doomed = ShardedCollection::create(
        &root,
        "todel",
        ShardOptions {
            shards: SHARDS,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    let doomed_catalog = doomed.catalog().clone();
    doomed.close();

    let store = Store::open(&root).unwrap();
    store.register_sharded("docs", &catalog).unwrap();
    store.register_sharded("todel", &doomed_catalog).unwrap();
    let single = store
        .create_collection("single_docs", CollectionProfile::Standard)
        .unwrap();
    for doc in &docs {
        single.insert_one(doc.clone()).unwrap();
    }
    {
        let rtxn = store.read_txn().unwrap();
        assert!(
            store.collection_at(&rtxn, "todel").unwrap().is_none(),
            "seed must not create a root-env database for a sharded name"
        );
        rtxn.commit().unwrap();
    }
    store.close();
}

#[test]
fn audit_sharded_wire_command_groups() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let port = free_port();
    let _daemon = start_daemon(data.path(), port);
    let mut wire = Wire::connect(port);
    let mut rows: Vec<String> = Vec::new();

    // 7. hello / buildInfo / getParameter
    let hello = wire.run(bson::doc! {"hello": 1, "$db": "admin"});
    assert_ok(&hello, "hello");
    rows.push("hello                        PASS".into());
    assert_ok(
        &wire.run(bson::doc! {"buildInfo": 1, "$db": "admin"}),
        "buildInfo",
    );
    rows.push("buildInfo                    PASS".into());
    assert_ok(
        &wire.run(bson::doc! {"getParameter": 1, "$db": "admin"}),
        "getParameter",
    );
    rows.push("getParameter                 PASS".into());

    // 1. listCollections reports the sharded metadata.
    let list = wire.run(bson::doc! {"listCollections": 1, "$db": "default"});
    assert_ok(&list, "listCollections");
    let entries = cursor_of(&list).get_array("firstBatch").unwrap().clone();
    let docs_entry = entries
        .iter()
        .find_map(|item| match item {
            Bson::Document(doc) if doc.get_str("name").ok() == Some("docs") => Some(doc.clone()),
            _ => None,
        })
        .expect("listCollections must include the sharded `docs`");
    let options = docs_entry.get_document("options").unwrap();
    assert!(options.get_bool("sharded").unwrap());
    assert_eq!(options.get_i32("shard_count").unwrap(), SHARDS as i32);
    assert_eq!(options.get_str("shard_key").unwrap(), "hash");
    assert_eq!(options.get_str("shard_key_field").unwrap(), "_id");
    assert!(options.get_i64("catalog_version").unwrap() > 0);
    let single_entry = entries
        .iter()
        .find_map(|item| match item {
            Bson::Document(doc) if doc.get_str("name").ok() == Some("single_docs") => {
                Some(doc.clone())
            }
            _ => None,
        })
        .expect("listCollections must include single_docs");
    assert!(
        !single_entry
            .get_document("options")
            .unwrap()
            .contains_key("sharded"),
        "standard collections must not gain sharded metadata"
    );
    rows.push("listCollections              PASS (sharded metadata) ".into());

    // 3. find / getMore / killCursors with real batches and a real cursor.
    let find = wire.run(bson::doc! {
        "find": "docs", "$db": "default", "batchSize": 5,
    });
    assert_ok(&find, "find");
    let cursor = cursor_of(&find);
    let first = cursor.get_array("firstBatch").unwrap();
    assert_eq!(first.len(), 5, "batchSize must bound the first batch");
    let cursor_id = cursor.get_i64("id").unwrap();
    assert!(
        cursor_id > 0,
        "an unfinished find must return a live cursor"
    );
    let mut seen = batch_ids(first);
    let more = wire.run(bson::doc! {
        "getMore": Bson::Int64(cursor_id), "collection": "docs", "$db": "default", "batchSize": 7,
    });
    assert_ok(&more, "getMore");
    let more_cursor = cursor_of(&more);
    let next = more_cursor.get_array("nextBatch").unwrap();
    assert_eq!(next.len(), 7, "getMore must honour batchSize");
    seen.extend(batch_ids(next));
    let kill = wire.run(
        bson::doc! {"killCursors": "docs", "$db": "default", "cursors": [Bson::Int64(cursor_id)]},
    );
    assert_ok(&kill, "killCursors");
    assert_eq!(
        kill.get_array("cursorsKilled").unwrap().len(),
        1,
        "killCursors must release the live cursor: {kill:?}"
    );
    // A killed cursor is gone, not silently restarted.
    let after_kill = wire.run(bson::doc! {
        "getMore": Bson::Int64(cursor_id), "collection": "docs", "$db": "default",
    });
    assert_eq!(after_kill.get_i32("code").unwrap(), 43, "{after_kill:?}");
    rows.push(format!(
        "find/getMore/killCursors     PASS (first={} next={}, killed=1)",
        seen.len(),
        7
    ));

    // 4. insert / update / delete / findAndModify
    let insert = wire.run(bson::doc! {
        "insert": "docs", "$db": "default", "documents": [
            Bson::Document(bson::doc! {"_id": "p001", "group": 9}),
            Bson::Document(bson::doc! {"_id": "p002", "group": 9}),
        ],
    });
    assert_ok(&insert, "insert");
    assert_eq!(n_of(&insert), 2);
    let update = wire.run(bson::doc! {
        "update": "docs", "$db": "default", "updates": [
            Bson::Document(bson::doc! {"q": {"_id": "p001"}, "u": {"$set": {"group": 10}}}),
        ],
    });
    assert_ok(&update, "update");
    assert_eq!(n_of(&update), 1);
    assert_eq!(update.get_i32("nModified").unwrap(), 1);
    let fam = wire.run(bson::doc! {
        "findAndModify": "docs", "$db": "default", "query": {"_id": "p002"},
        "update": {"$set": {"group": 11}},
    });
    assert_ok(&fam, "findAndModify");
    let value = fam.get_document("value").unwrap();
    assert_eq!(value.get_str("_id").unwrap(), "p002");
    assert_eq!(
        value.get_i32("group").unwrap(),
        9,
        "default returns the pre-image"
    );
    let delete = wire.run(bson::doc! {
        "delete": "docs", "$db": "default", "deletes": [
            Bson::Document(bson::doc! {"q": {"_id": "p001"}, "limit": 1}),
        ],
    });
    assert_ok(&delete, "delete");
    assert_eq!(n_of(&delete), 1);
    // A non-exact single-document update/delete is a typed cross-shard error,
    // not a silent one-shard mutation.
    let cross = wire.run(bson::doc! {
        "update": "docs", "$db": "default", "updates": [
            Bson::Document(bson::doc! {"q": {"group": 2}, "u": {"$set": {"group": 99}}}),
        ],
    });
    assert!(cross.get_array("writeErrors").is_ok(), "{cross:?}");
    rows.push("insert/update/delete/findAndModify PASS".into());

    // 5. count / distinct / aggregate
    let count = wire.run(bson::doc! {
        "count": "docs", "$db": "default", "query": {"group": 1},
    });
    assert_ok(&count, "count");
    assert_eq!(count.get_i64("n").unwrap(), 10);
    let distinct = wire.run(bson::doc! {
        "distinct": "docs", "$db": "default", "key": "group", "query": {},
    });
    assert_ok(&distinct, "distinct");
    let mut values: Vec<i64> = distinct
        .get_array("values")
        .unwrap()
        .iter()
        .map(|value| match value {
            Bson::Int32(v) => *v as i64,
            Bson::Int64(v) => *v,
            other => panic!("unexpected distinct value {other:?}"),
        })
        .collect();
    values.sort();
    assert_eq!(values, vec![0, 1, 2, 3, 11], "{distinct:?}");
    let aggregate = wire.run(bson::doc! {
        "aggregate": "docs", "$db": "default",
        "pipeline": [{"$match": {"group": 1}}, {"$count": "n"}],
    });
    assert_ok(&aggregate, "aggregate");
    let first = cursor_of(&aggregate)
        .get_array("firstBatch")
        .unwrap()
        .clone();
    assert_eq!(
        first,
        vec![Bson::Document(bson::doc! {"n": 10i32})],
        "{aggregate:?}"
    );
    rows.push("count/distinct/aggregate     PASS".into());

    // 6. createIndexes / listIndexes / dropIndexes
    let create_idx = wire.run(bson::doc! {
        "createIndexes": "docs", "$db": "default", "indexes": [
            Bson::Document(bson::doc! {"key": {"group": 1}, "name": "group_1"}),
        ],
    });
    assert_ok(&create_idx, "createIndexes");
    let list_idx = wire.run(bson::doc! {"listIndexes": "docs", "$db": "default"});
    assert_ok(&list_idx, "listIndexes");
    let names: Vec<String> = cursor_of(&list_idx)
        .get_array("firstBatch")
        .unwrap()
        .iter()
        .map(|item| match item {
            Bson::Document(doc) => doc.get_str("name").unwrap().to_string(),
            other => panic!("unexpected index {other:?}"),
        })
        .collect();
    assert_eq!(names, vec!["_id_", "group_1"]);
    let drop_idx = wire.run(bson::doc! {
        "dropIndexes": "docs", "$db": "default", "index": "group_1",
    });
    assert_ok(&drop_idx, "dropIndexes");
    assert_eq!(drop_idx.get_i32("nIndexesWas").unwrap(), 2);
    let after_drop = wire.run(bson::doc! {"listIndexes": "docs", "$db": "default"});
    assert_eq!(
        cursor_of(&after_drop)
            .get_array("firstBatch")
            .unwrap()
            .len(),
        1
    );
    rows.push("createIndexes/listIndexes/dropIndexes PASS".into());

    // 2. create / drop (drop runs on the throw-away sharded collection)
    assert_ok(
        &wire.run(bson::doc! {"create": "wire_new", "$db": "default"}),
        "create",
    );
    let drop = wire.run(bson::doc! {"drop": "todel", "$db": "default"});
    assert_ok(&drop, "drop");
    let list_after = wire.run(bson::doc! {"listCollections": 1, "$db": "default"});
    let names: Vec<String> = cursor_of(&list_after)
        .get_array("firstBatch")
        .unwrap()
        .iter()
        .filter_map(|item| match item {
            Bson::Document(doc) => doc.get_str("name").ok().map(str::to_string),
            _ => None,
        })
        .collect();
    assert!(!names.contains(&"todel".to_string()), "{names:?}");
    assert!(names.contains(&"wire_new".to_string()), "{names:?}");
    assert!(
        !data.path().join("default/todel").exists(),
        "drop must remove the shard directories, not only the catalog entry"
    );
    let gone = wire.run(bson::doc! {"listIndexes": "todel", "$db": "default"});
    assert_eq!(gone.get_i32("code").ok(), Some(26), "{gone:?}");
    rows.push("create/drop                  PASS".into());

    // 8. listDatabases / dbStats / collStats
    let dbs = wire.run(bson::doc! {"listDatabases": 1, "$db": "admin"});
    assert_ok(&dbs, "listDatabases");
    assert!(dbs.get_array("databases").unwrap().iter().any(
        |item| matches!(item, Bson::Document(doc) if doc.get_str("name").ok() == Some("default"))
    ));
    let coll_stats = wire.run(bson::doc! {"collStats": "docs", "$db": "default"});
    assert_ok(&coll_stats, "collStats");
    assert_eq!(coll_stats.get_i64("count").unwrap(), 41);
    assert!(coll_stats.get_bool("sharded").unwrap());
    assert_eq!(coll_stats.get_i32("shardCount").unwrap(), SHARDS as i32);
    assert_eq!(coll_stats.get_str("shardKeyField").unwrap(), "_id");
    // dbStats sums the single-store totals AND every sharded collection in the
    // database: 41 sharded docs (`docs`) + 40 standard docs (`single_docs`).
    let db_stats = wire.run(bson::doc! {"dbStats": 1, "$db": "default"});
    assert_ok(&db_stats, "dbStats");
    assert_eq!(db_stats.get_str("db").unwrap(), "default");
    assert_eq!(db_stats.get_i64("objects").unwrap(), 81, "{db_stats:?}");
    assert!(db_stats.get_i64("dataSize").unwrap() > 0, "{db_stats:?}");
    assert!(
        db_stats.get_i32("collections").unwrap() >= 2,
        "{db_stats:?}"
    );
    rows.push(format!(
        "listDatabases/dbStats/collStats PASS (objects={} collections={})",
        db_stats.get_i64("objects").unwrap(),
        db_stats.get_i32("collections").unwrap()
    ));

    println!("\n=== T18 sharded wire audit ({SHARDS} shards) ===");
    for row in &rows {
        println!("{row}");
    }
    println!("=== end ===\n");
}

/// Opens 100 sharded cursors, kills them all over the wire, and checks that
/// every cursor is released and none of them can be drained afterwards.
#[test]
fn kill_cursors_releases_a_hundred_sharded_cursors() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let port = free_port();
    let _daemon = start_daemon(data.path(), port);
    let mut wire = Wire::connect(port);

    let mut ids = Vec::new();
    for _ in 0..100 {
        let reply = wire.run(bson::doc! {
            "find": "docs", "$db": "default", "batchSize": 1,
        });
        assert_ok(&reply, "find");
        let cursor = cursor_of(&reply);
        ids.push(Bson::Int64(cursor.get_i64("id").unwrap()));
    }
    let killed = wire.run(bson::doc! {
        "killCursors": "docs", "$db": "default", "cursors": Bson::Array(ids.clone()),
    });
    assert_ok(&killed, "killCursors");
    assert_eq!(
        killed.get_array("cursorsKilled").unwrap().len(),
        100,
        "all 100 cursors must be released: {killed:?}"
    );
    assert!(killed.get_array("cursorsNotFound").unwrap().is_empty());
    for id in ids {
        let label = format!("{id:?}");
        let reply = wire.run(bson::doc! {
            "getMore": id, "collection": "docs", "$db": "default",
        });
        assert_eq!(
            reply.get_i32("code").unwrap(),
            43,
            "cursor {label} still alive"
        );
    }
}

/// The paired probe: identical commands against the 10-shard collection and a
/// standard collection in the same database, then a diff of the observable
/// output. Only shard-specific metadata may differ, and it is not part of the
/// compared rows.
#[test]
fn sharded_and_standard_collections_reply_identically() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let port = free_port();
    let _daemon = start_daemon(data.path(), port);
    let mut wire = Wire::connect(port);

    let sharded = probe(&mut wire, "docs");
    let single = probe(&mut wire, "single_docs");
    assert_eq!(sharded.len(), single.len());
    let mut diff = Vec::new();
    for ((op, sharded_rows), (_, single_rows)) in sharded.iter().zip(single.iter()) {
        if sharded_rows != single_rows {
            diff.push(format!(
                "{op}: sharded={sharded_rows:?} single={single_rows:?}"
            ));
        }
    }
    assert!(
        diff.is_empty(),
        "sharded replies differ from the standard collection:\n{}",
        diff.join("\n")
    );

    println!("\n=== T18 paired probe diff (docs vs single_docs) ===");
    println!("rows compared: {}", sharded.len());
    println!("diff: EMPTY");
    println!("=== end ===\n");
}

/// Runs one command sequence and returns the observable row for each step.
fn probe(wire: &mut Wire, coll: &str) -> Vec<(String, Vec<String>)> {
    let mut rows = Vec::new();

    // find + getMore: the full document set must match, order-independent.
    let mut ids = Vec::new();
    let reply = wire.run(bson::doc! {
        "find": coll, "$db": "default", "batchSize": 3,
    });
    assert_ok(&reply, &format!("find {coll}"));
    let cursor = cursor_of(&reply);
    let mut cursor_id = cursor.get_i64("id").unwrap();
    ids.extend(batch_ids(cursor.get_array("firstBatch").unwrap()));
    while cursor_id != 0 {
        let more = wire.run(bson::doc! {
            "getMore": Bson::Int64(cursor_id), "collection": coll, "$db": "default", "batchSize": 4,
        });
        assert_ok(&more, &format!("getMore {coll}"));
        let more_cursor = cursor_of(&more);
        ids.extend(batch_ids(more_cursor.get_array("nextBatch").unwrap()));
        cursor_id = more_cursor.get_i64("id").unwrap();
    }
    ids.sort();
    rows.push(("find.ids".into(), ids));

    let count = wire.run(bson::doc! {
        "count": coll, "$db": "default", "query": {"group": 1},
    });
    assert_ok(&count, &format!("count {coll}"));
    rows.push(("count.n".into(), vec![n_of(&count).to_string()]));

    let distinct = wire.run(bson::doc! {
        "distinct": coll, "$db": "default", "key": "group", "query": {},
    });
    assert_ok(&distinct, &format!("distinct {coll}"));
    let mut values: Vec<String> = distinct
        .get_array("values")
        .unwrap()
        .iter()
        .map(|value| match value {
            Bson::Int32(v) => v.to_string(),
            Bson::Int64(v) => v.to_string(),
            other => panic!("unexpected distinct value {other:?}"),
        })
        .collect();
    values.sort();
    rows.push(("distinct.values".into(), values));

    let aggregate = wire.run(bson::doc! {
        "aggregate": coll, "$db": "default",
        "pipeline": [{"$match": {"group": 1}}, {"$count": "n"}],
    });
    assert_ok(&aggregate, &format!("aggregate {coll}"));
    rows.push((
        "aggregate.rows".into(),
        vec![format!(
            "{:?}",
            cursor_of(&aggregate).get_array("firstBatch").unwrap()
        )],
    ));

    let update = wire.run(bson::doc! {
        "update": coll, "$db": "default", "updates": [
            Bson::Document(bson::doc! {"q": {"_id": "d000"}, "u": {"$set": {"group": 20}}}),
        ],
    });
    assert_ok(&update, &format!("update {coll}"));
    rows.push((
        "update".into(),
        vec![
            n_of(&update).to_string(),
            update.get_i32("nModified").unwrap().to_string(),
        ],
    ));

    let fam = wire.run(bson::doc! {
        "findAndModify": coll, "$db": "default", "query": {"_id": "d001"},
        "update": {"$set": {"group": 21}}, "new": true,
    });
    assert_ok(&fam, &format!("findAndModify {coll}"));
    let value = fam.get_document("value").unwrap();
    rows.push((
        "findAndModify".into(),
        vec![
            value.get_str("_id").unwrap().to_string(),
            value.get_i32("group").unwrap().to_string(),
        ],
    ));

    let delete = wire.run(bson::doc! {
        "delete": coll, "$db": "default", "deletes": [
            Bson::Document(bson::doc! {"q": {"_id": "d002"}, "limit": 1}),
        ],
    });
    assert_ok(&delete, &format!("delete {coll}"));
    rows.push(("delete".into(), vec![n_of(&delete).to_string()]));

    let create = wire.run(bson::doc! {
        "createIndexes": coll, "$db": "default", "indexes": [
            Bson::Document(bson::doc! {"key": {"group": 1}, "name": "group_1"}),
        ],
    });
    assert_ok(&create, &format!("createIndexes {coll}"));
    rows.push((
        "createIndexes".into(),
        vec![format!(
            "{}/{}",
            create.get_i32("numIndexesBefore").unwrap(),
            create.get_i32("numIndexesAfter").unwrap()
        )],
    ));

    let list = wire.run(bson::doc! {"listIndexes": coll, "$db": "default"});
    assert_ok(&list, &format!("listIndexes {coll}"));
    let mut indexes: Vec<String> = cursor_of(&list)
        .get_array("firstBatch")
        .unwrap()
        .iter()
        .map(|item| match item {
            Bson::Document(doc) => format!(
                "{}:{:?}",
                doc.get_str("name").unwrap(),
                doc.get_document("key").unwrap().keys().collect::<Vec<_>>()
            ),
            other => panic!("unexpected index {other:?}"),
        })
        .collect();
    indexes.sort();
    rows.push(("listIndexes".into(), indexes));

    let drop = wire.run(bson::doc! {
        "dropIndexes": coll, "$db": "default", "index": "group_1",
    });
    assert_ok(&drop, &format!("dropIndexes {coll}"));
    rows.push((
        "dropIndexes".into(),
        vec![
            drop.get_i32("nIndexesWas").unwrap().to_string(),
            drop.get_str("msg").unwrap().to_string(),
        ],
    ));

    let stats = wire.run(bson::doc! {"collStats": coll, "$db": "default"});
    assert_ok(&stats, &format!("collStats {coll}"));
    rows.push((
        "collStats.count".into(),
        vec![stats.get_i64("count").unwrap().to_string()],
    ));

    rows
}

/// Seeds a 10-shard `events` plus a throw-away `scratch` under a non-default
/// database, so every wire path is forced through that database's runtime
/// store instead of the default store.
fn seed_non_default_database(data: &Path, database: &str) {
    let root = data.join(database);
    std::fs::create_dir_all(&root).unwrap();
    let events = ShardedCollection::create(
        &root,
        "events",
        ShardOptions {
            shards: SHARDS,
            map_size: 64 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    let docs: Vec<serde_json::Value> = (0..25)
        .map(|i| {
            serde_json::json!({
                "_id": format!("e{i:03}"),
                "group": i % 3,
                "nested": {"v": i},
            })
        })
        .collect();
    events.insert_many(&docs).unwrap();
    let events_catalog = events.catalog().clone();
    events.close();
    let scratch = ShardedCollection::create(
        &root,
        "scratch",
        ShardOptions {
            shards: SHARDS,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    let scratch_catalog = scratch.catalog().clone();
    scratch.close();
    let store = Store::open(&root).unwrap();
    store.register_sharded("events", &events_catalog).unwrap();
    store.register_sharded("scratch", &scratch_catalog).unwrap();
    store.close();
}

/// Sharded aggregate cursors must page with the normal wire contract:
/// `cursor.batchSize` bounds `firstBatch`, `getMore` honours its own
/// `batchSize`, a live id is returned until the result is exhausted, and
/// `killCursors` releases it.
#[test]
fn sharded_aggregate_pages_with_batch_size_and_kill_cursors() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let port = free_port();
    let _daemon = start_daemon(data.path(), port);
    let mut wire = Wire::connect(port);

    let first = wire.run(bson::doc! {
        "aggregate": "docs", "$db": "default",
        "pipeline": [{"$match": {}}, {"$sort": {"_id": 1}}],
        "cursor": {"batchSize": 6},
    });
    assert_ok(&first, "aggregate cursor");
    let cursor = cursor_of(&first);
    let first_batch = cursor.get_array("firstBatch").unwrap();
    assert_eq!(first_batch.len(), 6, "batchSize must bound firstBatch");
    let cursor_id = cursor.get_i64("id").unwrap();
    assert!(cursor_id > 0, "an unfinished aggregate needs a live cursor");
    let mut ids = batch_ids(first_batch);

    let more = wire.run(bson::doc! {
        "getMore": Bson::Int64(cursor_id), "collection": "docs", "$db": "default",
        "batchSize": 4,
    });
    assert_ok(&more, "aggregate getMore");
    let more_cursor = cursor_of(&more);
    let next = more_cursor.get_array("nextBatch").unwrap();
    assert_eq!(next.len(), 4, "getMore must honour batchSize");
    ids.extend(batch_ids(next));
    let mut cursor_id = more_cursor.get_i64("id").unwrap();
    while cursor_id != 0 {
        let page = wire.run(bson::doc! {
            "getMore": Bson::Int64(cursor_id), "collection": "docs", "$db": "default",
            "batchSize": 9,
        });
        assert_ok(&page, "aggregate drain");
        let page_cursor = cursor_of(&page);
        ids.extend(batch_ids(page_cursor.get_array("nextBatch").unwrap()));
        cursor_id = page_cursor.get_i64("id").unwrap();
    }
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 40, "aggregate pagination must visit every doc");

    // Zero batchSize returns no rows but still a live cursor, exactly like the
    // single-store path.
    let empty = wire.run(bson::doc! {
        "aggregate": "docs", "$db": "default",
        "pipeline": [{"$match": {}}],
        "cursor": {"batchSize": 0},
    });
    assert_ok(&empty, "aggregate empty first batch");
    let empty_cursor = cursor_of(&empty);
    assert!(empty_cursor.get_array("firstBatch").unwrap().is_empty());
    let empty_id = empty_cursor.get_i64("id").unwrap();
    assert!(empty_id > 0);
    let killed = wire.run(bson::doc! {
        "killCursors": "docs", "$db": "default", "cursors": [Bson::Int64(empty_id)],
    });
    assert_ok(&killed, "aggregate killCursors");
    assert_eq!(killed.get_array("cursorsKilled").unwrap().len(), 1);
    let gone = wire.run(bson::doc! {
        "getMore": Bson::Int64(empty_id), "collection": "docs", "$db": "default",
    });
    assert_eq!(gone.get_i32("code").unwrap(), 43, "{gone:?}");
}

/// Every sharded wire path must resolve the command's `$db`, not the default
/// store: reads, writes, index DDL, stats and drop.
#[test]
fn sharded_wire_routes_non_default_database() {
    let data = tempfile::tempdir().unwrap();
    seed_non_default_database(data.path(), "analytics");
    let port = free_port();
    let _daemon = start_daemon(data.path(), port);
    let mut wire = Wire::connect(port);

    let dbs = wire.run(bson::doc! {"listDatabases": 1, "$db": "admin"});
    assert_ok(&dbs, "listDatabases");
    assert!(dbs.get_array("databases").unwrap().iter().any(
        |item| matches!(item, Bson::Document(doc) if doc.get_str("name").ok() == Some("analytics"))
    ));

    let list = wire.run(bson::doc! {"listCollections": 1, "$db": "analytics"});
    assert_ok(&list, "listCollections analytics");
    let events = cursor_of(&list)
        .get_array("firstBatch")
        .unwrap()
        .iter()
        .find_map(|item| match item {
            Bson::Document(doc) if doc.get_str("name").ok() == Some("events") => Some(doc.clone()),
            _ => None,
        })
        .expect("sharded `events` must be listed in analytics");
    let options = events.get_document("options").unwrap();
    assert!(options.get_bool("sharded").unwrap());
    assert_eq!(options.get_i32("shard_count").unwrap(), SHARDS as i32);

    let find = wire.run(bson::doc! {
        "find": "events", "$db": "analytics", "batchSize": 5,
    });
    assert_ok(&find, "find analytics");
    let cursor = cursor_of(&find);
    let mut ids = batch_ids(cursor.get_array("firstBatch").unwrap());
    assert_eq!(ids.len(), 5);
    let mut cursor_id = cursor.get_i64("id").unwrap();
    while cursor_id != 0 {
        let more = wire.run(bson::doc! {
            "getMore": Bson::Int64(cursor_id), "collection": "events", "$db": "analytics",
            "batchSize": 7,
        });
        assert_ok(&more, "getMore analytics");
        let page = cursor_of(&more);
        ids.extend(batch_ids(page.get_array("nextBatch").unwrap()));
        cursor_id = page.get_i64("id").unwrap();
    }
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 25, "find must read the analytics shards");

    let count = wire.run(bson::doc! {
        "count": "events", "$db": "analytics", "query": {"group": 1},
    });
    assert_ok(&count, "count analytics");
    assert_eq!(count.get_i64("n").unwrap(), 8, "{count:?}");
    let distinct = wire.run(bson::doc! {
        "distinct": "events", "$db": "analytics", "key": "group", "query": {},
    });
    assert_ok(&distinct, "distinct analytics");
    assert_eq!(distinct.get_array("values").unwrap().len(), 3);

    let aggregate = wire.run(bson::doc! {
        "aggregate": "events", "$db": "analytics",
        "pipeline": [{"$match": {"group": 1}}],
        "cursor": {"batchSize": 3},
    });
    assert_ok(&aggregate, "aggregate analytics");
    let agg_cursor = cursor_of(&aggregate);
    assert_eq!(agg_cursor.get_array("firstBatch").unwrap().len(), 3);
    let agg_id = agg_cursor.get_i64("id").unwrap();
    assert!(agg_id > 0);
    assert_ok(
        &wire.run(bson::doc! {
            "killCursors": "events", "$db": "analytics", "cursors": [Bson::Int64(agg_id)],
        }),
        "kill aggregate analytics",
    );

    let insert = wire.run(bson::doc! {
        "insert": "events", "$db": "analytics", "documents": [
            Bson::Document(bson::doc! {"_id": "new1", "group": 9}),
        ],
    });
    assert_ok(&insert, "insert analytics");
    assert_eq!(n_of(&insert), 1);
    let update = wire.run(bson::doc! {
        "update": "events", "$db": "analytics", "updates": [
            Bson::Document(bson::doc! {"q": {"_id": "new1"}, "u": {"$set": {"group": 10}}}),
        ],
    });
    assert_ok(&update, "update analytics");
    assert_eq!(n_of(&update), 1);
    let fam = wire.run(bson::doc! {
        "findAndModify": "events", "$db": "analytics", "query": {"_id": "new1"},
        "update": {"$set": {"group": 11}}, "new": true,
    });
    assert_ok(&fam, "findAndModify analytics");
    assert_eq!(
        fam.get_document("value").unwrap().get_i32("group").unwrap(),
        11
    );
    let delete = wire.run(bson::doc! {
        "delete": "events", "$db": "analytics", "deletes": [
            Bson::Document(bson::doc! {"q": {"_id": "new1"}, "limit": 1}),
        ],
    });
    assert_ok(&delete, "delete analytics");
    assert_eq!(n_of(&delete), 1);

    let create_idx = wire.run(bson::doc! {
        "createIndexes": "events", "$db": "analytics", "indexes": [
            Bson::Document(bson::doc! {"key": {"group": 1}, "name": "group_1"}),
        ],
    });
    assert_ok(&create_idx, "createIndexes analytics");
    let list_idx = wire.run(bson::doc! {"listIndexes": "events", "$db": "analytics"});
    assert_ok(&list_idx, "listIndexes analytics");
    let names: Vec<String> = cursor_of(&list_idx)
        .get_array("firstBatch")
        .unwrap()
        .iter()
        .map(|item| match item {
            Bson::Document(doc) => doc.get_str("name").unwrap().to_string(),
            other => panic!("unexpected index {other:?}"),
        })
        .collect();
    assert_eq!(names, vec!["_id_", "group_1"]);
    let drop_idx = wire.run(bson::doc! {
        "dropIndexes": "events", "$db": "analytics", "index": "group_1",
    });
    assert_ok(&drop_idx, "dropIndexes analytics");
    assert_eq!(drop_idx.get_i32("nIndexesWas").unwrap(), 2);

    let coll_stats = wire.run(bson::doc! {"collStats": "events", "$db": "analytics"});
    assert_ok(&coll_stats, "collStats analytics");
    assert_eq!(coll_stats.get_i64("count").unwrap(), 25);
    assert!(coll_stats.get_bool("sharded").unwrap());
    assert_eq!(coll_stats.get_i32("shardCount").unwrap(), SHARDS as i32);

    let db_stats = wire.run(bson::doc! {"dbStats": 1, "$db": "analytics"});
    assert_ok(&db_stats, "dbStats analytics");
    assert_eq!(db_stats.get_str("db").unwrap(), "analytics");
    assert_eq!(db_stats.get_i64("objects").unwrap(), 25, "{db_stats:?}");
    assert_eq!(db_stats.get_i32("collections").unwrap(), 2, "{db_stats:?}");
    assert!(db_stats.get_i64("dataSize").unwrap() > 0, "{db_stats:?}");

    let drop = wire.run(bson::doc! {"drop": "scratch", "$db": "analytics"});
    assert_ok(&drop, "drop analytics");
    assert!(
        !data.path().join("analytics/scratch").exists(),
        "drop must remove shard directories in the command's database"
    );
    let gone = wire.run(bson::doc! {"listIndexes": "scratch", "$db": "analytics"});
    assert_eq!(gone.get_i32("code").ok(), Some(26), "{gone:?}");
}

/// A sharded catalog accepts ObjectId `_id` values (including driver-generated
/// ones) and still refuses MongoDB-style text indexes/`$text`. The same daemon
/// serves a pre-existing standard (single-store) collection, where text stays
/// supported. This is the documented split, asserted end to end.
#[test]
fn sharded_serves_object_id_id_and_refuses_text_but_single_store_serves_them() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let port = free_port();
    let _daemon = start_daemon(data.path(), port);
    let mut wire = Wire::connect(port);

    let sharded_oid = ObjectId::new();
    let insert = wire.run(bson::doc! {
        "insert": "docs", "$db": "default", "documents": [
            Bson::Document(bson::doc! {"_id": Bson::ObjectId(sharded_oid), "v": 1}),
        ],
    });
    assert_ok(&insert, "sharded ObjectId insert");
    assert_eq!(n_of(&insert), 1);
    let point = wire.run(bson::doc! {
        "find": "docs", "$db": "default",
        "filter": {"_id": Bson::ObjectId(sharded_oid)},
    });
    assert_ok(&point, "sharded ObjectId find");
    let batch = cursor_of(&point).get_array("firstBatch").unwrap().clone();
    assert_eq!(batch.len(), 1, "{point:?}");
    match &batch[0] {
        Bson::Document(doc) => {
            assert_eq!(doc.get_object_id("_id").unwrap(), sharded_oid);
            assert_eq!(doc.get_i32("v").unwrap(), 1);
        }
        other => panic!("unexpected document {other:?}"),
    }
    let update = wire.run(bson::doc! {
        "update": "docs", "$db": "default", "updates": [
            {"q": {"_id": Bson::ObjectId(sharded_oid)}, "u": {"$set": {"v": 2}}},
        ],
    });
    assert_ok(&update, "sharded ObjectId update");
    assert_eq!(n_of(&update), 1);
    let delete = wire.run(bson::doc! {
        "delete": "docs", "$db": "default", "deletes": [
            {"q": {"_id": Bson::ObjectId(sharded_oid)}, "limit": 1},
        ],
    });
    assert_ok(&delete, "sharded ObjectId delete");
    assert_eq!(n_of(&delete), 1);
    let count = wire.run(bson::doc! {"count": "docs", "$db": "default", "query": {}});
    assert_ok(&count, "count after ObjectId roundtrip");
    assert_eq!(
        n_of(&count),
        40,
        "ObjectId insert/update/delete must net to zero"
    );

    // A driver-generated ObjectId uses the same namespace and is returned as
    // a BSON ObjectId.
    let generated = wire.run(bson::doc! {
        "insert": "docs", "$db": "default", "documents": [{"auto": true}],
    });
    assert_ok(&generated, "driver-generated ObjectId insert");
    let auto = wire.run(bson::doc! {
        "find": "docs", "$db": "default", "filter": {"auto": true},
    });
    assert_ok(&auto, "find driver-generated id");
    let auto_batch = cursor_of(&auto).get_array("firstBatch").unwrap().clone();
    assert_eq!(auto_batch.len(), 1, "{auto:?}");
    let auto_oid = match &auto_batch[0] {
        Bson::Document(doc) => doc.get_object_id("_id").unwrap(),
        other => panic!("unexpected document {other:?}"),
    };
    let cleanup = wire.run(bson::doc! {
        "delete": "docs", "$db": "default", "deletes": [
            {"q": {"_id": Bson::ObjectId(auto_oid)}, "limit": 1},
        ],
    });
    assert_ok(&cleanup, "cleanup generated id");
    assert_eq!(n_of(&cleanup), 1);

    let text_index = wire.run(bson::doc! {
        "createIndexes": "docs", "$db": "default",
        "indexes": [{"key": {"title": "text"}, "name": "title_text"}],
    });
    assert_eq!(text_index.get_i32("code").ok(), Some(2), "{text_index:?}");
    assert!(
        text_index
            .get_str("errmsg")
            .unwrap_or_default()
            .contains("sharded: createIndexes not supported (search)"),
        "{text_index:?}"
    );
    let text_find = wire.run(bson::doc! {
        "find": "docs", "$db": "default",
        "filter": {"$text": {"$search": "alpha"}},
    });
    assert_eq!(text_find.get_i32("code").ok(), Some(2), "{text_find:?}");
    assert!(
        text_find
            .get_str("errmsg")
            .unwrap_or_default()
            .contains("sharded: find not supported (search)"),
        "{text_find:?}"
    );

    // The pre-existing standard `single_docs` collection keeps the single-store
    // surface: ObjectId `_id` and MongoDB-style text indexes/`$text`.
    let single_oid = ObjectId::new();
    let insert = wire.run(bson::doc! {
        "insert": "single_docs", "$db": "default", "documents": [
            Bson::Document(bson::doc! {
                "_id": Bson::ObjectId(single_oid),
                "group": 99,
                "title": "alpha beta",
            }),
        ],
    });
    assert_ok(&insert, "single-store ObjectId insert");
    assert_eq!(n_of(&insert), 1);
    let point = wire.run(bson::doc! {
        "find": "single_docs", "$db": "default",
        "filter": {"_id": Bson::ObjectId(single_oid)},
    });
    assert_ok(&point, "single-store ObjectId find");
    let batch = cursor_of(&point).get_array("firstBatch").unwrap().clone();
    assert_eq!(batch.len(), 1, "{point:?}");
    match &batch[0] {
        Bson::Document(doc) => assert_eq!(doc.get_object_id("_id").unwrap(), single_oid),
        other => panic!("unexpected document {other:?}"),
    }

    let create_text = wire.run(bson::doc! {
        "createIndexes": "single_docs", "$db": "default",
        "indexes": [{
            "key": {"title": "text"},
            "name": "title_text",
            "default_language": "none",
        }],
    });
    assert_ok(&create_text, "single-store text index");
    let text = wire.run(bson::doc! {
        "find": "single_docs", "$db": "default",
        "filter": {"$text": {"$search": "alpha"}},
        "projection": {"_id": 1},
    });
    assert_ok(&text, "single-store $text find");
    let text_batch = cursor_of(&text).get_array("firstBatch").unwrap().clone();
    assert_eq!(text_batch.len(), 1, "{text:?}");
    match &text_batch[0] {
        Bson::Document(doc) => assert_eq!(doc.get_object_id("_id").unwrap(), single_oid),
        other => panic!("unexpected text hit {other:?}"),
    }
}

fn options_of(wire: &mut Wire, name: &str) -> Document {
    let list = wire.run(bson::doc! {"listCollections": 1, "$db": "default"});
    assert_ok(&list, "listCollections");
    cursor_of(&list)
        .get_array("firstBatch")
        .unwrap()
        .iter()
        .find_map(|item| match item {
            Bson::Document(doc) if doc.get_str("name").ok() == Some(name) => {
                doc.get_document("options").ok().cloned()
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("listCollections must include `{name}`"))
}

/// A sharded collection has no root single-store row, so its columnar options
/// must come from the shard catalog. A single-store columnar collection keeps
/// its own options and a plain standard collection gains no `columnar` key.
#[test]
fn list_collections_reports_effective_columnar_options_for_sharded_catalogs() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path().join("default");
    std::fs::create_dir_all(&root).unwrap();
    let mut settings = nonodb_core::columnar::Settings {
        bucket_max_docs: 64,
        bucket_max_bytes: 65_536,
        ..Default::default()
    };
    settings.set_compression("max").unwrap();
    let collection = ShardedCollection::create(
        &root,
        "sharded_columnar",
        ShardOptions {
            shards: 1,
            map_size: 32 * 1024 * 1024,
            settings: settings.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    let catalog = collection.catalog().clone();
    collection.close();
    let store = Store::open(&root).unwrap();
    store
        .register_sharded("sharded_columnar", &catalog)
        .unwrap();
    store
        .create_collection("legacy_columnar", CollectionProfile::Columnar)
        .unwrap();
    store
        .create_collection("legacy_plain", CollectionProfile::Standard)
        .unwrap();
    store.close();

    let port = free_port();
    let _daemon = start_daemon(data.path(), port);
    let mut wire = Wire::connect(port);

    let sharded = options_of(&mut wire, "sharded_columnar");
    assert!(sharded.get_bool("sharded").unwrap());
    let columnar = sharded.get_document("columnar").unwrap();
    assert_eq!(columnar.get_i64("bucketMaxDocs").unwrap(), 64);
    assert_eq!(columnar.get_i64("bucketMaxBytes").unwrap(), 65_536);
    assert_eq!(columnar.get_str("compression").unwrap(), "max");

    let legacy = options_of(&mut wire, "legacy_columnar");
    assert!(
        legacy.get_document("columnar").is_ok(),
        "single-store columnar options must stay listed: {legacy:?}"
    );
    assert!(!legacy.contains_key("sharded"));

    let plain = options_of(&mut wire, "legacy_plain");
    assert!(
        !plain.contains_key("columnar"),
        "standard collections must not gain columnar options: {plain:?}"
    );
    assert!(!plain.contains_key("sharded"));
}

/// `createIndexes` with `expireAfterSeconds` on a sharded collection must set
/// the catalog TTL, backfill the shards and survive a daemon restart. The same
/// command on a pre-existing standard collection keeps the single-store path.
#[test]
fn sharded_create_indexes_ttl_reaches_catalog_and_survives_restart() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path().join("default");
    std::fs::create_dir_all(&root).unwrap();
    let collection = ShardedCollection::create(
        &root,
        "sessions",
        ShardOptions {
            shards: 1,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    let catalog = collection.catalog().clone();
    collection.close();
    let store = Store::open(&root).unwrap();
    store.register_sharded("sessions", &catalog).unwrap();
    store
        .create_collection("legacy_sessions", CollectionProfile::Standard)
        .unwrap();
    store.close();

    let port = free_port();
    let daemon = start_daemon(data.path(), port);
    {
        let mut wire = Wire::connect(port);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let expired = bson::DateTime::from_millis(now - 3_600_000);
        let live = bson::DateTime::from_millis(now + 3_600_000);
        let insert = wire.run(bson::doc! {
            "insert": "sessions", "$db": "default", "documents": [
                Bson::Document(bson::doc! {"_id": "expired", "createdAt": expired}),
                Bson::Document(bson::doc! {"_id": "live", "createdAt": live}),
            ],
        });
        assert_ok(&insert, "sharded TTL insert");
        let create = wire.run(bson::doc! {
            "createIndexes": "sessions", "$db": "default", "indexes": [{
                "key": {"createdAt": 1}, "name": "created_ttl", "expireAfterSeconds": 60
            }],
        });
        assert_ok(&create, "sharded TTL createIndexes");
        let ids: Vec<String> = batch_ids(
            cursor_of(&wire.run(bson::doc! {
                "find": "sessions", "$db": "default", "filter": {}, "sort": {"_id": 1}
            }))
            .get_array("firstBatch")
            .unwrap(),
        );
        assert_eq!(ids, vec!["live"], "expired sharded row must be hidden");

        let insert = wire.run(bson::doc! {
            "insert": "legacy_sessions", "$db": "default", "documents": [
                Bson::Document(bson::doc! {"_id": "expired", "createdAt": expired}),
                Bson::Document(bson::doc! {"_id": "live", "createdAt": live}),
            ],
        });
        assert_ok(&insert, "standard TTL insert");
        let create = wire.run(bson::doc! {
            "createIndexes": "legacy_sessions", "$db": "default", "indexes": [{
                "key": {"createdAt": 1}, "name": "created_ttl", "expireAfterSeconds": 60
            }],
        });
        assert_ok(&create, "standard TTL createIndexes");
        let ids: Vec<String> = batch_ids(
            cursor_of(&wire.run(bson::doc! {
                "find": "legacy_sessions", "$db": "default", "filter": {}, "sort": {"_id": 1}
            }))
            .get_array("firstBatch")
            .unwrap(),
        );
        assert_eq!(ids, vec!["live"], "expired single-store row must be hidden");
    }
    drop(daemon);

    let port = free_port();
    let _daemon = start_daemon(data.path(), port);
    let mut wire = Wire::connect(port);
    for name in ["sessions", "legacy_sessions"] {
        let ids: Vec<String> = batch_ids(
            cursor_of(&wire.run(bson::doc! {
                "find": name, "$db": "default", "filter": {}, "sort": {"_id": 1}
            }))
            .get_array("firstBatch")
            .unwrap(),
        );
        assert_eq!(ids, vec!["live"], "`{name}` TTL must survive a restart");
    }
}

/// End-to-end ObjectId `_id` contract over the wire on a multi-shard and a
/// one-shard sharded collection: insertOne (explicit and driver-generated),
/// upsert with and without an exact `_id`, point find/update/delete, `$in`,
/// mixed string/ObjectId BSON sort order, and BSON ObjectId ids in replies.
#[test]
fn sharded_object_id_wire_roundtrip_upserts_and_mixed_sort_order() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path().join("default");
    std::fs::create_dir_all(&root).unwrap();
    let mut catalogs = Vec::new();
    for (name, shards) in [("multi", 3usize), ("one", 1usize)] {
        let collection = ShardedCollection::create(
            &root,
            name,
            ShardOptions {
                shards,
                map_size: 64 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        catalogs.push((name, collection.catalog().clone()));
        collection.close();
    }
    let store = Store::open(&root).unwrap();
    for (name, catalog) in &catalogs {
        store.register_sharded(name, catalog).unwrap();
    }
    store.close();
    let port = free_port();
    let _daemon = start_daemon(data.path(), port);
    let mut wire = Wire::connect(port);

    let first = |reply: &Document, context: &str| -> Document {
        assert_ok(reply, context);
        let batch = cursor_of(reply).get_array("firstBatch").unwrap().clone();
        match batch.first() {
            Some(Bson::Document(doc)) => doc.clone(),
            other => panic!("{context}: expected one document, got {other:?}"),
        }
    };
    let documents = |reply: &Document, context: &str| -> Vec<Document> {
        assert_ok(reply, context);
        cursor_of(reply)
            .get_array("firstBatch")
            .unwrap()
            .iter()
            .map(|item| match item {
                Bson::Document(doc) => doc.clone(),
                other => panic!("{context}: unexpected item {other:?}"),
            })
            .collect()
    };
    let upserted_id = |reply: &Document, context: &str| -> ObjectId {
        assert_ok(reply, context);
        let upserted = reply.get_array("upserted").unwrap();
        assert_eq!(upserted.len(), 1, "{context}: {reply:?}");
        match &upserted[0] {
            Bson::Document(entry) => entry.get_object_id("_id").unwrap(),
            other => panic!("{context}: unexpected upserted entry {other:?}"),
        }
    };

    for coll in ["multi", "one"] {
        let oid_a = ObjectId::parse_str("000000000000000000000001").unwrap();
        let oid_b = ObjectId::parse_str("ffffffffffffffffffffffff").unwrap();

        // Explicit ObjectId and string `_id` values share one collection.
        let insert = wire.run(bson::doc! {
            "insert": coll, "$db": "default", "documents": [
                {"_id": "a-string", "kind": "string", "v": 0},
                {"_id": Bson::ObjectId(oid_b), "kind": "b", "v": 1},
                {"_id": Bson::ObjectId(oid_a), "kind": "a", "v": 1},
            ],
        });
        assert_ok(&insert, coll);
        assert_eq!(n_of(&insert), 3);

        // Missing `_id` generates a BSON ObjectId, not a UUID string.
        let auto = wire.run(bson::doc! {
            "insert": coll, "$db": "default", "documents": [{"kind": "auto", "v": 5}],
        });
        assert_ok(&auto, coll);
        let auto_doc = first(
            &wire.run(bson::doc! {
                "find": coll, "$db": "default", "filter": {"kind": "auto"},
            }),
            coll,
        );
        let auto_oid = auto_doc.get_object_id("_id").unwrap();

        // BSON sort order: strings precede ObjectIds; ObjectIds sort by bytes.
        let sorted = documents(
            &wire.run(bson::doc! {
                "find": coll, "$db": "default",
                "filter": {"kind": {"$in": ["string", "a", "b"]}},
                "sort": {"_id": 1},
            }),
            coll,
        );
        assert_eq!(sorted.len(), 3, "{sorted:?}");
        assert_eq!(sorted[0].get_str("_id").unwrap(), "a-string");
        assert_eq!(sorted[1].get_object_id("_id").unwrap(), oid_a);
        assert_eq!(sorted[2].get_object_id("_id").unwrap(), oid_b);

        // `$in` over mixed string/ObjectId values.
        let mixed_in = documents(
            &wire.run(bson::doc! {
                "find": coll, "$db": "default",
                "filter": {"_id": {"$in": ["a-string", Bson::ObjectId(oid_b)]}},
                "sort": {"_id": 1},
            }),
            coll,
        );
        assert_eq!(mixed_in.len(), 2, "{mixed_in:?}");

        // Point update and find and delete by ObjectId.
        let update = wire.run(bson::doc! {
            "update": coll, "$db": "default", "updates": [
                {"q": {"_id": Bson::ObjectId(oid_a)}, "u": {"$set": {"v": 11}}},
            ],
        });
        assert_ok(&update, coll);
        assert_eq!(n_of(&update), 1);
        let point = first(
            &wire.run(bson::doc! {
                "find": coll, "$db": "default", "filter": {"_id": Bson::ObjectId(oid_a)},
            }),
            coll,
        );
        assert_eq!(point.get_i32("v").unwrap(), 11);

        // Upsert with an exact ObjectId keeps that id.
        let oid_new = ObjectId::parse_str("0000000000000000000000aa").unwrap();
        let exact_upsert = wire.run(bson::doc! {
            "update": coll, "$db": "default", "updates": [{
                "q": {"_id": Bson::ObjectId(oid_new)},
                "u": {"$set": {"kind": "exact-upsert", "v": 3}},
                "upsert": true,
            }],
        });
        assert_eq!(upserted_id(&exact_upsert, coll), oid_new);

        // Upsert without `_id` gets a generated BSON ObjectId and reports it.
        let auto_upsert = wire.run(bson::doc! {
            "update": coll, "$db": "default", "updates": [{
                "q": {"kind": "auto-upsert"},
                "u": {"$set": {"v": 9}},
                "upsert": true,
            }],
        });
        let auto_upsert_oid = upserted_id(&auto_upsert, coll);
        let found = first(
            &wire.run(bson::doc! {
                "find": coll, "$db": "default",
                "filter": {"_id": Bson::ObjectId(auto_upsert_oid)},
            }),
            coll,
        );
        assert_eq!(found.get_i32("v").unwrap(), 9);

        // findAndModify upsert without `_id` reports the ObjectId in both the
        // document and lastErrorObject.upserted.
        let fam = wire.run(bson::doc! {
            "findAndModify": coll, "$db": "default",
            "query": {"kind": "fam-auto"},
            "update": {"$set": {"v": 4}},
            "upsert": true,
            "new": true,
        });
        assert_ok(&fam, coll);
        let fam_value = fam.get_document("value").unwrap();
        let fam_oid = fam_value.get_object_id("_id").unwrap();
        let last_error = fam.get_document("lastErrorObject").unwrap();
        assert_eq!(last_error.get_object_id("upserted").unwrap(), fam_oid);

        let delete = wire.run(bson::doc! {
            "delete": coll, "$db": "default", "deletes": [
                {"q": {"_id": Bson::ObjectId(oid_a)}, "limit": 1},
                {"q": {"_id": Bson::ObjectId(auto_oid)}, "limit": 1},
            ],
        });
        assert_ok(&delete, coll);
        assert_eq!(n_of(&delete), 2);
        let gone = documents(
            &wire.run(bson::doc! {
                "find": coll, "$db": "default",
                "filter": {"_id": Bson::ObjectId(oid_a)},
            }),
            coll,
        );
        assert!(gone.is_empty(), "{gone:?}");
    }
}

fn seed_timeseries(data: &Path) {
    let root = data.join("default");
    std::fs::create_dir_all(&root).unwrap();
    let mut settings = TimeSeriesSettings::new("ts");
    settings.meta_field = Some("device".into());
    let sharded = ShardedCollection::create(
        &root,
        "ts_sharded",
        ShardOptions {
            shards: 2,
            map_size: 64 * 1024 * 1024,
            timeseries: Some(settings.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    let catalog = sharded.catalog().clone();
    sharded.close();
    let store = Store::open(&root).unwrap();
    store.register_sharded("ts_sharded", &catalog).unwrap();
    store
        .create_timeseries_collection("ts_single", &settings)
        .unwrap();
    store.close();
}

#[test]
fn timeseries_wire_insert_does_not_inject_object_id_and_rejects_explicit_object_id() {
    let data = tempfile::tempdir().unwrap();
    seed_timeseries(data.path());
    let port = free_port();
    let _daemon = start_daemon(data.path(), port);
    let mut wire = Wire::connect(port);
    let ts = bson::DateTime::from_millis(1_700_000_000_000);

    for coll in ["ts_single", "ts_sharded"] {
        // A document without `_id` must not receive a wire-generated ObjectId;
        // the time-series writer owns the synthetic string id.
        let insert = wire.run(bson::doc! {
            "insert": coll, "$db": "default", "documents": [
                {"ts": ts, "device": "a", "v": 1},
            ],
        });
        assert_ok(&insert, coll);
        assert_eq!(n_of(&insert), 1, "{coll}: {insert:?}");
        let find = wire.run(bson::doc! {
            "find": coll, "$db": "default", "filter": {"device": "a"},
        });
        assert_ok(&find, coll);
        let batch = cursor_of(&find).get_array("firstBatch").unwrap().clone();
        assert_eq!(batch.len(), 1, "{coll}: {find:?}");
        match &batch[0] {
            Bson::Document(doc) => {
                assert!(
                    matches!(doc.get("_id"), Some(Bson::String(_))),
                    "{coll}: synthetic id must be a string: {doc:?}"
                );
                assert_eq!(doc.get_i32("v").unwrap(), 1);
            }
            other => panic!("{coll}: unexpected document {other:?}"),
        }

        // An explicit client ObjectId `_id` is still rejected with a clear
        // policy error on both single-store and sharded time-series targets.
        let oid = ObjectId::new();
        let rejected = wire.run(bson::doc! {
            "insert": coll, "$db": "default", "documents": [
                {"_id": Bson::ObjectId(oid), "ts": ts, "device": "b", "v": 2},
            ],
        });
        let message = if let Ok(errors) = rejected.get_array("writeErrors") {
            match errors.first() {
                Some(Bson::Document(doc)) => doc.get_str("errmsg").unwrap().to_string(),
                other => panic!("{coll}: unexpected writeErrors entry {other:?}"),
            }
        } else {
            assert!(
                rejected.get_f64("ok").unwrap_or(1.0) != 1.0,
                "{coll}: expected a write error: {rejected:?}"
            );
            rejected.get_str("errmsg").unwrap().to_string()
        };
        assert!(
            message.contains("time-series `_id` must be a string"),
            "{coll}: unexpected error: {rejected:?}"
        );

        // Explicit string ids are accepted over the wire.
        let string_insert = wire.run(bson::doc! {
            "insert": coll, "$db": "default", "documents": [
                {"_id": "row-1", "ts": ts, "device": "c", "v": 3},
            ],
        });
        assert_ok(&string_insert, coll);
        assert_eq!(n_of(&string_insert), 1, "{coll}: {string_insert:?}");
        let count = wire.run(bson::doc! {"count": coll, "$db": "default", "query": {}});
        assert_ok(&count, coll);
        assert_eq!(
            n_of(&count),
            2,
            "{coll}: rejected ObjectId insert must not persist"
        );
    }
}

#[test]
fn timeseries_wire_sharded_mixed_batch_rejects_bad_id_before_any_commit() {
    let data = tempfile::tempdir().unwrap();
    seed_timeseries(data.path());
    let port = free_port();
    let _daemon = start_daemon(data.path(), port);
    let mut wire = Wire::connect(port);
    let ts = bson::DateTime::from_millis(1_700_000_000_000);
    let oid = ObjectId::new();

    // One valid document plus one with a client ObjectId `_id`: the whole
    // batch must fail before any shard commits, never as `partial_commit`.
    let rejected = wire.run(bson::doc! {
        "insert": "ts_sharded", "$db": "default", "documents": [
            {"ts": ts, "device": "a", "v": 1},
            {"_id": Bson::ObjectId(oid), "ts": ts, "device": "b", "v": 2},
        ],
    });
    assert_ne!(
        rejected.get_f64("ok").unwrap_or(1.0),
        1.0,
        "mixed batch must fail: {rejected:?}"
    );
    assert_eq!(rejected.get_i32("code").unwrap(), 2, "{rejected:?}");
    assert_eq!(
        rejected.get_str("codeName").unwrap(),
        "BadValue",
        "{rejected:?}"
    );
    assert!(
        rejected
            .get_str("errmsg")
            .unwrap_or_default()
            .contains("time-series `_id` must be a string"),
        "unexpected error: {rejected:?}"
    );
    let count = wire.run(bson::doc! {"count": "ts_sharded", "$db": "default", "query": {}});
    assert_ok(&count, "ts_sharded");
    assert_eq!(
        n_of(&count),
        0,
        "rejected mixed batch must not commit any document"
    );

    // The same batch shape with string ids succeeds.
    let accepted = wire.run(bson::doc! {
        "insert": "ts_sharded", "$db": "default", "documents": [
            {"_id": "row-a", "ts": ts, "device": "a", "v": 1},
            {"_id": "row-b", "ts": ts, "device": "b", "v": 2},
        ],
    });
    assert_ok(&accepted, "ts_sharded");
    assert_eq!(n_of(&accepted), 2, "{accepted:?}");
}
