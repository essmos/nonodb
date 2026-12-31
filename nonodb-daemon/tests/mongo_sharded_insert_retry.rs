//! T52: Mongo wire sharded insert retry with an explicit request id.
//!
//! Runs the real daemon with the MongoDB wire listener enabled and speaks
//! OP_MSG directly, so the assertion covers the wire command parser, the
//! `request_id`/`requestId` alias, the deterministic auto ids and the
//! per-shard idempotency marker. No driver dependency is added.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use bson::{Bson, Document};
use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::Store;

const OP_MSG: i32 = 2013;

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

fn connect(port: u16) -> TcpStream {
    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    stream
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
    // OP_MSG: 4 flag bytes, one section of kind 0 carrying the reply document.
    assert_eq!(payload[4], 0, "expected one OP_MSG body section");
    bson::deserialize_from_slice(&payload[5..]).unwrap()
}

fn assert_ok(reply: &Document) {
    assert_eq!(
        reply.get_f64("ok").unwrap_or(0.0),
        1.0,
        "wire command failed: {reply:?}"
    );
}

fn inserted_count(reply: &Document) -> i32 {
    assert_ok(reply);
    reply.get_i32("n").unwrap_or(0)
}

fn find_ids(port: u16, request_id: i32) -> Vec<String> {
    let mut stream = connect(port);
    let command = bson::doc! {
        "find": "docs",
        "$db": "default",
        "filter": Bson::Document(Document::new()),
    };
    let reply = send(&mut stream, request_id, &command);
    assert_ok(&reply);
    reply
        .get_document("cursor")
        .unwrap()
        .get_array("firstBatch")
        .unwrap()
        .iter()
        .map(|item| match item {
            Bson::Document(document) => match document.get("_id") {
                Some(Bson::String(id)) => id.clone(),
                Some(Bson::ObjectId(id)) => format!("oid:{}", id.to_hex()),
                other => panic!("unexpected _id {other:?} in {document:?}"),
            },
            other => panic!("unexpected document {other:?}"),
        })
        .collect()
}

fn insert(port: u16, request_id: i32, id_field: Option<(&str, &str)>) -> Document {
    let mut stream = connect(port);
    let mut command = bson::doc! {
        "insert": "docs",
        "$db": "default",
        "documents": Bson::Array(vec![
            Bson::Document(bson::doc! {"v": 1}),
            Bson::Document(bson::doc! {"v": 2}),
        ]),
    };
    if let Some((field, value)) = id_field {
        command.insert(field, value);
    }
    send(&mut stream, request_id, &command)
}

fn seed(data: &Path) {
    let root = data.join("default");
    std::fs::create_dir_all(&root).unwrap();
    let collection = ShardedCollection::create(
        &root,
        "docs",
        ShardOptions {
            shards: 2,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    let catalog = collection.catalog().clone();
    collection.close();
    let store = Store::open(&root).unwrap();
    store.register_sharded("docs", &catalog).unwrap();
    store.close();
}

fn sorted(mut ids: Vec<String>) -> Vec<String> {
    ids.sort();
    ids
}

#[test]
fn mongo_sharded_insert_retry_with_request_id_is_idempotent_over_the_wire() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let port = free_port();
    let daemon = start_daemon(data.path(), port);

    // First wire insert with an explicit request id: two documents, two shards.
    assert_eq!(
        inserted_count(&insert(port, 1, Some(("request_id", "wire-retry-1")))),
        2
    );
    let ids = find_ids(port, 2);
    assert_eq!(ids.len(), 2, "unexpected documents: {ids:?}");

    // Retrying with the same id is a no-op, including the deterministic auto
    // ids the first attempt generated.
    assert_eq!(
        inserted_count(&insert(port, 3, Some(("request_id", "wire-retry-1")))),
        2
    );
    let after_retry = find_ids(port, 4);
    assert_eq!(after_retry.len(), 2, "retry duplicated documents");
    assert_eq!(sorted(ids.clone()), sorted(after_retry));

    // The camelCase alias is accepted by the same wire parser.
    assert_eq!(
        inserted_count(&insert(port, 5, Some(("requestId", "wire-retry-1")))),
        2
    );
    let after_alias = find_ids(port, 6);
    assert_eq!(after_alias.len(), 2, "requestId alias duplicated documents");

    // Without a request id the same payload is a real second insert, which
    // proves the idempotency came from the request id and not from the data.
    assert_eq!(inserted_count(&insert(port, 7, None)), 2);
    let after_plain = find_ids(port, 8);
    assert_eq!(
        after_plain.len(),
        4,
        "insert without request_id must not deduplicate"
    );
    let original = sorted(ids);
    assert_eq!(
        after_plain
            .iter()
            .filter(|id| original.contains(id))
            .count(),
        2
    );

    drop(daemon);
}

#[test]
fn mongo_sharded_insert_rejects_an_invalid_request_id() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let port = free_port();
    let daemon = start_daemon(data.path(), port);
    let mut stream = connect(port);
    let command = bson::doc! {
        "insert": "docs",
        "$db": "default",
        "documents": Bson::Array(vec![Bson::Document(bson::doc! {"v": 1})]),
        "request_id": "bad id!",
    };
    let reply = send(&mut stream, 1, &command);
    assert_eq!(reply.get_f64("ok").unwrap_or(0.0), 0.0, "{reply:?}");
    assert_eq!(reply.get_str("codeName").unwrap(), "BadValue");
    assert_eq!(find_ids(port, 2).len(), 0);
    drop(daemon);
}
