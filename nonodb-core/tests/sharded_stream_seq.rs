//! T10: the pinned global `_seq` of a sharded stream.
//!
//! The offset counter, the reservation set and the published watermark live in
//! the root store's `META_DB`, which is never sharded; the documents live in the
//! per-shard environments. These tests pin the two properties the delivery path
//! depends on:
//!
//! * the watermark never advances past an offset whose document has not landed,
//!   so a claim can never cover an event that does not exist yet;
//! * the merged read of a claimed range is one strictly increasing `_seq` order,
//!   which is what a consumer group delivers.

use serde_json::json;

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::streams::{StreamDef, SEQ_FIELD};
use nonodb_core::{FindQuery, Store};

fn open(shards: usize) -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let collection = ShardedCollection::create(
        dir.path(),
        "orders",
        ShardOptions {
            shards,
            map_size: 16 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    let catalog = collection.catalog().clone();
    collection.close();
    let store = Store::open(dir.path()).unwrap();
    store.register_sharded("orders", &catalog).unwrap();
    let mut wtxn = store.write_txn().unwrap();
    store
        .set_stream_in(&mut wtxn, &StreamDef::new("orders", "orders"))
        .unwrap();
    wtxn.commit().unwrap();
    (dir, store)
}

fn insert_seq(store: &Store, seq: u64, id: &str) {
    let collection = ShardedCollection::open(store.env().path(), "orders").unwrap();
    collection
        .insert_one(json!({"_id": id, SEQ_FIELD: seq, "seq": seq}))
        .unwrap();
    collection.close();
}

fn read_range(store: &Store, from: u64, to: u64) -> Vec<u64> {
    let collection = ShardedCollection::open(store.env().path(), "orders").unwrap();
    let rows = collection
        .find(&FindQuery {
            filter: json!({SEQ_FIELD: {"$gte": from, "$lte": to}}),
            projection: None,
            sort: vec![(SEQ_FIELD.to_string(), 1)],
            skip: 0,
            limit: Some((to - from + 1) as usize),
            comment: None,
            max_time_ms: None,
            hint: None,
        })
        .unwrap();
    collection.close();
    rows.iter()
        .filter_map(|row| row.get(SEQ_FIELD).and_then(|value| value.as_u64()))
        .collect()
}

#[test]
fn reservation_and_publication_are_one_global_counter() {
    let (_dir, store) = open(4);
    assert_eq!(store.stream_head("orders").unwrap(), 0);

    for index in 1..=40u64 {
        let mut wtxn = store.write_txn().unwrap();
        let seq = store.reserve_stream_seq_in(&mut wtxn, "orders").unwrap();
        wtxn.commit().unwrap();
        assert_eq!(seq, index, "one global counter, no per-shard numbering");

        insert_seq(&store, seq, &format!("order-{index:04}"));
        let mut wtxn = store.write_txn().unwrap();
        let published = store
            .publish_stream_seq_in(&mut wtxn, "orders", seq, true)
            .unwrap();
        wtxn.commit().unwrap();
        assert_eq!(published, seq);
    }

    assert_eq!(store.stream_head("orders").unwrap(), 40);
    assert_eq!(store.stream_allocated_head("orders").unwrap(), 40);
    assert!(store.stream_pending("orders").unwrap().is_empty());
    assert_eq!(store.stream_seq_gaps("orders").unwrap(), 0);
    assert_eq!(read_range(&store, 1, 40), (1..=40).collect::<Vec<_>>());
}

#[test]
fn committed_out_of_order_offsets_do_not_advance_the_watermark() {
    let (_dir, store) = open(3);

    // Reserve 1..=5 up front, as five concurrent shard writers would.
    let mut reserved = Vec::new();
    let mut wtxn = store.write_txn().unwrap();
    for _ in 0..5 {
        reserved.push(store.reserve_stream_seq_in(&mut wtxn, "orders").unwrap());
    }
    wtxn.commit().unwrap();
    assert_eq!(reserved, vec![1, 2, 3, 4, 5]);
    assert_eq!(store.stream_head("orders").unwrap(), 0);

    // Land them in reverse order. The watermark must stay at 0 until 1 lands.
    for seq in reserved.iter().rev() {
        insert_seq(&store, *seq, &format!("order-{seq}"));
        let mut wtxn = store.write_txn().unwrap();
        let published = store
            .publish_stream_seq_in(&mut wtxn, "orders", *seq, true)
            .unwrap();
        wtxn.commit().unwrap();
        if *seq == 1 {
            assert_eq!(published, 5, "all five are contiguous once 1 lands");
        } else {
            assert_eq!(
                published, 0,
                "offset {seq} landed but 1 has not: delivery must not skip 1"
            );
        }
    }
    assert_eq!(read_range(&store, 1, 5), vec![1, 2, 3, 4, 5]);
}

#[test]
fn abandoned_reservation_is_a_counted_gap_not_a_stall() {
    let (_dir, store) = open(2);

    let mut wtxn = store.write_txn().unwrap();
    let first = store.reserve_stream_seq_in(&mut wtxn, "orders").unwrap();
    let second = store.reserve_stream_seq_in(&mut wtxn, "orders").unwrap();
    wtxn.commit().unwrap();
    assert_eq!((first, second), (1, 2));

    insert_seq(&store, first, "order-0001");
    let mut wtxn = store.write_txn().unwrap();
    assert_eq!(
        store
            .publish_stream_seq_in(&mut wtxn, "orders", first, true)
            .unwrap(),
        1
    );
    wtxn.commit().unwrap();

    // The second write never landed. Leaving it pending would stall the
    // watermark forever; abandoning it moves the head and records the hole.
    let mut wtxn = store.write_txn().unwrap();
    assert_eq!(
        store
            .publish_stream_seq_in(&mut wtxn, "orders", second, false)
            .unwrap(),
        2
    );
    wtxn.commit().unwrap();

    assert_eq!(store.stream_head("orders").unwrap(), 2);
    assert_eq!(store.stream_seq_gaps("orders").unwrap(), 1);
    assert!(store.stream_pending("orders").unwrap().is_empty());
    assert_eq!(read_range(&store, 1, 2), vec![1]);
}

#[test]
fn sharded_prune_is_refused_instead_of_deleting_a_fresh_event() {
    let (_dir, store) = open(3);
    let mut wtxn = store.write_txn().unwrap();
    let error = store.prune_stream_in(&mut wtxn, "orders", 100).unwrap_err();
    let text = error.to_string();
    assert!(
        text.contains("sharded_stream_prune_not_wired"),
        "prune must fail closed with the typed reason, got: {text}"
    );
}

#[test]
fn sharded_events_collection_cannot_back_a_stream_yet() {
    let dir = tempfile::tempdir().unwrap();
    let collection = ShardedCollection::create(
        dir.path(),
        "_events",
        ShardOptions {
            shards: 2,
            map_size: 16 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    let catalog = collection.catalog().clone();
    collection.close();
    let store = Store::open(dir.path()).unwrap();
    store.register_sharded("_events", &catalog).unwrap();
    let mut wtxn = store.write_txn().unwrap();
    let error = store
        .set_stream_in(&mut wtxn, &StreamDef::new("_events", "_events"))
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("sharded_events_stream_not_wired"),
        "got: {error}"
    );
}
