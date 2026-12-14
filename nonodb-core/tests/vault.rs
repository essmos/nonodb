//! Field-level vault (T16): per-field encryption, blind equality indexes and
//! per-tenant isolation on one store and on a 10-shard logical collection.
//!
//! The contract is the upstream per-field model documented in `docs/vault.md`:
//! a clear tenant field, encrypted fields inside `_enc.fields`, HKDF subkeys,
//! AAD binding collection/tenant/`_id`/field/`kid`/policy, and deterministic
//! `bidx` equality indexes.

use nonodb_core::field_vault::{Context, FieldType, Policy};
use nonodb_core::shard::{ShardOptions, ShardedCollection, ShardedVault};
use nonodb_core::{CollectionProfile, FindQuery, Store, VaultKey};
use serde_json::{json, Value};
use tempfile::TempDir;

fn store() -> (TempDir, Store) {
    let dir = TempDir::new().unwrap();
    let store = Store::open(dir.path()).unwrap();
    (dir, store)
}

fn key(byte: u8) -> VaultKey {
    VaultKey::from_bytes([byte; 32])
}

fn policy() -> Policy {
    serde_json::from_value(json!({
        "version": 1,
        "tenant_field": "tenant_id",
        "fields": {
            "tenant_id": {"encrypted": false, "type": "string", "index": true},
            "user_id":   {"encrypted": false, "type": "string", "index": true, "unique": true},
            "username":  {"encrypted": false, "type": "string", "index": true},
            "email":     {"encrypted": true, "type": "string", "search": "equality",
                          "index": true, "normalize": "lower"},
            "profile":   {"encrypted": true, "type": "json"}
        }
    }))
    .unwrap()
}

fn vault_collection<'a>(
    store: &'a Store,
    name: &str,
    tenant: &str,
    kid: &str,
    k: &VaultKey,
) -> nonodb_core::Collection<'a> {
    let _ = store
        .create_collection(name, CollectionProfile::Vault)
        .unwrap();
    let mut wtxn = store.write_txn().unwrap();
    store
        .set_field_vault_policy_in(&mut wtxn, name, &policy())
        .unwrap();
    let c = store.collection_in(&mut wtxn, name).unwrap();
    let specs = nonodb_core::field_vault::index_specs(&policy());
    c.create_indexes_txn(&mut wtxn, &specs).unwrap();
    wtxn.commit().unwrap();
    store
        .collection(name)
        .unwrap()
        .with_field_vault(k.clone(), tenant, kid)
        .unwrap()
}

fn self_policy() -> Policy {
    policy()
}

fn doc(id: &str, tenant: &str, email: &str) -> Value {
    json!({
        "_id": id,
        "tenant_id": tenant,
        "user_id": id,
        "username": format!("user-{id}"),
        "email": email,
        "profile": {"display": "Alice", "age": 30},
    })
}

fn code(error: nonodb_core::Error) -> String {
    match error {
        nonodb_core::Error::Vault { code, .. } => code.to_string(),
        other => format!("{other:?}"),
    }
}

#[test]
fn policy_validation_requires_a_clear_string_tenant_field() {
    let mut p = policy();
    p.tenant_field = None;
    assert_eq!(code(p.validate().unwrap_err()), "invalid_encryption_policy");

    let mut p = policy();
    p.fields.get_mut("tenant_id").unwrap().encrypted = true;
    assert_eq!(code(p.validate().unwrap_err()), "invalid_encryption_policy");

    let mut p = policy();
    p.fields.get_mut("tenant_id").unwrap().kind = FieldType::Int;
    assert_eq!(code(p.validate().unwrap_err()), "invalid_encryption_policy");

    let mut p = policy();
    p.fields.get_mut("email").unwrap().unique = true;
    p.fields.get_mut("email").unwrap().index = false;
    assert_eq!(code(p.validate().unwrap_err()), "invalid_encryption_policy");
}

#[test]
fn fields_round_trip_and_unknown_fields_are_encrypted() {
    let (_dir, store) = store();
    let k = key(7);
    let c = vault_collection(&store, "users", "acme", "acme:v1", &k);
    c.insert_one(doc("u-1", "acme", "Alice@Example.com"))
        .unwrap();

    // The clear tenant and clear fields are readable as stored JSON; the
    // encrypted values are not.
    let rtxn = store.read_txn().unwrap();
    let raw: Value = serde_json::from_slice(
        store
            .env()
            .open_database::<nonodb_core::heed::types::Bytes, nonodb_core::heed::types::Bytes>(
                &rtxn,
                Some("users"),
            )
            .unwrap()
            .unwrap()
            .get(&rtxn, b"u-1")
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    rtxn.commit().unwrap();
    assert_eq!(raw["tenant_id"], "acme");
    assert_eq!(raw["username"], "user-u-1");
    assert!(raw.get("email").is_none());
    assert!(raw.get("profile").is_none());
    assert!(raw["_enc"]["fields"]["email"]["ct"].is_string());
    assert!(raw["_enc"]["fields"]["email"]["bidx"].is_string());

    let out = c.find_one(&json!({"_id": "u-1"})).unwrap().unwrap();
    assert_eq!(out, doc("u-1", "acme", "Alice@Example.com"));
}

#[test]
fn blind_index_equality_is_normalized_and_range_is_refused() {
    let (_dir, store) = store();
    let k = key(8);
    let c = vault_collection(&store, "users", "acme", "acme:v1", &k);
    c.insert_one(doc("u-1", "acme", "Alice@Example.com"))
        .unwrap();
    c.insert_one(doc("u-2", "acme", "bob@example.com")).unwrap();

    let hits = c
        .find(&FindQuery {
            filter: json!({"email": " ALICE@example.com "}),
            projection: None,
            sort: Vec::new(),
            skip: 0,
            limit: None,
            comment: None,
            max_time_ms: None,
            hint: None,
        })
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["_id"], "u-1");

    let hits = c
        .find(&FindQuery {
            filter: json!({"email": {"$in": ["bob@example.com"]}}),
            projection: None,
            sort: Vec::new(),
            skip: 0,
            limit: None,
            comment: None,
            max_time_ms: None,
            hint: None,
        })
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["_id"], "u-2");

    let err = c
        .find(&FindQuery {
            filter: json!({"email": {"$gt": "a"}}),
            projection: None,
            sort: Vec::new(),
            skip: 0,
            limit: None,
            comment: None,
            max_time_ms: None,
            hint: None,
        })
        .unwrap_err();
    assert_eq!(code(err), "unsupported_encrypted_operation");

    // A field without an equality blind index is not searchable at all.
    let err = c
        .find(&FindQuery {
            filter: json!({"profile": {"$eq": "x"}}),
            projection: None,
            sort: Vec::new(),
            skip: 0,
            limit: None,
            comment: None,
            max_time_ms: None,
            hint: None,
        })
        .unwrap_err();
    assert_eq!(code(err), "encrypted_field_not_searchable");
}

#[test]
fn tenant_mismatch_and_cross_tenant_reads_are_typed() {
    let (_dir, store) = store();
    let k = key(9);
    let acme = vault_collection(&store, "users", "acme", "acme:v1", &k);
    acme.insert_one(doc("u-1", "acme", "a@example.com"))
        .unwrap();

    // A document with a different clear tenant is refused on write.
    let err = acme
        .insert_one(doc("u-2", "other", "b@example.com"))
        .unwrap_err();
    assert_eq!(code(err), "tenant_mismatch");

    // A filter naming another tenant is refused.
    let err = acme.find_one(&json!({"tenant_id": "other"})).unwrap_err();
    assert_eq!(code(err), "tenant_mismatch");

    // Tenant B cannot read tenant A's document by `_id`.
    let other = store
        .collection("users")
        .unwrap()
        .with_field_vault(key(10), "other", "other:v1")
        .unwrap();
    assert!(other.find_one(&json!({"_id": "u-1"})).unwrap().is_none());

    // Ciphertext cannot be moved to another field/document: AAD binds
    // collection, tenant, `_id`, field name, `kid` and policy version.
    let query = FindQuery {
        filter: json!({"_id": "u-1"}),
        projection: None,
        sort: Vec::new(),
        skip: 0,
        limit: Some(1),
        comment: None,
        max_time_ms: None,
        hint: None,
    };
    let mut raw = acme
        .find_stored(&query)
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    let email = raw["_enc"]["fields"]["email"].clone();
    raw["_enc"]["fields"]["profile"] = email;
    raw["_enc"]["fields"]
        .as_object_mut()
        .unwrap()
        .remove("email");
    let ctx = Context::new(k.clone(), "acme", "acme:v1").unwrap();
    let err = nonodb_core::field_vault::decrypt_document(&raw, &policy(), &ctx, "users", "u-1")
        .unwrap_err();
    assert_eq!(code(err), "decryption_failed");
}

#[test]
fn sharded_vault_ten_shards_enforces_the_same_contract() {
    let dir = TempDir::new().unwrap();
    let options = ShardOptions {
        shards: 10,
        map_size: 64 * 1024 * 1024,
        settings: Default::default(),
        key: nonodb_core::shard::ShardKey::Hash,
        timeseries: None,
        encryption: Some(policy()),
    };
    let collection = ShardedCollection::create(dir.path(), "users", options).unwrap();
    assert_eq!(collection.catalog().profile, "vault");
    assert_eq!(collection.catalog().shard_count(), 10);
    assert!(collection.catalog().encryption.is_some());
    for shard in 0..10 {
        let c = collection.collection(shard).unwrap();
        let policy = c.field_vault_policy();
        assert!(policy.is_some(), "shard {shard} has no vault policy");
        assert_eq!(policy.unwrap(), &self_policy());
    }

    let acme_key = key(11);
    let acme = ShardedVault::new(&collection, acme_key.clone(), "acme", "acme:v1").unwrap();
    let beta = ShardedVault::new(&collection, key(12), "beta", "beta:v1").unwrap();

    // Write 100 documents per tenant; routing is hash(_id) so they spread
    // across all ten shards.
    for i in 0..100 {
        acme.insert_one(doc(
            &format!("u-{i}"),
            "acme",
            &format!("acme{i}@example.com"),
        ))
        .unwrap();
        beta.insert_one(doc(
            &format!("b-{i}"),
            "beta",
            &format!("beta{i}@example.com"),
        ))
        .unwrap();
    }
    let mut used = std::collections::BTreeSet::new();
    for i in 0..100 {
        used.insert(collection.shard_for(&format!("u-{i}")));
    }
    assert_eq!(used.len(), 10, "expected all ten shards to hold documents");

    // Tenant isolation: every read injects the request tenant, even with an
    // empty filter, and `_id` from another tenant resolves to nothing.
    let acme_all = acme
        .find(&FindQuery {
            filter: json!({}),
            projection: None,
            sort: Vec::new(),
            skip: 0,
            limit: None,
            comment: None,
            max_time_ms: None,
            hint: None,
        })
        .unwrap();
    assert_eq!(acme_all.len(), 100);
    assert!(acme_all.iter().all(|d| d["tenant_id"] == "acme"));
    assert!(beta.find_one(&json!({"_id": "u-1"})).unwrap().is_none());

    // Clear-field and blind-index equality both work across shards.
    assert_eq!(
        acme.find_one(&json!({"username": "user-u-42"}))
            .unwrap()
            .unwrap()["_id"],
        "u-42"
    );
    assert_eq!(
        acme.find_one(&json!({"email": "ACME42@example.com"}))
            .unwrap()
            .unwrap()["_id"],
        "u-42"
    );
    assert_eq!(acme.count(&json!({"username": "user-u-7"})).unwrap(), 1);

    // Update and delete keep encryption and tenant scope.
    let out = acme
        .update(
            &json!({"_id": "u-5"}),
            &json!({"$set": {"email": "new5@example.com", "profile": {"x": 1}}}),
            false,
            false,
            &[],
        )
        .unwrap();
    assert_eq!(out.modified, 1);
    assert_eq!(
        acme.find_one(&json!({"email": "new5@example.com"}))
            .unwrap()
            .unwrap()["_id"],
        "u-5"
    );
    assert_eq!(acme.delete(&json!({"_id": "u-6"}), false).unwrap(), 1);
    assert!(acme.find_one(&json!({"_id": "u-6"})).unwrap().is_none());
    assert_eq!(beta.count(&json!({})).unwrap(), 100);

    // `_id` is global: a duplicate from another tenant routes to the same
    // shard and fails with duplicate_key, exactly like one store.
    let err = beta
        .insert_one(doc("u-7", "beta", "dup@example.com"))
        .unwrap_err();
    match err {
        nonodb_core::Error::DuplicateKey(id) => assert_eq!(id, "u-7"),
        other => panic!("expected duplicate_key, got {other:?}"),
    }

    // A clear tenant mismatch is typed on every shard.
    let err = acme
        .insert_one(doc("u-200", "beta", "mismatch@example.com"))
        .unwrap_err();
    assert_eq!(code(err), "tenant_mismatch");

    // Rotation re-encrypts only this tenant's documents and rebuilds bidx.
    let new_key = key(13);
    let rotated = ShardedVault::new(&collection, new_key.clone(), "acme", "acme:v2")
        .unwrap()
        .with_rotation(Some(acme_key.clone()), Some("acme:v1".into()))
        .unwrap();
    assert_eq!(rotated.rotate(false).unwrap(), 99);
    let fresh = ShardedVault::new(&collection, new_key, "acme", "acme:v2").unwrap();
    assert_eq!(
        fresh
            .find_one(&json!({"email": "acme42@example.com"}))
            .unwrap()
            .unwrap()["_id"],
        "u-42"
    );
    let stale = ShardedVault::new(&collection, acme_key, "acme", "acme:v1").unwrap();
    assert_eq!(
        code(stale.find_one(&json!({"_id": "u-1"})).unwrap_err()),
        "decryption_failed"
    );

    // No plaintext of an encrypted field reaches the shard files.
    drop(collection);
    let mut checked = 0;
    for shard in 0..10 {
        let path = dir
            .path()
            .join("users")
            .join(format!("shard-{shard:04}"))
            .join("data.mdb");
        let bytes = std::fs::read(&path).unwrap();
        for needle in [
            b"acme42@example.com".as_slice(),
            b"new5@example.com".as_slice(),
            b"Alice".as_slice(),
        ] {
            assert!(
                !bytes.windows(needle.len()).any(|window| window == needle),
                "plaintext {:?} found in {}",
                String::from_utf8_lossy(needle),
                path.display()
            );
        }
        checked += 1;
    }
    assert_eq!(checked, 10);
}
