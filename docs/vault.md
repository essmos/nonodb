# Vault collections: optional encrypted storage

Vault collections are an **opt-in** feature for data that must not be stored as
plaintext in LMDB, backups, or snapshots. They are not the default and they do
not change the behaviour of standard collections.

The trade-off is deliberate: the whole-document profile gives up most query
features in exchange for encryption and per-tenant keys; the field-level
profile keeps declared clear fields fully queryable and allows equality lookups
on encrypted fields. Volume encryption and backup encryption are separate
layers; see
[Encryption at rest](encryption-at-rest.md).

There are two vault profiles:

- `vault` encrypts the whole document and supports lookup by `_id`/`tenant_id`;
- `vault_fields` encrypts selected fields, keeps declared clear fields
  queryable, and can build equality blind indexes for encrypted fields.

Use `vault_fields` when:

- you store tenant secrets, credentials, personal notes, payment metadata, or
  other sensitive payloads;
- you need some fields, such as tenant identifiers or routing keys, to remain
  queryable;
- you want equality lookup on selected encrypted fields;
- you can keep encryption keys outside the database.

Use whole-document `vault` when you need the smallest API surface and do not
need to query any field other than `_id` and the tenant field.

Do **not** use either vault profile when:

- you need full-text, fuzzy, or vector search over encrypted values;
- you need range queries or sorting on encrypted values;
- you need true end-to-end encryption where the daemon never sees plaintext.

## Profiles

Every collection has one immutable profile:

| Profile | Behaviour |
|---|---|
| `standard` | Default. Plaintext documents, full query/index/search features. |
| `vault` | Whole-document encryption, restricted API, per-request key. |
| `vault_fields` | Per-field encryption with clear fields and equality blind indexes. |
| `timeseries` | Columnar, compressed time-series buckets. |

A collection cannot be converted from `standard` to `vault`/`vault_fields`, or
between vault profiles, in place. Create a new collection and migrate the data
instead.

Standard collections are unchanged. The vault code path is only used when the
collection metadata says `profile: "vault"` or `profile: "vault_fields"`.

## Field-level vault (`vault_fields`)

`vault_fields` is the recommended choice when only part of a document is
sensitive. The collection policy is defined by the application, not by field
names hardcoded in NonoDB.

```json
{
  "op": "create_collection",
  "coll": "users",
  "profile": "vault_fields",
  "encryption": {
    "version": 1,
    "key_scope": "tenant",
    "tenant_field": "tenant_id",
    "fields": {
      "tenant_id": {"encrypted": false, "type": "string", "index": true},
      "user_id":   {"encrypted": false, "type": "string", "index": true, "unique": true},
      "username":  {"encrypted": false, "type": "string", "index": true},
      "email":     {"encrypted": true, "type": "string", "search": "equality",
                    "index": true, "normalize": "lower"},
      "profile":   {"encrypted": true, "type": "json"}
    }
  }
}
```

Rules:

- `encrypted: false` is explicit. Clear fields behave like standard fields and
  keep normal B-tree indexes.
- Any field not listed in `fields` is encrypted by default. There is no
  plaintext fallback.
- `type` is `string`, `int`, `float`, `bool`, `date`, `bytes`, or `json`.
  It controls validation and blind-index canonicalization.
- `search: "equality"` adds a deterministic `bidx` for equality lookups.
- `normalize` is `none`, `trim`, `lower`, or `casefold`; it applies to strings.
  `casefold` currently performs Unicode lowercase matching, not full locale-aware
  case folding.
- `tenant_field` is optional. When set, it must name a clear field and NonoDB
  adds it automatically to reads and writes.
- `key_scope` documents whether keys are per tenant (`tenant`) or per collection
  (`collection`). The key itself is always supplied by the client.

### Stored format

```json
{
  "_id": "u-1",
  "tenant_id": "acme",
  "user_id": "u-1",
  "username": "alice",
  "_enc": {
    "v": 2,
    "alg": "xchacha20poly1305-hkdf-sha256",
    "kid": "acme:v3",
    "policy": 1,
    "fields": {
      "email": {"n": "base64-nonce", "ct": "base64-ciphertext", "bidx": "base64-hmac"},
      "profile": {"n": "base64-nonce", "ct": "base64-ciphertext"}
    }
  }
}
```

- Every field gets a random 24-byte nonce and its own XChaCha20-Poly1305
  ciphertext.
- Encryption and blind-index keys are derived with HKDF-SHA256 from the tenant
  key, separately for `enc` and `idx` and separately per field name.
- AAD binds collection, tenant, `_id`, field name, `kid`, and policy version.
  Copying a ciphertext to another field or document fails decryption.
- `bidx = HMAC-SHA256(idx_key, canonical(value))`. It is deterministic and
  leaks equality patterns and frequency; it is not order-preserving.
- Keys are never stored in LMDB, backups, snapshots, or logs. Only `kid` is
  stored.

### Query support

| Operation on a field | Clear field | Encrypted + `search: equality` | Encrypted without blind index |
|---|---|---|---|
| `=`, `$eq`, `$in` | ✅ | ✅ via `bidx` | ❌ `encrypted_field_not_searchable` |
| range (`$gt`, `$gte`, `$lt`, `$lte`) | ✅ | ❌ | ❌ |
| sort | ✅ | ❌ | ❌ |
| regex | ✅ | ❌ | ❌ |
| full-text / fuzzy / vector | ✅ | ❌ | ❌ |
| `$exists` | ✅ | ❌ | ❌ |
| unique index | ✅ | ✅ on `bidx` | ❌ |
| compound index | ✅ | ✅ mixed with clear fields | ❌ |
| `$project` inclusion/exclusion | ✅ | ✅ after decrypt | ✅ after decrypt |
| `$group` / computed `$project` on field | ✅ | ❌ | ❌ |

Find projections are applied after decryption. Aggregation `$match` stages are
rewritten; `$project` may include or exclude encrypted fields, but computed
expressions over them are rejected. Other stages that reference encrypted
fields return `unsupported_encrypted_operation`.

`explain` supports `vault_fields`: it rewrites the filter to `bidx`, reports the
logical field names, and never returns ciphertext or keys. Whole-document
`vault` collections still do not support `explain`.

Automatic change events and replication capture the stored document, never the
decrypted image. An event for a `vault_fields` update therefore contains `_enc`
with ciphertext and `bidx`; filters and projections see stored paths, not
logical field names.

Equality leaks patterns: identical normalized values produce the same `bidx`.
An observer with LMDB access can therefore group equal values and estimate
frequency. The ciphertext itself remains randomized. Do not use `bidx` for
low-entropy secrets unless that leakage is acceptable.

### Rotation and migration

`rotate_vault_fields_key` re-encrypts every document and rebuilds every blind
index in one writer transaction. Send the new key in the normal vault headers
and the previous key in the body:

```json
{
  "op": "rotate_vault_fields_key",
  "coll": "users",
  "old_key_id": "acme:v1",
  "old_key": "<base64-old-key>",
  "dry_run": true
}
```

`dry_run: true` decrypts and re-encrypts in memory to validate every document
and reports `documents` without writing. `rotated` is `0` and `dry_run` is
`true`. Omit `dry_run` or set it to `false` to perform the rotation.

`migrate_vault_fields` converts a whole-document `vault` collection into a new
`vault_fields` collection. Source credentials are in the body; target
credentials are the vault headers. Use `"dry_run": true` first:

```json
{
  "op": "migrate_vault_fields",
  "source": "users_v1",
  "target": "users",
  "encryption": { "...": "policy" },
  "source_key_id": "acme:v1",
  "source_key": "<base64-source-key>",
  "dry_run": true
}
```

`dry_run: true` validates the source key and policy and reports the document
count without creating the target or writing any document. A real run creates
the target when it is absent; existing target documents are never replaced, and
a duplicate `_id` fails the migration. A requested policy must match the
target's stored policy.

### Backup, restore, replication, and PITR

Backups, snapshots, replicas, and PITR copy the stored `_enc` envelope
byte-for-byte. They do not copy keys. Keep the key material in the same escrow
and retention policy as the backup: a restore without the matching `kid` and
key cannot decrypt, and a wrong key returns `decryption_failed`. Blind indexes
are stored in the same envelope, so equality lookups keep working after restore,
replica promotion, or point-in-time recovery without rebuilding them. Rebuild
any non-vault search sidecars separately, as for any other collection.

## Creating a vault collection

```json
{
  "op": "create_collection",
  "coll": "vault",
  "profile": "vault"
}
```

Response:

```json
{"ok": true, "result": {"created": "vault", "profile": "vault"}}
```

An existing collection with a different profile is rejected with
`vault_profile_immutable`.

Standard collections can still be created implicitly on first write, or
explicitly with `profile: "standard"`.

## Credentials: headers, not JSON bodies

Every request against a vault collection must include all three headers:

```http
X-NonoDB-Tenant: acme
X-NonoDB-Key-Id: acme:v1
X-NonoDB-Key: <base64-encoded-32-byte-key>
```

| Header | Meaning |
|---|---|
| `X-NonoDB-Tenant` | Tenant id; must match the document's plaintext `tenant_id`. |
| `X-NonoDB-Key-Id` | Key version identifier stored in the envelope; used for rotation and diagnostics. |
| `X-NonoDB-Key` | 32-byte tenant key, standard or URL-safe base64. |

Rules:

- The key is **never** placed in the request body.
- The daemon never logs these headers.
- Missing headers return `vault_key_required`.
- Sending vault headers to a standard collection returns `vault_key_unexpected`.
- A malformed or wrong-length key returns `invalid_vault_key`.
- A wrong key, wrong tenant on a decrypting operation, or corrupted envelope returns `decryption_failed`.
- A lookup by `_id` under a different tenant simply returns no document.

The key id is not a secret. The key itself is.

Generate a key:

```bash
python3 -c 'import base64, os; print(base64.b64encode(os.urandom(32)).decode())'
```

Store it in your secret manager or environment. Do not commit it to the
repository.

The MongoDB wire listener does not carry these per-request headers, so do not
point a MongoDB driver at a vault collection. Use the native NonoDB client or
the HTTP/JSON API for vault access; standard collections remain available to
MongoDB drivers.

## Stored format

A vault document is stored as:

```json
{
  "_id": "8f2c...",
  "tenant_id": "acme",
  "_enc": {
    "v": 1,
    "alg": "xchacha20poly1305",
    "kid": "acme:v1",
    "n": "base64-nonce",
    "ct": "base64-ciphertext"
  }
}
```

Details:

- `_id` and `tenant_id` remain plaintext so the primary key and tenant isolation
  work without decrypting every document.
- The complete original document, including its own `_id` and `tenant_id`, is
  encrypted into `_enc.ct`.
- `alg` is XChaCha20-Poly1305.
- `n` is a random 24-byte nonce.
- `kid` is the key id from the request.
- Associated data (AAD) binds the ciphertext to the collection, tenant, `_id`,
  and key id. Moving an envelope to another document or tenant fails
  decryption.
- The envelope version is `v: 1` for future migration.

## Supported operations

| Operation | Vault support |
|---|---|
| `create_collection` | ✅ with `profile: "vault"` |
| `insert` | ✅ with headers |
| `insert_many` | ✅ with headers, same tenant |
| `find` | ✅ only `_id` / `tenant_id` filters |
| `find_one` | ✅ only `_id` / `tenant_id` filters |
| `count` | ✅ only `_id` / `tenant_id` filters |
| `update` | ✅ exactly one document, by `_id` |
| `delete` | ✅ exactly one document, by `_id` |
| `history` | ✅ with headers; snapshots are decrypted |
| `get_version` | ✅ with headers; snapshot is decrypted |
| `set_collection_ttl` / `get_collection_ttl` | ✅ insertion-based expiry metadata is plaintext |
| `set_collection_ttl_after` / `backfill_collection_ttl` | ❌ date-field TTL is not supported for vault collections |
| `search` | ❌ `unsupported_encrypted_operation` |
| `fuzzy` | ❌ `unsupported_encrypted_operation` |
| `aggregate` | ❌ `unsupported_encrypted_operation` |
| `create_index` | ❌ `unsupported_encrypted_operation` |
| `create_text_index` | ❌ `unsupported_encrypted_operation` |
| `create_fuzzy_index` | ❌ `unsupported_encrypted_operation` |
| `list_indexes` / text / fuzzy / vector | ❌ `unsupported_encrypted_operation` |
| `batch` | ❌ vault collections cannot be read through `batch` |
| `write_batch` | ❌ vault collections cannot be written through `write_batch` |
| `list_collections` | ✅ shows collection names |

`multi` update/delete is not supported for vault collections. Update and delete
require an exact `_id`; list the documents first if you need to operate on more
than one.

## Insert

```bash
curl -s --unix-socket /tmp/nonodb.sock \
  -H 'content-type: application/json' \
  -H 'X-NonoDB-Tenant: acme' \
  -H 'X-NonoDB-Key-Id: acme:v1' \
  -H "X-NonoDB-Key: $ACME_KEY" \
  -X POST http://localhost/v1/exec \
  -d '{
    "op": "insert",
    "coll": "vault",
    "doc": {
      "tenant_id": "acme",
      "type": "invoice",
      "amount": 12000,
      "notes": "VIP customer",
      "payload": {"iban": "PL...", "ssn": "123-45-6789"}
    }
  }'
```

If `tenant_id` is omitted, the daemon injects the tenant from the header. If it is
present, it must match the header exactly. A mismatch returns `tenant_mismatch`.

## Find and count

By `_id`:

```json
{
  "op": "find_one",
  "coll": "vault",
  "filter": {"_id": "8f2c..."}
}
```

By tenant:

```json
{
  "op": "find",
  "coll": "vault",
  "filter": {"tenant_id": "acme"},
  "limit": 50
}
```

Only equality on `_id` and `tenant_id` is allowed. The daemon always injects the
authenticated tenant, so a filter cannot read another tenant's data. A filter
on any other field is rejected with `invalid_vault_filter`.

Sorting is limited to `_id` (ascending or descending) or no sort. Projection is
not supported. Listing a tenant performs a scan over the plaintext `tenant_id`
field, so use `limit` when the tenant can have many documents.

Count works without decrypting documents:

```json
{"op": "count", "coll": "vault", "filter": {"tenant_id": "acme"}}
```

## Update

```json
{
  "op": "update",
  "coll": "vault",
  "filter": {"_id": "8f2c..."},
  "update": {"$set": {"notes": "VIP, do not call after 18:00"}}
}
```

The daemon:

1. looks up the stored document by `_id`;
2. checks the plaintext `tenant_id` and decrypts the envelope;
3. applies the update to the plaintext document;
4. rejects any change to `_id` or `tenant_id`;
5. encrypts the complete updated document with a fresh nonce;
6. writes the document and its history entry in one LMDB transaction.

Upsert with an exact `_id` filter is supported:

```json
{
  "op": "update",
  "coll": "vault",
  "filter": {"_id": "8f2c..."},
  "update": {"$set": {"notes": "new"}, "$setOnInsert": {"type": "note"}},
  "upsert": true
}
```

## Delete

```json
{
  "op": "delete",
  "coll": "vault",
  "filter": {"_id": "8f2c..."}
}
```

The daemon decrypts the document before deleting it. This verifies the key and
tenant, and catches corrupted envelopes instead of deleting data that cannot be
read. The history entry is a tombstone and contains no document snapshot.

## TTL

Vault collections support insertion-based collection default TTL and the
reserved `_ttl` field. Date-field TTL is not supported for vault collections.
The document body is encrypted as usual, while the expiry timestamp and
collection/`_id` remain in the plaintext TTL sub-database. The maintenance
sweeper deletes an expired vault document without decrypting its envelope. See
[Document TTL](ttl.md).

## History

When document history is enabled for a vault collection, vault history stores
**ciphertext snapshots** in LMDB. The `history` and `get_version` responses
decrypt snapshots for the authenticated tenant:

```json
{
  "op": "history",
  "coll": "vault",
  "id": "8f2c...",
  "include_docs": true
}
```

The `doc` field in each revision is the decrypted document. Without the correct
key, history requests fail with `decryption_failed`.

History retention is global, as for standard collections. Key rotation must
account for old revisions that are still encrypted with an old key id.

## Multi-tenant layout

Prefer one shared vault collection with a plaintext `tenant_id`:

```text
vault
  _id: ...
  tenant_id: acme
  _enc: ...
```

Why:

- one collection serves many tenants (organizations, users, workspaces);
- `MAX_DBS` is 1024, so collection-per-tenant would exhaust the limit quickly;
- `_id` is globally unique, so random UUIDs avoid collisions;
- the tenant header and AAD prevent cross-tenant reads and ciphertext moves.

Do not allow a client to choose `tenant_id` independently from the key. The header
is authoritative and the daemon validates the document against it.

## Security model and limitations

This is **daemon-side encryption**, not end-to-end encryption:

- the daemon receives the plaintext document and the raw key in memory;
- the daemon decrypts before returning documents to clients;
- a compromised daemon, root user, or process memory dump can read plaintext
  and keys;
- network protection still relies on Unix socket permissions or TLS;
- the key is not stored in LMDB, so a stolen data file without the key does not
  expose document bodies;
- `_id` and `tenant_id` remain visible in the data file.

Vault collections intentionally do not provide:

- searchable encryption;
- blind indexes;
- range queries over encrypted values;
- per-field encryption with mixed plaintext/encrypted fields;
- encrypted `_id` or tenant metadata;
- protection against an attacker who can read process memory.

If you need the daemon to see only ciphertext, you need client-side encryption
and a different, more limited search design.

## Key rotation

The envelope carries `kid`, but this MVP does not store old keys inside the
daemon. Practical rotation options:

1. **Offline re-encryption:** read with the old key, write with the new key id
   and key, then retire the old key.
2. **Keyring at the application layer:** keep old keys available while old
   revisions exist, and use the matching `kid` for each document.
3. **Disable history for vault:** this shortens the retention window for old
   ciphertext but does not remove current documents.

A wrong key id is rejected before decryption. A correct key id with the wrong
key bytes returns `decryption_failed`.

## Cache, snapshots, and backups

- Vault reads are **not** stored in the daemon read cache.
- Automatic index creation is skipped for vault collections.
- Snapshots and backups contain ciphertext plus `_id`, `tenant_id`, and `kid`.
- A backup without the tenant key is not readable.
- Back up keys separately from the database, using a secret manager and a
  documented recovery procedure. See [Backup and restore](backup.md#vault-collections).
- Losing the key means losing the document bodies. `_id` and `tenant_id` remain,
  but the encrypted payload cannot be recovered.

## Error codes

| Code | Meaning |
|---|---|
| `vault_key_required` | One or more vault headers are missing. |
| `vault_key_unexpected` | Vault headers were sent to a standard collection. |
| `invalid_vault_key` | Key is not valid base64, not 32 bytes, or context is invalid. |
| `tenant_mismatch` | Header tenant, filter tenant, or document `tenant_id` disagree. |
| `decryption_failed` | Wrong key, wrong tenant, corrupted envelope, or key id mismatch. |
| `unsupported_encrypted_operation` | Operation is not available for vault collections. |
| `invalid_vault_filter` | Filter is not exact `_id` / `tenant_id`, or multi-update/delete was requested. |
| `invalid_vault_document` | `tenant_id` is not a string or the document shape is invalid. |
| `vault_profile_immutable` | Attempted to change an existing collection's profile. |
| `invalid_collection_profile` | Unknown `profile` value. |
| `not_a_vault_collection` | Collection does not exist or is not a vault collection. |

## Python client

```python
import os
from nonodb import NonoDB

key = os.environ["ACME_VAULT_KEY"]
db = NonoDB("/run/nonodb.sock")
db.create_collection("vault", profile="vault")

vault = db.vault("acme", "acme:v1", key)
docs = vault.collection("vault")

doc_id = docs.insert({
    "tenant_id": "acme",
    "type": "invoice",
    "amount": 12000,
    "notes": "VIP customer",
})

print(docs.find_one({"_id": doc_id}))
print(docs.find({"_id": doc_id}))
docs.update({"_id": doc_id}, {"$set": {"notes": "updated"}})
docs.delete({"_id": doc_id})
```

The `VaultDB` wrapper sends the three headers on every request and bypasses the
client-side read cache. `batch` and `write_batch` raise
`unsupported_encrypted_operation` for vault handles.

## Testing and benchmarks

End-to-end tests (daemon must be running):

```bash
NONODB_SOCK=/tmp/nonodb.sock python3 scripts/vault_test.py
NONODB_SOCK=/tmp/nonodb.sock python3 scripts/vault_regression_test.py
```

The regression suite covers profile immutability, header validation, tenant
isolation, key/key-id failures, allowed filters, CRUD, upsert, history, and
rejections for search/index/aggregate/batch operations.

Performance comparison (disable the daemon cache first for fair standard
measurements):

```bash
NONODB_CACHE_TTL=0 NONODB_SOCK=/tmp/nonodb.sock \
  python3 scripts/vault_bench.py --docs 5000 --iters 1000 --payload 256
```

Run the command above for representative results on the current host.

## Best-fit summary

Use a **vault collection** for a small, sensitive payload where you need
encryption at rest and can live with lookup by id or tenant.

Use a **standard collection** when you need search, indexes, aggregation,
sorting, or flexible filters. For mixed data, keep sensitive payloads in a
vault collection and store only non-sensitive queryable metadata in a standard
collection keyed by the same `_id`.
