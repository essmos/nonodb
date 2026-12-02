# Vault collections: per-tenant field encryption

`vault` is an **opt-in** collection profile for data that must not be stored as
plaintext in LMDB, backups, snapshots, replication logs, or change events.
Standard and time-series collections are unchanged.

There is one encrypted profile. It encrypts individual fields, keeps a declared
tenant field clear for routing and isolation, and can expose deterministic
equality indexes for selected encrypted fields.

Use `vault` when:

- several organizations share one collection but must not read each other's
  documents;
- every organization can supply its own 32-byte key;
- some fields, such as the tenant identifier, must stay queryable;
- equality lookup on selected encrypted fields is acceptable;
- keys can live outside the database.

Do **not** use `vault` when:

- you need range queries or sorting on encrypted values;
- you need full-text, fuzzy, or vector search on encrypted values;
- you need true end-to-end encryption where the daemon never sees plaintext;
- `bidx` equality leakage is unacceptable for low-entropy secrets.

## Collection policy

Create the collection with `profile: "vault"` and an `encryption` policy:

```json
{
  "op": "create_collection",
  "coll": "users",
  "profile": "vault",
  "encryption": {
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
  }
}
```

Rules:

- `encryption` is required. There is no plaintext fallback.
- `tenant_field` is required, must name a declared field, must be a `string`,
  and must use `encrypted: false`.
- The tenant field name is application-defined (`tenant_id`, `org_id`, ...).
  NonoDB does not hardcode it.
- `encrypted: false` is explicit. Clear fields keep normal B-tree indexes.
- Any field not listed in `fields` is encrypted by default. There is no
  plaintext fallback.
- `type` is `string`, `int`, `float`, `bool`, `date`, `bytes`, or `json`.
- `search: "equality"` adds a deterministic `bidx` for equality lookups.
- `normalize` is `none`, `trim`, `lower`, or `casefold`; it applies to strings.
  `casefold` currently performs Unicode lowercase matching, not full
  locale-aware case folding.

## Tenant keys and isolation

Every request against a vault collection carries the tenant and key:

```http
X-NonoDB-Tenant: acme
X-NonoDB-Key-Id: acme:v1
X-NonoDB-Key: <base64-encoded-32-byte-key>
```

The key is customer-managed. NonoDB stores only `kid` in the envelope. A typical
deployment gives each organization a different base key and a unique key id,
then encrypts every field with an HKDF-derived subkey:

- `enc_key = HKDF-SHA256(base_key, "enc", field)`;
- `idx_key = HKDF-SHA256(base_key, "idx", field)`;
- different fields and different purposes never share a key.

Isolation is enforced in three places:

1. On write, the clear tenant field must equal `X-NonoDB-Tenant`; a missing field
   is filled from the header. A different value returns `tenant_mismatch`.
2. On read, `tenant_field` is injected into every filter. A caller cannot ask
   for another tenant's documents by `_id` or by any other predicate.
3. AAD binds collection, tenant, `_id`, field name, `kid`, and policy version.
   Moving ciphertext to another document, field, or tenant fails decryption.
   Decryption also verifies the clear tenant field.

With different keys per organization, organization B cannot decrypt
organization A's fields even if it obtains the stored documents. The `bidx`
values are keyed per tenant, so equality lookup does not cross tenant
boundaries.

The server does not maintain an organization→key registry. Your authentication
and authorization layer must decide which principal may present which
`X-NonoDB-Tenant` and key.

## Stored format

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

- Every encrypted field gets a random 24-byte nonce and its own
  XChaCha20-Poly1305 ciphertext.
- `bidx = HMAC-SHA256(idx_key, canonical(value))`.
- `bidx` is deterministic. It leaks equality patterns and frequency; it is not
  order-preserving.
- Encrypted field **names** remain visible inside `_enc.fields`. Use separate
  collections or field naming discipline if the schema itself is sensitive.
- Full-text, fuzzy, and vector indexes are not exposed on vault collections,
  even when the target field is clear.
- Keys are never stored in LMDB, backups, snapshots, or logs. Only `kid` is
  stored.

## Query support

| Operation on a field | Clear field | Encrypted + `search: equality` | Encrypted without blind index |
|---|---|---|---|
| `=`, `$eq`, `$in` | ✅ | ✅ via `bidx` | ❌ `encrypted_field_not_searchable` |
| range (`$gt`, `$gte`, `$lt`, `$lte`) | ✅ | ❌ | ❌ |
| sort | ✅ | ❌ | ❌ |
| regex | ✅ | ❌ | ❌ |
| full-text / fuzzy / vector | ❌ not exposed on vault collections | ❌ | ❌ |
| `$exists` | ✅ | ❌ | ❌ |
| unique index | ✅ | ✅ on `bidx` | ❌ |
| compound index | ✅ | ✅ mixed with clear fields | ❌ |
| `$project` inclusion/exclusion | ✅ | ✅ after decrypt | ✅ after decrypt |
| `$group` / computed `$project` | ✅ | ❌ | ❌ |

Find projections are applied after decryption. Every aggregation injects the
request tenant before the user pipeline, so `$group` and `$count` cannot see
another tenant's documents. `$match` stages are rewritten; `$project` may
include or exclude encrypted fields, but computed expressions over them are
rejected. `$lookup`, `$graphLookup`, `$unionWith`, `$out`, and `$merge` are
rejected because they can read or write another collection; `$facet` is not
exposed. `$expr` filters are rejected on vault collections. Other stages that
reference encrypted fields return `unsupported_encrypted_operation`.

`explain` supports vault collections. It rewrites the filter to `bidx`, reports
logical field names, and never returns ciphertext or keys.

Automatic change events and replication capture the stored document, never the
decrypted image. An event for a vault update therefore contains `_enc` with
ciphertext and `bidx`.

## Rotation

`rotate_vault_key` re-encrypts **only the current tenant's documents** and
rebuilds their blind indexes in one writer transaction. Both keys travel in the
normal vault headers as `old,new` pairs:

```text
X-NonoDB-Tenant: acme
X-NonoDB-Key-Id: acme:v1,acme:v2
X-NonoDB-Key: <base64-old-key>,<base64-new-key>
```

```json
{
  "op": "rotate_vault_key",
  "coll": "users",
  "dry_run": true
}
```

`dry_run: true` decrypts and re-encrypts in memory to validate every selected
document and reports `documents` without writing. `rotated` is `0` and
`dry_run` is `true`. Omit `dry_run` or set it to `false` to perform the rotation.

Documents belonging to other tenants are skipped and keep their existing `kid`
and `bidx`. Rotate each organization separately with that organization's
headers.

## Backup, restore, replication, and PITR

Backups, snapshots, replicas, and PITR copy the stored `_enc` envelope
byte-for-byte. They do not copy keys. Keep key material in the same escrow and
retention policy as the backup.

Blind indexes are stored in the same envelope, so equality lookups keep working
after restore, replica promotion, or point-in-time recovery without rebuilding
them. A restore without the matching `kid` and key cannot decrypt; a wrong key
returns `decryption_failed`.

## CLI and GUI

Create the collection with a policy file:

```bash
cat > /tmp/users-policy.json <<'JSON'
{
  "tenant_field": "tenant_id",
  "fields": {
    "tenant_id": {"encrypted": false, "type": "string", "index": true},
    "email": {"encrypted": true, "type": "string", "search": "equality"}
  }
}
JSON
nonodb-cli create-collection users --profile vault \
  --encryption-policy /tmp/users-policy.json
```

Reads, writes, rotation, and inspection require the three vault headers over the
native HTTP API. The GUI exposes the same `vault` profile and policy editor.

## Error codes

| Code | Meaning |
|---|---|
| `vault_key_required` | One or more vault headers are missing. |
| `vault_key_unexpected` | Vault headers sent to a non-vault collection. |
| `invalid_vault_key` | Invalid or wrong-length key. |
| `tenant_mismatch` | Header, document, filter, or stored tenant disagree. |
| `decryption_failed` | Wrong key, wrong `kid`, corrupted envelope, or missing tenant field. |
| `unsupported_encrypted_operation` | Operation is not available for an encrypted field. |
| `encrypted_field_not_searchable` | Encrypted field has no equality blind index. |
| `invalid_encryption_policy` | Invalid policy, including a missing or invalid `tenant_field`. |
| `invalid_encrypted_value` | Value does not match the declared encrypted field type. |
| `invalid_vault_filter` | Malformed filter or unsupported multi-document vault write. |
| `vault_profile_immutable` | Collection profile cannot be changed in place. |

## Security limitations

- The daemon decrypts on read and sees plaintext and the raw key in memory.
  This is encryption at rest with explicit query support, not end-to-end
  encryption.
- `bidx` reveals equality patterns and frequency for indexed encrypted fields.
- Encrypted field names remain visible inside `_enc.fields`.
- Document IDs, tenant values, clear field values, and collection names remain
  visible.
- Losing the tenant key means losing that tenant's encrypted fields. Keep key
  escrow and rotation procedures alongside database backups.
