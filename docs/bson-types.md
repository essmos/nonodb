# BSON scalar types

nonodb stores documents as JSON but accepts MongoDB Extended JSON for scalar
types that JSON cannot represent. This page covers integer forms, `$type`,
binary/UUID, ObjectId, Timestamp, MinKey/MaxKey, and regular expressions. Dates
and numeric/Decimal128 semantics are documented in [Dates and time zones](dates.md)
and [Numbers and decimals](numerics.md).

## Extended JSON integer forms

Integer type information can be preserved explicitly:

```json
{"$numberInt": "42"}
{"$numberLong": "9007199254740993"}
```

Accepted payloads are decimal strings in the signed 32-bit / 64-bit range.
Values are stored in canonical form, participate in the same numeric bracket as
other numbers, and work with normal comparison operators and indexes. `$inc`
preserves an explicit `$numberInt`/`$numberLong` result type.

`$numberDouble` accepts finite doubles and the special values `NaN`,
`Infinity`, and `-Infinity`. See [Numbers and decimals](numerics.md).

## `$type`

The query operator `$type` matches BSON scalar types:

```json
{"price": {"$type": "decimal"}}
{"at": {"$type": "date"}}
{"payload": {"$type": ["binData", "string"]}}
{"v": {"$type": 16}}
```

Supported names and numeric codes:

| Name | Code | Matches |
|---|---:|---|
| `double` | 1 | `$numberDouble` or JSON floating-point number |
| `string` | 2 | string |
| `object` | 3 | ordinary object |
| `array` | 4 | array |
| `binData` | 5 | binary/UUID |
| `objectId` | 7 | ObjectId |
| `bool` | 8 | boolean |
| `date` | 9 | Extended JSON date |
| `null` | 10 | null |
| `regex` | 11 | BSON regular expression |
| `int` | 16 | JSON integer in int32 range or `$numberInt` |
| `timestamp` | 17 | Extended JSON Timestamp |
| `long` | 18 | `$numberLong` or larger JSON integer |
| `decimal` | 19 | `$numberDecimal` |
| `minKey` | -1 | MinKey |
| `maxKey` | 127 | MaxKey |

`number` is an alias for all numeric types. A field containing an array matches
when the array itself has the requested type or any element does.

`$type` is verified by the residual matcher. When a secondary index exists, a
type-only condition can use its BSON type bracket; otherwise the query scans.

Full-text and fuzzy indexes index the textual form of `$numberInt`,
`$numberLong`, `$numberDouble`, and `$numberDecimal` values in addition to
strings and booleans. Dates, binary/UUID, ObjectId, Timestamp, MinKey, and
MaxKey values are not searchable text.

## Binary and UUID

Canonical binary form:

```json
{"$binary": {"base64": "YQ==", "subType": "00"}}
```

UUID shorthand is accepted and normalized to binary subtype `04`:

```json
{"$uuid": "00112233-4455-6677-8899-aabbccddeeff"}
```

After storage the UUID example becomes:

```json
{"$binary": {"base64": "ABEiM0RVZneImaq7zN3u/w==", "subType": "04"}}
```

Binary values support equality, ranges, sorting, unique indexes, compound
indexes, count, and `{ "$type": "binData" }`. Index order is:

1. subtype,
2. byte length,
3. byte contents.

Base64 is larger than the raw bytes; the normal 1 MiB document limit still
applies after JSON encoding.

## ObjectId

```json
{"$oid": "000000000000000000000001"}
```

The payload must be exactly 24 hexadecimal characters. ObjectIds are stored in
lowercase canonical form, compare and index by their 12 bytes, and support
`{ "$type": "objectId" }`.

ObjectId is supported as both a field value and a document `_id`. String IDs are
unchanged. ObjectIds use a reserved internal key prefix so they remain valid
UTF-8 LMDB keys and sort after strings, matching BSON's type order.

## Timestamp

```json
{"$timestamp": {"t": 1700000000, "i": 7}}
```

Both fields must be unsigned 32-bit integers. `t` is seconds since the Unix
epoch and `i` is an increment. Timestamps compare and index by `t`, then `i`.
Queries can use `{ "$type": "timestamp" }` or code `17`.

`$currentDate` can create one:

```json
{"$currentDate": {"updated_at": {"$type": "timestamp"}}}
```

The daemon currently writes the current second with increment `1`; it does not
provide MongoDB's per-process increment guarantees.

## Regular expressions

Stored BSON regular-expression values use the canonical Extended JSON form:

```json
{"$regularExpression": {"pattern": "^ada$", "options": "i"}}
```

The pattern and options must be strings. Supported options are `i`, `m`, `s`,
`x`, and `u`. Values are stored as data, returned unchanged by reads, and can be
updated like any other field. `{ "$type": "regex" }` and code `11` match stored
values. Equality via `{ "$eq": <regex value> }` compares the exact pattern and
options.

A direct regex literal remains a string predicate, following MongoDB semantics:

```json
{"name": {"$regex": "^ada$", "$options": "i"}}
{"name": {"$in": [{"$regularExpression": {"pattern": "^ada$", "options": "i"}}]}}
```

Use `$eq` when you want to find documents whose field stores that regex value.
Regular-expression values are not entered into secondary, text, or fuzzy
indexes. A query that targets them uses a collection scan; an index on the same
field simply omits documents whose value is a regex. This is visible in
`explain` as a collection-scan plan.

## MinKey and MaxKey

```json
{"$minKey": 1}
{"$maxKey": 1}
```

These sentinel values sort before and after every other BSON value. They can be
stored, queried, compared, and indexed, and are matched by
`{ "$type": "minKey" }` / `{ "$type": "maxKey" }` or codes `-1` / `127`.

## Index compatibility

Binary and ObjectId keys were added in index format version 4. Format 6 adds
compact tagged ids and empty non-covering values to standard, columnar, and
time-series GeoJSON index keys, plus variable-length numeric keys (including
encoded values in time-series posting keys). Non-geo time-series indexes use
posting bitmaps keyed by `[0x00, 0x00] ++ encoded value ++ 22-byte locator`
rather than compact id suffixes. Indexes created with an older format are
skipped by planning, unique validation, index maintenance, and writes; queries
fall back to a scan until `reindex` (or recreation) rebuilds them, and an
explicit hint on an old-format index returns an error rather than being
ignored. Regular-expression values are not indexed at all; queries that target
them always scan.

## Errors

| Code | Meaning |
|---|---|
| `invalid_numeric` | Invalid `$numberInt`, `$numberLong`, `$numberDouble`, `$numberDecimal`, or arithmetic overflow |
| `invalid_binary` | Invalid `$binary`/`$uuid` payload or base64 |
| `invalid_object_id` | `$oid` is not 24 hexadecimal characters |
| `invalid_timestamp` | `$timestamp` does not contain valid u32 `t` and `i` fields |
| `invalid_regex` | `$regularExpression` is malformed or has unsupported options |

## Not implemented

The following BSON types are deliberately unsupported:

- `Code`, `CodeWithScope`, `Symbol`, `DBPointer`, `Undefined`.

Stored-code types are not planned because nonodb does not execute document
content.
