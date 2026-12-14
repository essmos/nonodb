# Sharded benchmark fixture

The 1M side of every 1M-versus-100M measurement is **`data/comparable-1m`**.
No other 1M fixture may be used as the small side of a scaling ratio.
The older `data/lookup-sharded-1m` lookup fixture (reported as 3 shards in the
columnar profile) is not present on this host, so it cannot be re-measured or
verified; it was never a valid 1M side because its shape differs from the 10
shard segment-profile reference, and a ratio against it would measure shape,
not scale.

## Shape

| Property | 1M side (`data/comparable-1m`) | 100M side (`data/shard-perf-write`) |
|---|---|---|
| Shards | 10 | 10 |
| Documents | 1,000,000 | 100,000,045 |
| Profile | columnar | columnar |
| Storage / write profile | segment | segment |
| Shard key | `suffix` | `suffix` |
| Map size | 32 GiB | 32 GiB |
| Buckets | 512 docs / 512 KiB, balanced | 512 docs / 512 KiB, balanced |
| Layout | DB `default`, collection `docs`, `docs/shard-0000`… | collection `docs`, `shard-00`… |

The catalog comparison is field-by-field over the fields that define a fixture
(`name`, `collection`, `key`, `map_size`, `settings`, shard count and ids,
columnar profile, segment storage, `write_profile`), excluding only the shard
paths. `scripts/coverage/verify_comparable_1m.py` recomputes it from the live
catalog and from a throw-away restore of the frozen archive.

## Provenance

| Item | Value |
|---|---|
| Built by | `scripts/coverage/build_comparable.py` (daemon API, once) |
| Source | `data/lookup-single-1m` collection `lookup_bench`, exported read-only to `data/coverage-build/lookup-bench-1m.jsonl` |
| Build commit | `ef6239fc2ebcee1e55832fcb51571520f29e572e` |
| Manifest | `data/comparable-1m/manifest.json` |
| Frozen archive | `data/fixtures/comparable-1m-root.clean` — sha256 `f942a308cc5b23c27067a3d33a061d931c4b128c0333f610ce7a13a4b0e0d232`, 26,810,994 bytes, 1,000,000 documents |
| Per-shard counts | 100177, 100177, 100082, 100082, 99999, 99999, 99921, 99921, 99821, 99821 (max deviation 0.18 %, inside the 1 % band) |
| Segment files | 20 |

The archive is the canonical copy. The live working directory
`data/comparable-1m/default` has been opened for later measurement sessions and
contains scratch collections (`gap`, `contract-gap-*`, `new-ops-*`, `wire-*`)
that were not part of the build. They do not change the `docs` counts, which is
why the archive is checksum-pinned and the verification restores it read-only.

The manifest's `catalog_sha256` / `data_mdb_sha256` are build-time hashes: the
catalog `version` and LMDB free pages advance on every writable open, so they
are not expected to match the live copy. Verify with the script, not by hashing
the live catalog.

## Verification

```
PATH=/root/.cargo/bin:/usr/bin:/root/.local/bin:/root/.pi/agent/bin:/root/.iterm2:/usr/local/bin:/usr/local/sbin:/usr/sbin:/usr/bin:/sbin:/bin \
  python3 scripts/coverage/verify_comparable_1m.py --json
```

The run is read-only: it restores the archive into a temp root, counts every
shard with `nonodb-cli inspect`, compares the catalog shape, records the
contamination, and writes `data/coverage/t19f-fixture-verify.json`. It starts
no daemon, builds nothing, and never touches `data/shard-perf-write`.

Last artifact: `data/coverage/t19f-fixture-verify.json` — **PASS**, 45 checks,
0 failed, 1,000,000 docs on 10 shards in both the frozen restore and the live
working copy.

## Not run

- The acceptance ratio `get_collection_metrics`, `index_status`,
  `get_collection_columnar` within 1.50x of 100M is **NOT_RUN**. The 100M payload
  `data/shard-perf-write` is present on this host (10 shards, ~61 GB, import
  manifest `docs=100,000,000`), but this task forbids a 100M run, so neither side
  of that ratio was measured. The earlier `data/coverage-work/tier-a-100m` view
  used by `data/appendix-b/s17-current.json` is empty and cannot be reused.
- A dedicated T19f before/after metadata-read timing file remains **NOT_RUN**.
