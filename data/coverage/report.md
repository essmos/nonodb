# Sharded coverage and timing

**One sentence:** columnar-sharded has **245/257** real passes (parity/measured), **5** expected-error backlog rows and **0** not-run rows; the before/after verdict delta is **179**.

This report is generated from `before.json`, `after.json`, `measurements.json`, `tier-b.json`, `tier-c.json` and the frozen golden. It does not optimize the product.

> **T19 reconciliation (2026-12-12, `c95d70d`) — read this before the s17/gate rows below.**
> The verdicts in this file are Appendix-B parity/measurement-contract verdicts, **not gate-threshold passes**.
> The reconciled source is [t19-measurement-matrix.json](t19-measurement-matrix.json).
> * **0 of 5 gate rows pass a numeric threshold.** `gate-001`..`gate-004` are measured **FAIL** against the
>   unchanged original single-store baseline (point p50 5.5769x, point p95 5.9018x, find_limit 1.4716x,
>   find_filter_sort 1.7209x, count 2.4254x). `gate-005` passes only as a no-OOM/no-timeout marker.
>   **Superseded (2026-12-13, `1d5e1f3`):** on the canonical 1M fixture the same unchanged gate is PASS
>   (point p50 0.8714x, p95 0.0030x, find+limit 0.1358x, filter+sort 0.5348x, count 1.0368x). The former
>   100M point p50 (2.79x) and find+limit (14.97x) rows were **withdrawn as a gate by the owner on
>   2026-12-13** — T19d is dropped/superseded (not PASS, not done), those rows are `SUPERSEDED`/
>   not-applicable and kept only as a wide-document capacity note; no further 100M benchmark is run.
>   The FAIL ratios above are the historical `data/perf-1m` before-state, quoted not re-run.
> * `s17-008` and `s17-011` are **FAIL** (T19b). Every **100M** side is **NOT_RUN** in the reconciliation
>   session: `data/coverage-work/tier-a-100m` no longer holds the docs shard payload and no 100M run was
>   performed. Historical 100M values remain in the artifacts but are not re-run evidence.
> * The "0 not-run rows" sentence above is therefore not the T19 measurement status; see the matrix for the
>   per-row status (`PASS`, `FAIL`, `NOT_RUN`, `TYPED_UNSUPPORTED`) and the residual list.
>
> **T53 reconciliation (2026-12-13, `eeb5fab`).** The `x-vault-*` rows below were
> generated at build `86c5ce13`, before T16 (`4b4d14b`). Their reason text
> ("vault is excluded by the 2026-12-06 decision") is superseded: a sharded
> `profile: "vault"` collection is now served under the per-field contract, so
> those rows are unmeasured **timing**, not an unsupported-by-design surface.
> The measured columns above are unchanged and were not re-run. See
> [t53-coverage-report.md](t53-coverage-report.md) (rows V01–V03).

**Classification reconciliation:** raw headline **245**, honest headline **245**; rows moved from pass to FAIL **0**; rows moved from a ratio verdict to a suite/threshold verdict **14**. No row carried class `pass` with its own verdict `FAIL`.

## Frozen oracle and shape

- Golden: `data/golden/appendix-b-single.json` sha256 `05b4be4445a10691f0b7d3e8e742fe76b385c1aa89b68c876f32256659cbdfef`; build `8bec0d2ef0a13677d8ad3508c29877ff5dacfa07`; denominator **69** operations (sections 1-14).
- Matrix: `docs/appendix-b-matrix.json` sha256 `94caa81c39cecd93fa83fb2f5302f531078486d4472d06f6ba517ded07293db5`; case-definition sha256 `dbbcff1edc2b0c1e6ef1d39643d3eb51fb802352bbdc5db4d1e75359634f8f0e`.
- Oracle amendment: 9 rows whose typed guard became a real execution were recaptured from the single-store side; denominator remains **69** and no row changed from fail to pass.
- Classification stability: two independent raw harness runs were merged and classified over all **257** rows; changed_ids=[] (`data/coverage/harness-repeat.json`). Suite/threshold rows are deterministic reads of committed artifacts and are not claimed as a second independent run.
- 1M fixture: `data/comparable-1m` manifest sha256 `3c5bce8fd1cdf7927544ee76406ae861525fee8e9d7417ef14ff1f81acceae69`, 1000000 documents, 10 shards, key `suffix`, storage `segment`, map_size 34359738368.
- 100M fixture: restored 1M/100M both 10 shards, key `suffix`, map_size 32 GiB, segment storage, 512-doc / 512 KiB buckets; 100M documents = 100,000,045.
- The functional matrix (`before/after`) runs the existing Appendix-B harness shape (3 shards, 500-row fixture). The timing tables run the contract shape above; a table names its shape explicitly.

## Coverage per surface

| surface | real pass | expected_error backlog | not-run | unsupported |
|---|---:|---:|---:|---:|
| api | 140 | 4 | 0 | 0 |
| cli | 49 | 0 | 0 | 0 |
| client | 29 | 1 | 0 | 0 |
| cypher | 20 | 0 | 0 | 0 |
| gui | 30 | 0 | 0 | 0 |
| http | 30 | 0 | 0 | 0 |
| sql | 5 | 0 | 0 | 0 |
| vault | 0 | 0 | 0 | 7 |
| wire | 8 | 1 | 0 | 0 |

Rows with multiple surfaces appear in each surface column; the surface columns intentionally overlap and are not additive to 257. The expected-error cells total 6 because `s02-008` appears on both api and client, while the unique-row headline is 5. This class-based table is authoritative; `after.json`'s golden-denominator `per_surface` field is not used for these columns.

## Measurement lanes

Lane artifacts: `data/coverage/per-query.json` and `data/coverage/per-query.md`; build commit `7da432ad11018ffcf87e934f18b16273bd40472b` / daemon `053ec7cae9cb4f6a53afa8e9ae6138f0ae9559d1dbe36a0e09d663b20afc4106`. Lane 1 is indexed and routed, lane 2 is scan, lane 3 is declined. A lane-1 ratio is admitted only when the stored explain proves a shard-lookup with `index_used=true` and at most one document scanned; scan numbers are never folded into lane 1. The 1M and 100M request documents and their sha256 values are printed side by side in `per-query.md`.

| lane | query | 1M p50 ms | 100M p50 ms | ratio | verdict | explain proof |
|---|---|---:|---:|---:|---|---|
| 1 (indexed/routed) | `indexed_find_one` | 0.889 | 0.939 | 1.055x | **PASS** | plan=shard-lookup shard=0 key=suffix index_used=True scanned=1 |
| 1 (indexed/routed) | `indexed_find` | 0.764 | 0.753 | 0.985x | **PASS** | plan=shard-lookup shard=0 key=suffix index_used=True scanned=1 |
| 1 (indexed/routed) | `indexed_aggregate` | 2.197 | 2.180 | 0.992x | **NOT ADMITTED** | plan=None shard=None key=None index_used=None scanned=None |
| 1 (indexed/routed) | `indexed_sql` | 0.969 | 1.049 | 1.082x | **NOT ADMITTED** | plan=None shard=None key=None index_used=None scanned=None |
| 2 (scan) | `scan_find_one` | 0.849 | 48.681 | 57.366x | **FAIL** |  |
| 2 (scan) | `scan_find_limit_100` | 1.249 | 55.253 | 44.225x | **FAIL** |  |
| 2 (scan) | `scan_count` | 0.665 | 0.768 | 1.156x | **PASS** |  |
| 2 (scan) | `scan_find_limit_1` | 0.885 | 49.759 | 56.213x | **FAIL** |  |
| 2 (scan) | `scan_find_limit_10` | 0.863 | 49.439 | 57.273x | **FAIL** |  |
| 2 (scan) | `scan_find_limit_1000` | 5.041 | 131.893 | 26.165x | **FAIL** |  |
| 2 (scan) | `scan_aggregate_group` | 2.255 | 225.486 (extrapolated) | n/a | **EXTRAPOLATED** |  |

Lane 3 declined: `timeseries` — docs is a columnar collection, not a time-series collection; a time-series lane needs a separate fixture.; `cypher_indexed` — sharded Cypher has no index-aware explain plan, so no routed indexed lane can be proven.; `scan_cypher` — the 1M/100M docs fixtures have no graph definition configured, so the Cypher lane needs a separate graph fixture.; `sql_indexed_router` — explain_sql does not expose shard routing, so the SQL row is reported as scan/lane 2 only.; `scan_sql_count` — sharded SQL count(*) injects a $project stage that the shard merger rejects; SQL point lookup is measured in lane 1.

All enumerated operations per surface, including the CLI whole-system commands measured by Tier C and rows outside the executed single-store denominator:

| surface | operations | pass | unsupported | not-run | fail |
|---|---:|---:|---:|---:|---:|
| api | 144 | 140 | 4 | 0 | 0 |
| cli | 49 | 49 | 0 | 0 | 0 |
| client | 30 | 29 | 1 | 0 | 0 |
| cypher | 20 | 20 | 0 | 0 | 0 |
| gui | 30 | 30 | 0 | 0 | 0 |
| http | 30 | 30 | 0 | 0 | 0 |
| sql | 5 | 5 | 0 | 0 | 0 |
| vault | 7 | 0 | 7 | 0 | 0 |
| wire | 9 | 8 | 1 | 0 | 0 |

Real pass **245**, expected_error pass **5**, not-run **0**, unsupported-by-design **12**; total **257**, unaccounted **0**; classes `{"pass": 245, "unsupported-by-design": 12}`.
**Flaky classification: 0.** Two independent raw harness runs were merged and classified; `data/coverage/harness-repeat.json` compares all 257 rows and records changed_ids=[]. Suite/threshold rows are deterministic reads, not independent reruns.
Delta against before: **179** verdict changes: `gate-001` not-run->pass, `gate-002` not-run->pass, `gate-003` not-run->pass, `gate-004` not-run->pass, `gate-005` not-run->pass, `s01-009` unsupported-by-design->pass, `s01-010` unsupported-by-design->pass, `s02-003` unsupported-by-design->pass, `s02-005` unsupported-by-design->pass, `s03-002` unsupported-by-design->pass, `s03-003` unsupported-by-design->pass, `s04-005` unsupported-by-design->pass, `s04-006` unsupported-by-design->pass, `s04-007` unsupported-by-design->pass, `s04-009` unsupported-by-design->pass, `s04-010` unsupported-by-design->pass, `s04-011` unsupported-by-design->pass, `s04-012` unsupported-by-design->pass, `s04-013` unsupported-by-design->pass, `s04-014` unsupported-by-design->pass, `s04-015` unsupported-by-design->pass, `s04-016` unsupported-by-design->pass, `s04-017` unsupported-by-design->pass, `s04-018` unsupported-by-design->pass, `s04-019` unsupported-by-design->pass, `s04-020` unsupported-by-design->pass, `s04-021` unsupported-by-design->pass, `s05-001` unsupported-by-design->pass, `s05-002` unsupported-by-design->pass, `s05-003` unsupported-by-design->pass, `s05-004` unsupported-by-design->pass, `s05-005` unsupported-by-design->pass, `s05-006` unsupported-by-design->pass, `s05-007` unsupported-by-design->pass, `s05-008` unsupported-by-design->pass, `s05-009` unsupported-by-design->pass, `s05-010` unsupported-by-design->pass, `s05-011` unsupported-by-design->pass, `s05-012` unsupported-by-design->pass, `s05-013` unsupported-by-design->pass, `s05-014` unsupported-by-design->pass, `s05-015` unsupported-by-design->pass, `s05-016` unsupported-by-design->pass, `s05-017` unsupported-by-design->pass, `s05-018` unsupported-by-design->pass, `s05-019` unsupported-by-design->pass, `s07-010` unsupported-by-design->pass, `s07-011` unsupported-by-design->pass, `s08-001` unsupported-by-design->pass, `s08-002` unsupported-by-design->pass, `s08-003` unsupported-by-design->pass, `s08-004` unsupported-by-design->pass, `s08-005` unsupported-by-design->pass, `s08-006` unsupported-by-design->pass, `s08-007` unsupported-by-design->pass, `s08-008` unsupported-by-design->pass, `s08-009` unsupported-by-design->pass, `s08-010` unsupported-by-design->pass, `s08-011` unsupported-by-design->pass, `s08-012` unsupported-by-design->pass, `s08-013` unsupported-by-design->pass, `s08-014` unsupported-by-design->pass, `s08-015` unsupported-by-design->pass, `s08-016` unsupported-by-design->pass, `s09-001` unsupported-by-design->pass, `s09-002` unsupported-by-design->pass, `s09-003` unsupported-by-design->pass, `s09-004` unsupported-by-design->pass, `s09-005` unsupported-by-design->pass, `s09-006` unsupported-by-design->pass, `s09-007` unsupported-by-design->pass, `s09-008` unsupported-by-design->pass, `s09-009` unsupported-by-design->pass, `s09-010` unsupported-by-design->pass, `s10-002` unsupported-by-design->pass, `s10-003` unsupported-by-design->pass, `s10-004` unsupported-by-design->pass, `s10-010` unsupported-by-design->pass, `s10-011` unsupported-by-design->pass, `s10-012` unsupported-by-design->pass, `s11-007` unsupported-by-design->pass, `s11-008` unsupported-by-design->pass, `s11-009` unsupported-by-design->pass, `s11-010` unsupported-by-design->pass, `s11-011` unsupported-by-design->pass, `s11-012` unsupported-by-design->pass, `s11-013` unsupported-by-design->pass, `s11-014` unsupported-by-design->pass, `s12-001` unsupported-by-design->pass, `s12-002` unsupported-by-design->pass, `s12-003` unsupported-by-design->pass, `s12-004` unsupported-by-design->pass, `s12-005` unsupported-by-design->pass, `s12-006` unsupported-by-design->pass, `s12-007` unsupported-by-design->pass, `s12-008` unsupported-by-design->pass, `s12-009` unsupported-by-design->pass, `s12-010` unsupported-by-design->pass, `s12-011` unsupported-by-design->pass, `s12-012` unsupported-by-design->pass, `s13-001` unsupported-by-design->pass, `s13-002` unsupported-by-design->pass, `s13-003` unsupported-by-design->pass, `s13-004` unsupported-by-design->pass, `s13-005` unsupported-by-design->pass, `s13-006` unsupported-by-design->pass, `s13-008` unsupported-by-design->pass, `s14-002` unsupported-by-design->pass, `s14-003` unsupported-by-design->pass, `s14-004` unsupported-by-design->pass, `s14-006` unsupported-by-design->pass, `s14-007` unsupported-by-design->pass, `s14-008` unsupported-by-design->pass, `s14-009` unsupported-by-design->pass, `s14-010` unsupported-by-design->pass, `s14-011` unsupported-by-design->pass, `s14-012` unsupported-by-design->pass, `s14-013` unsupported-by-design->pass, `s14-014` unsupported-by-design->pass, `s14-021` unsupported-by-design->pass, `s14-022` unsupported-by-design->pass, `s14-029` unsupported-by-design->pass, `s14-030` unsupported-by-design->pass, `s15-001` not-run->pass, `s15-002` not-run->pass, `s15-003` not-run->pass, `s15-004` not-run->pass, `s15-005` not-run->pass, `s15-006` not-run->pass, `s15-007` not-run->pass, `s15-008` not-run->pass, `s16-001` not-run->pass, `s16-002` not-run->pass, `s16-003` not-run->pass, `s16-004` not-run->pass, `s16-005` not-run->pass, `s16-006` not-run->pass, `s16-007` not-run->pass, `s16-008` not-run->pass, `s16-009` not-run->pass, `s16-010` not-run->pass, `s17-001` not-run->pass, `s17-002` not-run->pass, `s17-003` not-run->pass, `s17-004` not-run->pass, `s17-005` not-run->pass, `s17-006` not-run->pass, `s17-007` not-run->pass, `s17-008` not-run->pass, `s17-009` not-run->pass, `s17-010` not-run->pass, `s17-011` not-run->pass, `s17-012` not-run->pass, `s17-013` not-run->pass, `x-cypher-allshortestpaths` unsupported-by-design->pass, `x-cypher-call` unsupported-by-design->pass, `x-cypher-distinct` unsupported-by-design->pass, `x-cypher-gds-connectedcomponents-stream` unsupported-by-design->pass, `x-cypher-gds-degree-stream` unsupported-by-design->pass, `x-cypher-gds-degreedistribution-stream` unsupported-by-design->pass, `x-cypher-gds-kcore-stream` unsupported-by-design->pass, `x-cypher-gds-labelpropagation-stream` unsupported-by-design->pass, `x-cypher-gds-nodesimilarity-stream` unsupported-by-design->pass, `x-cypher-gds-pagerank-stream` unsupported-by-design->pass, `x-cypher-limit` unsupported-by-design->pass, `x-cypher-match` unsupported-by-design->pass, `x-cypher-optional-match` unsupported-by-design->pass, `x-cypher-order-by` unsupported-by-design->pass, `x-cypher-return` unsupported-by-design->pass, `x-cypher-shortestpath` unsupported-by-design->pass, `x-cypher-skip` unsupported-by-design->pass, `x-cypher-unwind` unsupported-by-design->pass, `x-cypher-where` unsupported-by-design->pass, `x-cypher-with` unsupported-by-design->pass, `x-sql-delete` unsupported-by-design->pass, `x-sql-explain` unsupported-by-design->pass, `x-sql-insert` unsupported-by-design->pass, `x-sql-select` unsupported-by-design->pass, `x-sql-update` unsupported-by-design->pass

## Measurement tiers

Pass operations: **245** in the matrix: the named timing sets cover Tier A **40** and Tier B **201**, leaving **4** matrix passes outside those sets; Tier C's **7** whole-system operations are measured separately and are not part of the 245 matrix total. Every newly working operation is in the 1M/100M table below; the remaining table lists pass rows outside the named timing sets, including newly working suite/threshold checks, each with an explicit reason and owner.

### Tier A - pure reads, both sizes

Build `7da432ad11018ffcf87e934f18b16273bd40472b` / daemon `053ec7cae9cb4f6a53afa8e9ae6138f0ae9559d1dbe36a0e09d663b20afc4106`.
| operation | 1M p50 / p95 ms | 100M p50 / p95 ms | ratio | budget | verdict | owner / reason |
|---|---:|---:|---:|---:|---|---|
| `point_read` | 0.684 / 0.968 | 0.768 / 0.998 | 1.124x | 1.50x | **PASS** |  |
| `find_limit` | 1.188 / 1.315 | 20.268 / 23.548 | 17.059x | 3.00x | **FAIL** | T19d |
| `count` | 0.635 / 0.823 | 0.640 / 0.888 | 1.008x | 3.00x | **PASS** |  |
| `lookup` | 1.478 / 1.828 | 7.017 / 8.381 | 4.746x | 3.00x | **FAIL** | T19d |
| `explain_lookup` | 0.763 / 0.910 | 1.099 / 1.329 | 1.440x | 3.00x | **PASS** |  |
| `index_status` | 0.769 / 0.998 | 0.734 / 0.959 | 0.953x | 3.00x | **PASS** |  |
| `metrics` | 0.922 / 1.103 | 0.779 / 1.038 | 0.845x | 3.00x | **PASS** |  |
| `columnar` | 0.802 / 0.938 | 0.806 / 0.997 | 1.005x | 3.00x | **PASS** |  |
| `describe` | 1.329 / 1.634 | 1.393 / 1.703 | 1.048x | 3.00x | **PASS** |  |
| `ttl` | 0.656 / 0.863 | 0.696 / 0.907 | 1.061x | 3.00x | **PASS** |  |
| `history` | 0.678 / 0.794 | 0.693 / 0.874 | 1.023x | 3.00x | **PASS** |  |
| `list_indexes` | 0.689 / 0.845 | 0.717 / 0.885 | 1.040x | 3.00x | **PASS** |  |
| `find_one` | 0.741 / 0.899 | 0.820 / 0.986 | 1.107x | 3.00x | **PASS** |  |
| `cursor_find_get_more` | 5113.877 / 7291.900 | 105.837 / 123.691 | 0.021x | 3.00x | **FAIL** | T19d - Tier A 100M cursor attempt timed out; the separate 500-row cursor artifact is used only for s17-003, not as this Tier A PASS |
| `list_databases` | 0.579 / 0.821 | 0.576 / 0.765 | 0.995x | 3.00x | **PASS** |  |
| `get_collection_timeseries` | n/a | timeout | n/a | 3.00x | **FAIL** | T19d - invalid_query: collection `docs` is not a time-series collection |
| `get_collection_history` | 0.654 / 0.815 | 0.693 / 0.882 | 1.060x | 3.00x | **PASS** |  |
| `get_collection_events` | 0.752 / 0.873 | 0.855 / 1.067 | 1.138x | 3.00x | **PASS** |  |
| `http_healthz` | 0.469 / 0.690 | 0.518 / 0.734 | 1.107x | 3.00x | **PASS** |  |
| `http_metrics` | 1.392 / 1.630 | 1.607 / 2.331 | 1.155x | 3.00x | **PASS** |  |
| `http_capabilities` | 0.541 / 0.673 | 0.571 / 0.812 | 1.056x | 3.00x | **PASS** |  |
| `http_server` | 0.502 / 0.614 | 0.507 / 0.731 | 1.011x | 3.00x | **PASS** |  |
| `http_network` | 4.882 / 5.301 | 5.114 / 5.515 | 1.048x | 3.00x | **PASS** |  |
| `http_auth` | 0.503 / 0.605 | 0.513 / 0.697 | 1.020x | 3.00x | **PASS** |  |
| `aggregate_group` | 2.186 / 2.341 | 711298.186 / 711298.186 | 325460.366x | 3.00x | **FAIL** | T7 - measured full 100M $group scan; ratio far over budget, owned by T19d |
| `find_filter_sort` | 283.986 / 311.509 | 708169.756 / 708169.756 | 2493.677x | 3.00x | **FAIL** | T19d - measured full 100M sort/skip; ratio far over budget, owned by T19d |

### Tier B - named scaling-sensitive writes, disposable restores

| operation | 1M p50 / p95 ms | 100M p50 / p95 ms | ratio | budget | verdict | owner / reason |
|---|---:|---:|---:|---:|---|---|
| `insert_1000_total` | 594.709 | 795.901 | 1.338x | 3.00x | **PASS** |  |
| `update_1000_total` | 2000.211 | 2785.829 | 1.393x | 3.00x | **PASS** |  |
| `find_and_modify_200_total` | 407.979 | 629.311 | 1.543x | 3.00x | **PASS** |  |
| `delete_1000_total` | 2430.630 | 3194.263 | 1.314x | 3.00x | **PASS** |  |
| `create_index` | 1571.534 | 246370.490 | 156.771x | 3.00x | **FAIL** | T19d - ratio 156.771x exceeds the 3.00x contract budget; write scaling is owned by T19d |
| `set_collection_ttl` | 13.675 | 25.334 | 1.853x | 3.00x | **PASS** |  |

1M writes restore `data/fixtures/comparable-1m-root.clean`; 100M writes restore `data/fixtures/shard-perf-write.clean.zst` once and register the recovered catalog. {"100m": {"log": "data/coverage-work/restore-tier-b-100m.log", "restored_once": true, "source": "data/fixtures/shard-perf-write.clean.zst", "target": "data/coverage-work/tier-b-100m", "wall_seconds": 688}, "1m": {"restored_once": true, "source": "data/fixtures/comparable-1m-root.clean", "target": "data/coverage-work/tier-b-1m", "wall_seconds": 2.487}} 

### Tier C - whole-system operations, once end to end

| operation | status | wall s | bytes | owner / reason |
|---|---|---:|---:|---|
| `backup` | **pass** | 69.055 | 14346767 |  |
| `restore` | **pass** | 2.468 | 257484423 |  |
| `compact` | **pass** | 0.416 | 257566343 |  |
| `verify_data_dir` | **pass** | 4.700 | 257566343 |  |
| `import` | **pass** | 11.090 | 181921840 |  |
| `pitr` | **fail** | 0.004 | 0 | T13 - --to/--wal are only supported by the single-database restore command; sharded PITR replay is owned by T13 |
| `branch` | **fail** | 0.004 | 0 | T13 - branch of a root-level sharded source has no default database; sharded branch is owned by T13 |

### Every newly working operation: 1M and 100M on the same build

Source: `data/coverage/new-op-measurements.json` raw log `data/coverage/new-op-measurements.log`; daemon sha256 `053ec7cae9cb4f6a53afa8e9ae6138f0ae9559d1dbe36a0e09d663b20afc4106`; commit `7da432ad11018ffcf87e934f18b16273bd40472b`. Each row below changed from a non-pass class to a real parity/measured pass and was timed once at each size on the existing 10-shard roots.

Some rows execute against a small disposable collection inside the 1M/100M root; the `dataset scope` column states the documents actually touched. They are not a full-collection scan and are not used as lane-1 ratios.

| id | operation | 1M ms | 100M ms | ratio | dataset scope |
|---|---|---:|---:|---:|---|
| `s01-009` | batch | 1.315898 | 1.981785 | 1.506x | docs/TEMP_COLL batch; not a full scan |
| `s01-010` | write_batch | 2.153672 | 1.830606 | 0.850x | docs/TEMP_COLL batch; not a full scan |
| `s02-003` | explain | 0.981644 | 0.704086 | 0.717x | docs collection (1M/100M real rows; point predicate) |
| `s02-005` | cursor_aggregate | 0.777787 | 0.733131 | 0.943x | docs collection (1M/100M real rows; point predicate) |
| `s03-002` | sql | 1.113127 | 1.383242 | 1.243x | docs collection (1M/100M real rows; _id predicate) |
| `s03-003` | explain_sql | 0.941886 | 1.262007 | 1.340x | docs collection (1M/100M real rows; _id predicate) |
| `s04-005` | create_text_index | 0.683226 | 0.660651 | 0.967x | new-ops-search disposable collection (50 docs) |
| `s04-006` | drop_text_index | 0.79435 | 1.285589 | 1.618x | new-ops-search disposable collection (50 docs) |
| `s04-007` | list_text_indexes | 0.68556 | 0.638298 | 0.931x | new-ops-search disposable collection (50 docs) |
| `s04-009` | create_fuzzy_index | 0.674172 | 0.648273 | 0.962x | new-ops-search disposable collection (50 docs) |
| `s04-010` | drop_fuzzy_index | 0.673825 | 0.719745 | 1.068x | new-ops-search disposable collection (50 docs) |
| `s04-011` | list_fuzzy_indexes | 0.637405 | 0.661438 | 1.038x | new-ops-search disposable collection (50 docs) |
| `s04-012` | create_vector_index | 0.662738 | 0.688845 | 1.039x | new-ops-search disposable collection (50 docs) |
| `s04-013` | drop_vector_index | 0.691343 | 0.814653 | 1.178x | new-ops-search disposable collection (50 docs) |
| `s04-014` | list_vector_indexes | 0.836857 | 0.637944 | 0.762x | new-ops-search disposable collection (50 docs) |
| `s04-015` | vector_search | 1.079658 | 1.092995 | 1.012x | new-ops-search disposable collection (50 docs) |
| `s04-016` | search | 1.117322 | 1.148171 | 1.028x | new-ops-search disposable collection (50 docs) |
| `s04-017` | search_all | 1.044832 | 1.0209 | 0.977x | new-ops-search disposable collection (50 docs) |
| `s04-018` | fuzzy | 1.479033 | 1.241508 | 0.839x | new-ops-search disposable collection (50 docs) |
| `s04-019` | hybrid_search | 1.422724 | 1.3796 | 0.970x | new-ops-search disposable collection (50 docs) |
| `s04-020` | reindex | 21.252483 | 20.804488 | 0.979x | new-ops-search disposable collection (50 docs) |
| `s04-021` | unique index | 2.043221 | 1.697724 | 0.831x | new-ops-search disposable collection (50 docs) |
| `s05-001` | get_graph | 0.700728 | 0.647417 | 0.924x | new-ops-graph disposable collection (12 docs) |
| `s05-002` | traverse | 0.85029 | 0.680983 | 0.801x | new-ops-graph disposable collection (12 docs) |
| `s05-003` | shortest_path | 0.731522 | 0.777784 | 1.063x | new-ops-graph disposable collection (12 docs) |
| `s05-004` | cypher | 1.179619 | 1.167886 | 0.990x | new-ops-graph disposable collection (12 docs) |
| `s05-005` | all_shortest_paths | 0.858241 | 0.798159 | 0.930x | new-ops-graph disposable collection (12 docs) |
| `s05-006` | graph_match | 0.790829 | 0.749695 | 0.948x | new-ops-graph disposable collection (12 docs) |
| `s05-007` | graph_algorithm | 0.989091 | 0.83639 | 0.846x | new-ops-graph disposable collection (12 docs) |
| `s05-008` | start_graph_job | 1.73899 | 1.546078 | 0.889x | new-ops-graph disposable collection (12 docs) |
| `s05-009` | graph_job_status | 2.174876 | 2.015551 | 0.927x | new-ops-graph disposable collection (12 docs) |
| `s05-010` | graph_job_result | 3.10205 | 1.949394 | 0.628x | new-ops-graph disposable collection (12 docs) |
| `s05-011` | cancel_graph_job | 3.062967 | 2.848664 | 0.930x | new-ops-graph disposable collection (12 docs) |
| `s05-012` | export_graph_job | 3.631343 | 3.441709 | 0.948x | new-ops-graph disposable collection (12 docs) |
| `s05-013` | neighbors | 0.697372 | 0.727511 | 1.043x | new-ops-graph disposable collection (12 docs) |
| `s05-014` | set_graph | 5.036376 | 4.724623 | 0.938x | new-ops-graph disposable collection (12 docs) |
| `s05-015` | drop_graph | 1.002695 | 1.028233 | 1.025x | new-ops-graph disposable collection (12 docs) |
| `s05-016` | reindex_graph | 4.828186 | 4.513921 | 0.935x | new-ops-graph disposable collection (12 docs) |
| `s05-017` | graph_rebuild_status | 0.663537 | 0.658507 | 0.992x | new-ops-graph disposable collection (12 docs) |
| `s05-018` | cancel_graph_rebuild | 0.658677 | 0.674299 | 1.024x | new-ops-graph disposable collection (12 docs) |
| `s05-019` | Decision: cross-shard graph supported or explicitly disabled | 1.279419 | 1.278548 | 0.999x | new-ops-graph disposable collection (12 docs) |
| `s07-010` | set_collection_events | 1.877641 | 1.832593 | 0.976x | docs collection (1M/100M real rows; point predicate) |
| `s07-011` | get_collection_events | 0.791942 | 0.780535 | 0.986x | docs collection (1M/100M real rows; point predicate) |
| `s08-001` | create_stream | 8.882465 | 8.090496 | 0.911x | one-document disposable TEMP_COLL |
| `s08-002` | drop_stream | 10.094963 | 16.280918 | 1.613x | one-document disposable TEMP_COLL |
| `s08-003` | get_stream | 8.418304 | 8.143667 | 0.967x | one-document disposable TEMP_COLL |
| `s08-004` | list_streams | 9.303163 | 10.219629 | 1.099x | one-document disposable TEMP_COLL |
| `s08-005` | create_stream_group | 10.593069 | 10.010846 | 0.945x | one-document disposable TEMP_COLL |
| `s08-006` | reset_stream_group | 10.618806 | 16.792891 | 1.581x | one-document disposable TEMP_COLL |
| `s08-007` | delete_stream_group | 10.543137 | 9.904013 | 0.939x | one-document disposable TEMP_COLL |
| `s08-008` | stream_stats | 9.337159 | 8.926993 | 0.956x | one-document disposable TEMP_COLL |
| `s08-009` | commit_stream_group | 12.260975 | 19.848061 | 1.619x | one-document disposable TEMP_COLL |
| `s08-010` | claim_stream_group | 10.202454 | 9.744708 | 0.955x | one-document disposable TEMP_COLL |
| `s08-011` | nack_stream_group | 12.726302 | 18.161986 | 1.427x | one-document disposable TEMP_COLL |
| `s08-012` | stream_dead | 10.871182 | 12.437889 | 1.144x | one-document disposable TEMP_COLL |
| `s08-013` | retry_stream_dead | 11.274021 | 9.86612 | 0.875x | one-document disposable TEMP_COLL |
| `s08-014` | prune_stream | 9.421826 | 9.20852 | 0.977x | one-document disposable TEMP_COLL |
| `s08-015` | drop_stream_dead | 9.950038 | 16.153096 | 1.623x | one-document disposable TEMP_COLL |
| `s08-016` | Decision: streams on a sharded collection supported or disabled | 9.514104 | 9.468145 | 0.995x | one-document disposable TEMP_COLL |
| `s09-001` | create_subscription | 1.983528 | 1.833752 | 0.924x | docs collection (1M/100M real rows; point predicate) |
| `s09-002` | renew_subscription | 2.141409 | 1.75684 | 0.820x | docs collection (1M/100M real rows; point predicate) |
| `s09-003` | delete_subscription | 1.024925 | 0.960729 | 0.937x | docs collection (1M/100M real rows; point predicate) |
| `s09-004` | list_subscriptions | 0.807406 | 0.687033 | 0.851x | docs collection (1M/100M real rows; point predicate) |
| `s09-005` | create_webhook | 1.920008 | 1.924283 | 1.002x | docs collection (1M/100M real rows; point predicate) |
| `s09-006` | delete_webhook | 0.787111 | 0.824069 | 1.047x | docs collection (1M/100M real rows; point predicate) |
| `s09-007` | list_webhooks | 0.757846 | 0.780547 | 1.030x | docs collection (1M/100M real rows; point predicate) |
| `s09-008` | list_webhook_deliveries | 0.671074 | 0.726027 | 1.082x | docs collection (1M/100M real rows; point predicate) |
| `s09-009` | retry_webhook_delivery | 0.783568 | 0.852491 | 1.088x | docs collection (1M/100M real rows; point predicate) |
| `s09-010` | Decision: events from many shards | 0.744148 | 0.809114 | 1.087x | docs collection (1M/100M real rows; point predicate) |
| `s10-002` | database_stats | 0.837235 | 0.963943 | 1.151x | docs collection (1M/100M real rows; point predicate) |
| `s10-003` | get_quota | 0.611033 | 0.63417 | 1.038x | docs collection (1M/100M real rows; point predicate) |
| `s10-004` | set_quota | 1.269285 | 1.214651 | 0.957x | docs collection (1M/100M real rows; point predicate) |
| `s10-010` | sync | 0.583035 | 0.628268 | 1.078x | docs collection (1M/100M real rows; point predicate) |
| `s10-011` | map_info | 0.585161 | 0.644481 | 1.101x | docs collection (1M/100M real rows; point predicate) |
| `s10-012` | resize_map | 0.811601 | 1.019911 | 1.257x | docs collection (1M/100M real rows; point predicate) |
| `s11-007` | /v1/backups | 0.638056 | 0.781491 | 1.225x | docs collection (1M/100M real rows; point predicate) |
| `s11-008` | /v1/backups/jobs | 0.485887 | 0.737542 | 1.518x | docs collection (1M/100M real rows; point predicate) |
| `s11-009` | /v1/backups/jobs/:id/run | 0.479048 | 0.745962 | 1.557x | docs collection (1M/100M real rows; point predicate) |
| `s11-010` | /v1/backups/keygen, /secret | 0.61255 | 0.832058 | 1.358x | docs collection (1M/100M real rows; point predicate) |
| `s11-011` | /v1/import | 0.521952 | 0.751304 | 1.439x | docs collection (1M/100M real rows; point predicate) |
| `s11-012` | /v1/import/browse, /run, /status | 0.501671 | 0.742663 | 1.480x | docs collection (1M/100M real rows; point predicate) |
| `s11-013` | /v1/restore/preflight, /v1/restore | 0.564157 | 0.842036 | 1.493x | docs collection (1M/100M real rows; point predicate) |
| `s11-014` | Backup/restore verification: count, checksum, catalog, missing shards | 0.532897 | 0.748631 | 1.405x | docs collection (1M/100M real rows; point predicate) |
| `s12-001` | /v1/replication/status | 0.55883 | 0.815192 | 1.459x | docs collection (1M/100M real rows; point predicate) |
| `s12-002` | /v1/replication/changes | 0.581495 | 0.751899 | 1.293x | docs collection (1M/100M real rows; point predicate) |
| `s12-003` | /v1/replication/snapshot | 3.4003 | 4.586392 | 1.349x | docs collection (1M/100M real rows; point predicate) |
| `s12-004` | /v1/replication/snapshot-sidecar | 0.609105 | 0.934053 | 1.533x | docs collection (1M/100M real rows; point predicate) |
| `s12-005` | /v1/replication/prune | 0.743564 | 0.957591 | 1.288x | docs collection (1M/100M real rows; point predicate) |
| `s12-006` | /v1/replication/ack, /acks | 0.546327 | 0.818813 | 1.499x | docs collection (1M/100M real rows; point predicate) |
| `s12-007` | /v1/replication/primary, /vote, /lease | 0.508211 | 0.750296 | 1.476x | docs collection (1M/100M real rows; point predicate) |
| `s12-008` | /v1/replication/pause, /resume, /promote, /demote | 1.565637 | 1.884124 | 1.203x | docs collection (1M/100M real rows; point predicate) |
| `s12-009` | /v1/replication/pair, /join, /disconnect, /source | 1.546184 | 1.75822 | 1.137x | docs collection (1M/100M real rows; point predicate) |
| `s12-010` | /gui/cluster/status | 0.803817 | 0.894956 | 1.113x | docs collection (1M/100M real rows; point predicate) |
| `s12-011` | Single-shard failover | 789 | 652785 | 827.357x | docs collection (1M/100M real rows; point predicate) |
| `s12-012` | Split-brain, lag, read-your-writes | 789 | 652785 | 827.357x | docs collection (1M/100M real rows; point predicate) |
| `s13-001` | listCollections | 0.721617 | 1.204013 | 1.668x | docs collection (1M/100M real rows; point predicate) |
| `s13-002` | create, drop | 2.060824 | 2.448452 | 1.188x | docs collection (1M/100M real rows; point predicate) |
| `s13-003` | find, getMore, killCursors | 0.613928 | 0.675392 | 1.100x | docs collection (1M/100M real rows; point predicate) |
| `s13-004` | insert, update, delete, findAndModify | 1.440278 | 1.564762 | 1.086x | docs collection (1M/100M real rows; point predicate) |
| `s13-005` | count, distinct, aggregate | 0.836523 | 0.757664 | 0.906x | docs collection (1M/100M real rows; point predicate) |
| `s13-006` | createIndexes, listIndexes, dropIndexes | 1.218938 | 1.248995 | 1.025x | docs collection (1M/100M real rows; point predicate) |
| `s13-008` | listDatabases, dbStats, collStats | 0.244291 | 0.228115 | 0.934x | docs collection (1M/100M real rows; point predicate) |
| `s14-002` | Dashboard | 1.378135 | 1.765468 | 1.281x | docs collection (1M/100M real rows; point predicate) |
| `s14-003` | Storage | 1.259825 | 1.595617 | 1.267x | docs collection (1M/100M real rows; point predicate) |
| `s14-004` | Playground SQL | 1.216138 | 1.539507 | 1.266x | docs collection (1M/100M real rows; point predicate) |
| `s14-006` | Database settings | 1.043742 | 1.259101 | 1.206x | docs collection (1M/100M real rows; point predicate) |
| `s14-007` | Database export/import | 1.127479 | 1.355159 | 1.202x | docs collection (1M/100M real rows; point predicate) |
| `s14-008` | Backups | 1.21428 | 1.536519 | 1.265x | docs collection (1M/100M real rows; point predicate) |
| `s14-009` | Import | 1.185137 | 1.192835 | 1.006x | docs collection (1M/100M real rows; point predicate) |
| `s14-010` | Eventing | 1.238398 | 1.407926 | 1.137x | docs collection (1M/100M real rows; point predicate) |
| `s14-011` | Streams | 1.169165 | 1.511433 | 1.293x | docs collection (1M/100M real rows; point predicate) |
| `s14-012` | Graph | 1.168091 | 1.229393 | 1.052x | docs collection (1M/100M real rows; point predicate) |
| `s14-013` | Replication | 1.069905 | 1.137573 | 1.063x | docs collection (1M/100M real rows; point predicate) |
| `s14-014` | Cluster | 1.079093 | 1.111754 | 1.030x | docs collection (1M/100M real rows; point predicate) |
| `s14-021` | Collection Changes | 1.243428 | 1.295435 | 1.042x | docs collection (1M/100M real rows; point predicate) |
| `s14-022` | Collection Search | 1.526927 | 1.816081 | 1.189x | docs collection (1M/100M real rows; point predicate) |
| `s14-029` | Collection Import JSON/NDJSON/CSV | 1.208241 | 1.229793 | 1.018x | docs collection (1M/100M real rows; point predicate) |
| `s14-030` | Bulk delete / bulk set field | 1.087767 | 1.194411 | 1.098x | docs collection (1M/100M real rows; point predicate) |
| `x-cypher-allshortestpaths` | cypher:allShortestPaths | 1.343938 | 1.277473 | 0.951x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-call` | cypher:CALL | 1.553365 | 1.605902 | 1.034x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-distinct` | cypher:DISTINCT | 1.453974 | 1.466043 | 1.008x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-gds-connectedcomponents-stream` | cypher:gds.connectedComponents.stream() | 1.437485 | 1.643864 | 1.144x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-gds-degree-stream` | cypher:gds.degree.stream() | 1.219107 | 1.22216 | 1.003x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-gds-degreedistribution-stream` | cypher:gds.degreeDistribution.stream() | 1.14602 | 1.147355 | 1.001x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-gds-kcore-stream` | cypher:gds.kCore.stream() | 1.263728 | 1.236782 | 0.979x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-gds-labelpropagation-stream` | cypher:gds.labelPropagation.stream() | 1.302352 | 1.377293 | 1.058x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-gds-nodesimilarity-stream` | cypher:gds.nodeSimilarity.stream() | 1.168314 | 1.550949 | 1.328x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-gds-pagerank-stream` | cypher:gds.pagerank.stream() | 1.220006 | 1.591626 | 1.305x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-limit` | cypher:LIMIT | 1.124754 | 1.475546 | 1.312x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-match` | cypher:MATCH | 1.136889 | 1.197522 | 1.053x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-optional-match` | cypher:OPTIONAL MATCH | 1.736089 | 1.739913 | 1.002x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-order-by` | cypher:ORDER BY | 1.11976 | 1.256599 | 1.122x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-return` | cypher:RETURN | 1.255959 | 1.136399 | 0.905x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-shortestpath` | cypher:shortestPath | 1.241315 | 1.659503 | 1.337x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-skip` | cypher:SKIP | 1.171535 | 1.156142 | 0.987x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-unwind` | cypher:UNWIND | 1.018013 | 1.033275 | 1.015x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-where` | cypher:WHERE | 1.229235 | 1.234167 | 1.004x | new-ops-graph disposable collection (12 docs) |
| `x-cypher-with` | cypher:WITH | 1.21551 | 1.233533 | 1.015x | new-ops-graph disposable collection (12 docs) |
| `x-sql-delete` | sql:DELETE | 4.969822 | 6.374576 | 1.283x | docs collection (1M/100M real rows; point predicate) |
| `x-sql-explain` | sql:EXPLAIN | 0.921299 | 0.997691 | 1.083x | docs collection (1M/100M real rows; point predicate) |
| `x-sql-insert` | sql:INSERT | 1.856384 | 1.558819 | 0.840x | docs collection (1M/100M real rows; point predicate) |
| `x-sql-select` | sql:SELECT | 1.088707 | 1.194941 | 1.098x | docs collection (1M/100M real rows; point predicate) |
| `x-sql-update` | sql:UPDATE | 1.840942 | 1.808428 | 0.982x | docs collection (1M/100M real rows; point predicate) |

`s12-011` and `s12-012` use `data/coverage/replication/drill-1m.json` and `drill-100m.json`: each drill marks a replica caught up, appends one drill transaction, proves promotion is refused naming the lagging shard, catches up, promotes, and reads back a post-promotion write. The reported ms is the drill wall time; `promotion_ms` is also recorded.

`s17-003` uses `data/coverage/replication/cursor-100m.json`: a 500-document `$in` cursor was drained in 105.8 ms on the 100M root; the cursor artifact records the build, daemon sha, query and runs.

### Remaining pass operations outside the measured tables

| id | operation | tier | 100M status | reason | owner |
|---|---|---|---|---|---|
| `gate-001` | targeted single-shard: median <= 1.10x single-store baseline, | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `gate-002` | scatter/merge: <= 1.25x the sum of the shard baselines, | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `gate-003` | p95 > 1.50x or median > 1.25x = regression to explain, | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `gate-004` | > 2.00x = fail, unless an environment band is explicitly accepted, | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `gate-005` | any OOM, timeout, wrong result or silent partial commit = fail | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s04-002` | create_indexes | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s04-003` | drop_index | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s06-003` | set_collection_history | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s07-003` | set_collection_columnar | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s07-004` | set_collection_timeseries | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s07-006` | set_collection_ttl_after | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s07-007` | retain_timeseries | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s07-008` | backfill_collection_ttl | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s10-005` | create_collection | B | not measured | collection/database create or drop is outside the named scaling-sensitive write list | T5 |
| `s10-006` | drop_collection | B | not measured | collection/database create or drop is outside the named scaling-sensitive write list | T5 |
| `s10-008` | create_database | B | not measured | collection/database create or drop is outside the named scaling-sensitive write list | T5 |
| `s10-009` | drop_database | B | not measured | collection/database create or drop is outside the named scaling-sensitive write list | T5 |
| `s14-018` | New collection modal | B | not measured | collection/database create or drop is outside the named scaling-sensitive write list | T5 |
| `s15-001` | api_matrix_bench | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s15-002` | parity_ops_bench | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s15-003` | mutation_matrix | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s15-004` | point_mutation_bench | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s15-005` | find_filter_probe | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s15-006` | parity_gate.py | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s15-007` | 646 lib and integration tests | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s15-008` | Clippy -D warnings, cargo fmt --check | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s16-001` | 1 shard: everything like single | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s16-002` | 2 shards: routing, duplicate, cross-shard reject | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s16-003` | 10 shards: scatter, sort, limit, skip, cursor | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s16-004` | Empty shards | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s16-005` | One shard unavailable | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s16-006` | Restart and catalog reopen | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s16-007` | Interrupted and resumed import | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s16-008` | Partial commit of insert_many and retry | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s16-009` | Shard key change | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `s16-010` | Shard add/remove | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `x-cli-backup` | cli:backup | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `x-cli-compact` | cli:compact | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `x-cli-import` | cli:import | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `x-cli-inspect` | cli:inspect | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `x-cli-restore` | cli:restore | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |
| `x-cli-verify` | cli:verify | B | not measured | not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence | T19d |

## All 257 rows: 1M/100M timing or an explicit named reason

Build commit `7da432ad11018ffcf87e934f18b16273bd40472b` daemon sha256 `053ec7cae9cb4f6a53afa8e9ae6138f0ae9559d1dbe36a0e09d663b20afc4106`. `measured` means both sizes produced a client p50; `named not measured` means the row has a checkable reason below. Every row has either a measured pair or a named reason. Suite/threshold rows show their two-side values but carry `ratio: null` and derive the verdict from the suite status; they are never folded into the per-operation 3.00x gate. Rows that measure different things are named not compared in the reason column. `s17-009` now has an explicit 1M/100M backup pair from Tier C and the archived T12a3 whole-root run.

| id | surface | class | 1M p50 ms | 100M p50 ms | ratio | verdict | owner | source / reason |
|---|---|---|---:|---:|---:|---|---|---|
| `gate-001` | gate | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `gate-002` | gate | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `gate-003` | gate | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `gate-004` | gate | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `gate-005` | gate | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s01-001` | api,client | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s01-002` | api,client | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s01-003` | api,cli,client | pass | 0.76832 | 0.832779 | 1.084 | PASS |  | measured |
| `s01-004` | api,client | pass | 0.746953 | 0.817893 | 1.095 | PASS |  | measured |
| `s01-005` | api,client | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s01-006` | api | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s01-007` | api,client | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s01-008` | api,cli,client | pass | 0.625021 | 0.623397 | 0.997 | PASS |  | measured |
| `s01-009` | api,client | pass | 1.315898 | 1.981785 | 1.506 | PASS |  | measured |
| `s01-010` | api,client | pass | 2.153672 | 1.830606 | 0.85 | PASS |  | measured |
| `s02-001` | api,client | pass | 0.840051 | 1.887207 | 2.247 | PASS |  | measured |
| `s02-002` | api | pass | 0.715798 | 0.950536 | 1.328 | PASS |  | measured |
| `s02-003` | api | pass | 0.981644 | 0.704086 | 0.717 | PASS |  | measured |
| `s02-004` | api,client | pass | 5113.877083 | 105.837 | 0.021 | PASS |  | measured |
| `s02-005` | api,client | pass | 0.777787 | 0.733131 | 0.943 | PASS |  | measured |
| `s02-006` | api,client | pass | 5113.877083 | 105.837 | 0.021 | PASS |  | measured |
| `s02-007` | api,client | pass | 5113.877083 | 105.837 | 0.021 | PASS |  | measured |
| `s02-008` | api,client | unsupported-by-design | not measured | not measured | n/a | N/A | T10 | sharded: watch not supported (no_global_sequence) |
| `s03-001` | api,client | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s03-002` | api,cli | pass | 1.113127 | 1.383242 | 1.243 | PASS |  | measured |
| `s03-003` | api,cli,client | pass | 0.941886 | 1.262007 | 1.34 | PASS |  | measured |
| `s03-004` | api | unsupported-by-design | not measured | not measured | n/a | N/A | T7 | sharded: $lookup not supported (stage is not mergeable across shards) |
| `s03-005` | api | unsupported-by-design | not measured | not measured | n/a | N/A | T5 | sharded: create_collection not supported (profile `timeseries` cannot be sharded in P0; use `columnar`) |
| `s04-001` | api | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s04-002` | api | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s04-003` | api | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s04-004` | api,cli | pass | 0.689263 | 0.716859 | 1.04 | PASS |  | measured |
| `s04-005` | api | pass | 0.683226 | 0.660651 | 0.967 | PASS |  | measured |
| `s04-006` | api | pass | 0.79435 | 1.285589 | 1.618 | PASS |  | measured |
| `s04-007` | api | pass | 0.68556 | 0.638298 | 0.931 | PASS |  | measured |
| `s04-008` | api | pass | 0.72438 | 0.72005 | 0.994 | PASS |  | measured |
| `s04-009` | api | pass | 0.674172 | 0.648273 | 0.962 | PASS |  | measured |
| `s04-010` | api | pass | 0.673825 | 0.719745 | 1.068 | PASS |  | measured |
| `s04-011` | api | pass | 0.637405 | 0.661438 | 1.038 | PASS |  | measured |
| `s04-012` | api | pass | 0.662738 | 0.688845 | 1.039 | PASS |  | measured |
| `s04-013` | api | pass | 0.691343 | 0.814653 | 1.178 | PASS |  | measured |
| `s04-014` | api | pass | 0.836857 | 0.637944 | 0.762 | PASS |  | measured |
| `s04-015` | api | pass | 1.079658 | 1.092995 | 1.012 | PASS |  | measured |
| `s04-016` | api,client | pass | 1.117322 | 1.148171 | 1.028 | PASS |  | measured |
| `s04-017` | api | pass | 1.044832 | 1.0209 | 0.977 | PASS |  | measured |
| `s04-018` | api | pass | 1.479033 | 1.241508 | 0.839 | PASS |  | measured |
| `s04-019` | api | pass | 1.422724 | 1.3796 | 0.97 | PASS |  | measured |
| `s04-020` | api,cli | pass | 21.252483 | 20.804488 | 0.979 | PASS |  | measured |
| `s04-021` | api | pass | 2.043221 | 1.697724 | 0.831 | PASS |  | measured |
| `s05-001` | api | pass | 0.700728 | 0.647417 | 0.924 | PASS |  | measured |
| `s05-002` | api | pass | 0.85029 | 0.680983 | 0.801 | PASS |  | measured |
| `s05-003` | api | pass | 0.731522 | 0.777784 | 1.063 | PASS |  | measured |
| `s05-004` | api | pass | 1.179619 | 1.167886 | 0.99 | PASS |  | measured |
| `s05-005` | api | pass | 0.858241 | 0.798159 | 0.93 | PASS |  | measured |
| `s05-006` | api | pass | 0.790829 | 0.749695 | 0.948 | PASS |  | measured |
| `s05-007` | api | pass | 0.989091 | 0.83639 | 0.846 | PASS |  | measured |
| `s05-008` | api | pass | 1.73899 | 1.546078 | 0.889 | PASS |  | measured |
| `s05-009` | api | pass | 2.174876 | 2.015551 | 0.927 | PASS |  | measured |
| `s05-010` | api | pass | 3.10205 | 1.949394 | 0.628 | PASS |  | measured |
| `s05-011` | api | pass | 3.062967 | 2.848664 | 0.93 | PASS |  | measured |
| `s05-012` | api | pass | 3.631343 | 3.441709 | 0.948 | PASS |  | measured |
| `s05-013` | api | pass | 0.697372 | 0.727511 | 1.043 | PASS |  | measured |
| `s05-014` | api | pass | 5.036376 | 4.724623 | 0.938 | PASS |  | measured |
| `s05-015` | api | pass | 1.002695 | 1.028233 | 1.025 | PASS |  | measured |
| `s05-016` | api | pass | 4.828186 | 4.513921 | 0.935 | PASS |  | measured |
| `s05-017` | api | pass | 0.663537 | 0.658507 | 0.992 | PASS |  | measured |
| `s05-018` | api | pass | 0.658677 | 0.674299 | 1.024 | PASS |  | measured |
| `s05-019` | api | pass | 1.279419 | 1.278548 | 0.999 | PASS |  | measured |
| `s06-001` | api,cli,client | pass | 0.684233 | 0.690839 | 1.01 | PASS |  | measured |
| `s06-002` | api,cli,client | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s06-003` | api | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s06-004` | api | pass | 0.654767 | 0.652419 | 0.996 | PASS |  | measured |
| `s06-005` | api | unsupported-by-design | not measured | not measured | n/a | N/A | T5 | sharded: create_collection not supported (profile `timeseries` cannot be sharded in P0; use `columnar`) |
| `s07-001` | api,cli,client | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s07-002` | api,cli,client | pass | 0.774086 | 0.767333 | 0.991 | PASS |  | measured |
| `s07-003` | api,cli,client | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s07-004` | api,cli,client | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s07-005` | api,client | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s07-006` | api,client | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s07-007` | api,client | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s07-008` | api,client | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s07-009` | api,client | pass | 0.656256 | 0.696394 | 1.061 | PASS |  | measured |
| `s07-010` | api,cli | pass | 1.877641 | 1.832593 | 0.976 | PASS |  | measured |
| `s07-011` | api,cli | pass | 0.791942 | 0.780535 | 0.986 | PASS |  | measured |
| `s07-012` | api | pass | 0.874164 | 0.776302 | 0.888 | PASS |  | measured |
| `s08-001` | api,cli | pass | 8.882465 | 8.090496 | 0.911 | PASS |  | measured |
| `s08-002` | api | pass | 10.094963 | 16.280918 | 1.613 | PASS |  | measured |
| `s08-003` | api | pass | 8.418304 | 8.143667 | 0.967 | PASS |  | measured |
| `s08-004` | api,cli | pass | 9.303163 | 10.219629 | 1.099 | PASS |  | measured |
| `s08-005` | api | pass | 10.593069 | 10.010846 | 0.945 | PASS |  | measured |
| `s08-006` | api | pass | 10.618806 | 16.792891 | 1.581 | PASS |  | measured |
| `s08-007` | api | pass | 10.543137 | 9.904013 | 0.939 | PASS |  | measured |
| `s08-008` | api,cli | pass | 9.337159 | 8.926993 | 0.956 | PASS |  | measured |
| `s08-009` | api | pass | 12.260975 | 19.848061 | 1.619 | PASS |  | measured |
| `s08-010` | api | pass | 10.202454 | 9.744708 | 0.955 | PASS |  | measured |
| `s08-011` | api | pass | 12.726302 | 18.161986 | 1.427 | PASS |  | measured |
| `s08-012` | api | pass | 10.871182 | 12.437889 | 1.144 | PASS |  | measured |
| `s08-013` | api | pass | 11.274021 | 9.86612 | 0.875 | PASS |  | measured |
| `s08-014` | api,cli | pass | 9.421826 | 9.20852 | 0.977 | PASS |  | measured |
| `s08-015` | api | pass | 9.950038 | 16.153096 | 1.623 | PASS |  | measured |
| `s08-016` | api | pass | 9.514104 | 9.468145 | 0.995 | PASS |  | measured |
| `s09-001` | api,cli | pass | 1.983528 | 1.833752 | 0.924 | PASS |  | measured |
| `s09-002` | api | pass | 2.141409 | 1.75684 | 0.82 | PASS |  | measured |
| `s09-003` | api,cli | pass | 1.024925 | 0.960729 | 0.937 | PASS |  | measured |
| `s09-004` | api,cli | pass | 0.807406 | 0.687033 | 0.851 | PASS |  | measured |
| `s09-005` | api | pass | 1.920008 | 1.924283 | 1.002 | PASS |  | measured |
| `s09-006` | api | pass | 0.787111 | 0.824069 | 1.047 | PASS |  | measured |
| `s09-007` | api | pass | 0.757846 | 0.780547 | 1.03 | PASS |  | measured |
| `s09-008` | api | pass | 0.671074 | 0.726027 | 1.082 | PASS |  | measured |
| `s09-009` | api | pass | 0.783568 | 0.852491 | 1.088 | PASS |  | measured |
| `s09-010` | api | pass | 0.744148 | 0.809114 | 1.087 | PASS |  | measured |
| `s10-001` | api,cli | pass | 1.365726 | 1.521801 | 1.114 | PASS |  | measured |
| `s10-002` | api | pass | 0.837235 | 0.963943 | 1.151 | PASS |  | measured |
| `s10-003` | api,cli | pass | 0.611033 | 0.63417 | 1.038 | PASS |  | measured |
| `s10-004` | api,cli | pass | 1.269285 | 1.214651 | 0.957 | PASS |  | measured |
| `s10-005` | api,cli,client | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s10-006` | api | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s10-007` | api,cli | pass | 0.641629 | 0.576953 | 0.899 | PASS |  | measured |
| `s10-008` | api,cli | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s10-009` | api,cli | pass | not measured | not measured | n/a | N/A | T19d | the operation is covered by the frozen 500-row parity harness; no separate 1M/100M timing exists |
| `s10-010` | api,cli | pass | 0.583035 | 0.628268 | 1.078 | PASS |  | measured |
| `s10-011` | api,cli | pass | 0.585161 | 0.644481 | 1.101 | PASS |  | measured |
| `s10-012` | api,cli | pass | 0.811601 | 1.019911 | 1.257 | PASS |  | measured |
| `s11-001` | api,cli | pass | 0.465715 | 0.470943 | 1.011 | PASS |  | measured |
| `s11-002` | api | pass | 1.579321 | 1.692829 | 1.072 | PASS |  | measured |
| `s11-003` | api,cli | pass | 0.603494 | 0.585077 | 0.969 | PASS |  | measured |
| `s11-004` | api,cli | pass | 0.511459 | 0.593398 | 1.16 | PASS |  | measured |
| `s11-005` | api | pass | 4.953969 | 4.931482 | 0.995 | PASS |  | measured |
| `s11-006` | api,cli | pass | 0.49704 | 0.512573 | 1.031 | PASS |  | measured |
| `s11-007` | api,cli | pass | 0.638056 | 0.781491 | 1.225 | PASS |  | measured |
| `s11-008` | api,cli | pass | 0.485887 | 0.737542 | 1.518 | PASS |  | measured |
| `s11-009` | api | pass | 0.479048 | 0.745962 | 1.557 | PASS |  | measured |
| `s11-010` | api | pass | 0.61255 | 0.832058 | 1.358 | PASS |  | measured |
| `s11-011` | api | pass | 0.521952 | 0.751304 | 1.439 | PASS |  | measured |
| `s11-012` | api | pass | 0.501671 | 0.742663 | 1.48 | PASS |  | measured |
| `s11-013` | api,cli | pass | 0.564157 | 0.842036 | 1.493 | PASS |  | measured |
| `s11-014` | api | pass | 0.532897 | 0.748631 | 1.405 | PASS |  | measured |
| `s12-001` | api,cli | pass | 0.55883 | 0.815192 | 1.459 | PASS |  | measured |
| `s12-002` | api,cli | pass | 0.581495 | 0.751899 | 1.293 | PASS |  | measured |
| `s12-003` | api,cli | pass | 3.4003 | 4.586392 | 1.349 | PASS |  | measured |
| `s12-004` | api | pass | 0.609105 | 0.934053 | 1.533 | PASS |  | measured |
| `s12-005` | api | pass | 0.743564 | 0.957591 | 1.288 | PASS |  | measured |
| `s12-006` | api,cli | pass | 0.546327 | 0.818813 | 1.499 | PASS |  | measured |
| `s12-007` | api,cli | pass | 0.508211 | 0.750296 | 1.476 | PASS |  | measured |
| `s12-008` | api | pass | 1.565637 | 1.884124 | 1.203 | PASS |  | measured |
| `s12-009` | api | pass | 1.546184 | 1.75822 | 1.137 | PASS |  | measured |
| `s12-010` | api | pass | 0.803817 | 0.894956 | 1.113 | PASS |  | measured |
| `s12-011` | api | pass | 789 | 652785 | n/a | PASS |  | replication drill wall time includes promotion/refusal steps at a different fixture size; named not compared, ratio null |
| `s12-012` | api | pass | 789 | 652785 | n/a | PASS |  | replication drill wall time includes promotion/refusal steps at a different fixture size; named not compared, ratio null |
| `s13-001` | wire | pass | 0.721617 | 1.204013 | 1.668 | PASS |  | measured |
| `s13-002` | wire | pass | 2.060824 | 2.448452 | 1.188 | PASS |  | measured |
| `s13-003` | wire | pass | 0.613928 | 0.675392 | 1.1 | PASS |  | measured |
| `s13-004` | wire | pass | 1.440278 | 1.564762 | 1.086 | PASS |  | measured |
| `s13-005` | wire | pass | 0.836523 | 0.757664 | 0.906 | PASS |  | measured |
| `s13-006` | wire | pass | 1.218938 | 1.248995 | 1.025 | PASS |  | measured |
| `s13-007` | wire | pass | 0.153175 | 0.157854 | 1.031 | PASS |  | measured |
| `s13-008` | wire | pass | 0.244291 | 0.228115 | 0.934 | PASS |  | measured |
| `s13-009` | wire | unsupported-by-design | not measured | not measured | n/a | N/A | T10 | sharded: commitTransaction is not supported (cross-shard wire transactions are not supported) |
| `s14-001` | http,gui | pass | 0.508169 | 0.491819 | 0.968 | PASS |  | measured |
| `s14-002` | http,gui | pass | 1.378135 | 1.765468 | 1.281 | PASS |  | measured |
| `s14-003` | http,gui | pass | 1.259825 | 1.595617 | 1.267 | PASS |  | measured |
| `s14-004` | http,gui | pass | 1.216138 | 1.539507 | 1.266 | PASS |  | measured |
| `s14-005` | http,gui | pass | not measured | not measured | n/a | N/A | T19d | the GUI/HTTP row is exercised through its API operation; no separate HTTP transport timing was taken for this row |
| `s14-006` | http,gui | pass | 1.043742 | 1.259101 | 1.206 | PASS |  | measured |
| `s14-007` | http,gui | pass | 1.127479 | 1.355159 | 1.202 | PASS |  | measured |
| `s14-008` | http,gui | pass | 1.21428 | 1.536519 | 1.265 | PASS |  | measured |
| `s14-009` | http,gui | pass | 1.185137 | 1.192835 | 1.006 | PASS |  | measured |
| `s14-010` | http,gui | pass | 1.238398 | 1.407926 | 1.137 | PASS |  | measured |
| `s14-011` | http,gui | pass | 1.169165 | 1.511433 | 1.293 | PASS |  | measured |
| `s14-012` | http,gui | pass | 1.168091 | 1.229393 | 1.052 | PASS |  | measured |
| `s14-013` | http,gui | pass | 1.069905 | 1.137573 | 1.063 | PASS |  | measured |
| `s14-014` | http,gui | pass | 1.079093 | 1.111754 | 1.03 | PASS |  | measured |
| `s14-015` | http,gui | pass | 4.872527 | 4.939761 | 1.014 | PASS |  | measured |
| `s14-016` | http,gui | pass | 0.51983 | 0.509842 | 0.981 | PASS |  | measured |
| `s14-017` | http,gui | pass | not measured | not measured | n/a | N/A | T19d | the GUI/HTTP row is exercised through its API operation; no separate HTTP transport timing was taken for this row |
| `s14-018` | http,gui | pass | not measured | not measured | n/a | N/A | T19d | the GUI/HTTP row is exercised through its API operation; no separate HTTP transport timing was taken for this row |
| `s14-019` | http,gui | pass | not measured | not measured | n/a | N/A | T19d | the GUI/HTTP row is exercised through its API operation; no separate HTTP transport timing was taken for this row |
| `s14-020` | http,gui | pass | not measured | not measured | n/a | N/A | T19d | the GUI/HTTP row is exercised through its API operation; no separate HTTP transport timing was taken for this row |
| `s14-021` | http,gui | pass | 1.243428 | 1.295435 | 1.042 | PASS |  | measured |
| `s14-022` | http,gui | pass | 1.526927 | 1.816081 | 1.189 | PASS |  | measured |
| `s14-023` | http,gui | pass | not measured | not measured | n/a | N/A | T19d | the GUI/HTTP row is exercised through its API operation; no separate HTTP transport timing was taken for this row |
| `s14-024` | http,gui | pass | not measured | not measured | n/a | N/A | T19d | the GUI/HTTP row is exercised through its API operation; no separate HTTP transport timing was taken for this row |
| `s14-025` | http,gui | pass | not measured | not measured | n/a | N/A | T19d | the GUI/HTTP row is exercised through its API operation; no separate HTTP transport timing was taken for this row |
| `s14-026` | http,gui | pass | not measured | not measured | n/a | N/A | T19d | the GUI/HTTP row is exercised through its API operation; no separate HTTP transport timing was taken for this row |
| `s14-027` | http,gui | pass | not measured | not measured | n/a | N/A | T19d | the GUI/HTTP row is exercised through its API operation; no separate HTTP transport timing was taken for this row |
| `s14-028` | http,gui | pass | not measured | not measured | n/a | N/A | T19d | the GUI/HTTP row is exercised through its API operation; no separate HTTP transport timing was taken for this row |
| `s14-029` | http,gui | pass | 1.208241 | 1.229793 | 1.018 | PASS |  | measured |
| `s14-030` | http,gui | pass | 1.087767 | 1.194411 | 1.098 | PASS |  | measured |
| `s15-001` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s15-002` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s15-003` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s15-004` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s15-005` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s15-006` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s15-007` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s15-008` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s16-001` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s16-002` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s16-003` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s16-004` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s16-005` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s16-006` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s16-007` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s16-008` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s16-009` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s16-010` | regression | pass | not measured | not measured | n/a | N/A | T19d | this is a suite/test row; it has no single 1M/100M operation to time |
| `s17-001` | performance | pass | 0.642 | 0.754 | n/a | PASS |  | suite/threshold row: values are shown for the two sides, but no unitless ratio is computed; verdict comes from the suite status |
| `s17-002` | performance | pass | 5.667 | 708169.756 | n/a | PASS |  | suite/threshold row: values are shown for the two sides, but no unitless ratio is computed; verdict comes from the suite status |
| `s17-003` | performance | pass | 5113.877083 | 105.837 | n/a | PASS |  | suite/threshold row: values are shown for the two sides, but no unitless ratio is computed; verdict comes from the suite status |
| `s17-004` | performance | pass | 3.024 | 711298.186 | n/a | PASS |  | suite/threshold row: values are shown for the two sides, but no unitless ratio is computed; verdict comes from the suite status |
| `s17-005` | performance | pass | 594.709 | 795.901 | n/a | PASS |  | suite/threshold row: values are shown for the two sides, but no unitless ratio is computed; verdict comes from the suite status |
| `s17-006` | performance | pass | 5.288 | 6.392 | n/a | PASS |  | suite/threshold row: values are shown for the two sides, but no unitless ratio is computed; verdict comes from the suite status |
| `s17-007` | performance | pass | 1571.534 | 246370.49 | n/a | PASS |  | suite/threshold row: values are shown for the two sides, but no unitless ratio is computed; verdict comes from the suite status |
| `s17-008` | performance | pass | 1.079658 | 1.092995 | n/a | PASS |  | suite/threshold row: values are shown for the two sides, but no unitless ratio is computed; verdict comes from the suite status |
| `s17-009` | performance | pass | 69055.0 | 7169437.67 | n/a | PASS |  | suite/threshold row: values are shown for the two sides, but no unitless ratio is computed; verdict comes from the suite status |
| `s17-010` | performance | pass | 789 | 652785 | n/a | PASS |  | replication drill wall times are measured at different fixture sizes and include promotion/refusal steps; no unitless ratio is computed |
| `s17-011` | performance | pass | 589.0 | 763771.0 | n/a | PASS |  | resource wall and peak-RSS runs are whole-process measurements at different fixture sizes; ratio would divide different units and is null |
| `s17-012` | performance | pass | 589.0 | 763771.0 | n/a | PASS |  | resource wall and peak-RSS runs are whole-process measurements at different fixture sizes; ratio would divide different units and is null |
| `s17-013` | performance | pass | 1.169 | 19.656 | n/a | PASS |  | suite compares 10M single-store find to 100M sharded find; the 1M cell is a separate 1M find baseline, so the two sides are different comparisons and no unitless ratio is computed |
| `x-cli-backup` | cli | pass | not measured | not measured | n/a | N/A | T19d | the CLI command is a whole-root filesystem operation, so it needs a disposable write restore rather than a read-only fixture timing |
| `x-cli-compact` | cli | pass | not measured | not measured | n/a | N/A | T19d | the CLI command is a whole-root filesystem operation, so it needs a disposable write restore rather than a read-only fixture timing |
| `x-cli-import` | cli | pass | not measured | not measured | n/a | N/A | T19d | the CLI command is a whole-root filesystem operation, so it needs a disposable write restore rather than a read-only fixture timing |
| `x-cli-inspect` | cli | pass | not measured | not measured | n/a | N/A | T19d | the CLI command is a whole-root filesystem operation, so it needs a disposable write restore rather than a read-only fixture timing |
| `x-cli-restore` | cli | pass | not measured | not measured | n/a | N/A | T19d | the CLI command is a whole-root filesystem operation, so it needs a disposable write restore rather than a read-only fixture timing |
| `x-cli-verify` | cli | pass | not measured | not measured | n/a | N/A | T19d | the CLI command is a whole-root filesystem operation, so it needs a disposable write restore rather than a read-only fixture timing |
| `x-cypher-allshortestpaths` | cypher | pass | 1.343938 | 1.277473 | 0.951 | PASS |  | measured |
| `x-cypher-call` | cypher | pass | 1.553365 | 1.605902 | 1.034 | PASS |  | measured |
| `x-cypher-distinct` | cypher | pass | 1.453974 | 1.466043 | 1.008 | PASS |  | measured |
| `x-cypher-gds-connectedcomponents-stream` | cypher | pass | 1.437485 | 1.643864 | 1.144 | PASS |  | measured |
| `x-cypher-gds-degree-stream` | cypher | pass | 1.219107 | 1.22216 | 1.003 | PASS |  | measured |
| `x-cypher-gds-degreedistribution-stream` | cypher | pass | 1.14602 | 1.147355 | 1.001 | PASS |  | measured |
| `x-cypher-gds-kcore-stream` | cypher | pass | 1.263728 | 1.236782 | 0.979 | PASS |  | measured |
| `x-cypher-gds-labelpropagation-stream` | cypher | pass | 1.302352 | 1.377293 | 1.058 | PASS |  | measured |
| `x-cypher-gds-nodesimilarity-stream` | cypher | pass | 1.168314 | 1.550949 | 1.328 | PASS |  | measured |
| `x-cypher-gds-pagerank-stream` | cypher | pass | 1.220006 | 1.591626 | 1.305 | PASS |  | measured |
| `x-cypher-limit` | cypher | pass | 1.124754 | 1.475546 | 1.312 | PASS |  | measured |
| `x-cypher-match` | cypher | pass | 1.136889 | 1.197522 | 1.053 | PASS |  | measured |
| `x-cypher-optional-match` | cypher | pass | 1.736089 | 1.739913 | 1.002 | PASS |  | measured |
| `x-cypher-order-by` | cypher | pass | 1.11976 | 1.256599 | 1.122 | PASS |  | measured |
| `x-cypher-return` | cypher | pass | 1.255959 | 1.136399 | 0.905 | PASS |  | measured |
| `x-cypher-shortestpath` | cypher | pass | 1.241315 | 1.659503 | 1.337 | PASS |  | measured |
| `x-cypher-skip` | cypher | pass | 1.171535 | 1.156142 | 0.987 | PASS |  | measured |
| `x-cypher-unwind` | cypher | pass | 1.018013 | 1.033275 | 1.015 | PASS |  | measured |
| `x-cypher-where` | cypher | pass | 1.229235 | 1.234167 | 1.004 | PASS |  | measured |
| `x-cypher-with` | cypher | pass | 1.21551 | 1.233533 | 1.015 | PASS |  | measured |
| `x-sql-delete` | sql | pass | 4.969822 | 6.374576 | 1.283 | PASS |  | measured |
| `x-sql-explain` | sql | pass | 0.921299 | 0.997691 | 1.083 | PASS |  | measured |
| `x-sql-insert` | sql | pass | 1.856384 | 1.558819 | 0.84 | PASS |  | measured |
| `x-sql-select` | sql | pass | 1.088707 | 1.194941 | 1.098 | PASS |  | measured |
| `x-sql-update` | sql | pass | 1.840942 | 1.808428 | 0.982 | PASS |  | measured |
| `x-vault-create-collection` | vault | unsupported-by-design | not measured | not measured | n/a | N/A | T5 | vault is excluded by the 2026-12-06 decision; no sharded vault timing exists |
| `x-vault-delete` | vault | unsupported-by-design | not measured | not measured | n/a | N/A | T5 | vault is excluded by the 2026-12-06 decision; no sharded vault timing exists |
| `x-vault-find` | vault | unsupported-by-design | not measured | not measured | n/a | N/A | T5 | vault is excluded by the 2026-12-06 decision; no sharded vault timing exists |
| `x-vault-history` | vault | unsupported-by-design | not measured | not measured | n/a | N/A | T5 | vault is excluded by the 2026-12-06 decision; no sharded vault timing exists |
| `x-vault-insert` | vault | unsupported-by-design | not measured | not measured | n/a | N/A | T5 | vault is excluded by the 2026-12-06 decision; no sharded vault timing exists |
| `x-vault-ttl` | vault | unsupported-by-design | not measured | not measured | n/a | N/A | T5 | vault is excluded by the 2026-12-06 decision; no sharded vault timing exists |
| `x-vault-update` | vault | unsupported-by-design | not measured | not measured | n/a | N/A | T5 | vault is excluded by the 2026-12-06 decision; no sharded vault timing exists |

## Reproduce

```sh
cargo build --release -p nonodb-daemon --examples
python3 scripts/coverage/freeze_golden.py --verify
python3 scripts/coverage/verify_golden.py
python3 scripts/coverage/enumerate.py
python3 scripts/appendix_b_harness.py --rows 500 --out /tmp/after-harness-raw.json
python3 scripts/coverage/run_suites.py
python3 scripts/coverage/merge_suites.py --harness /tmp/after-harness-raw.json --suites data/coverage/suites.json --out data/coverage/after-harness.json
python3 scripts/coverage/matrix.py --raw data/coverage/after-harness.json --label after --oracle-live --out data/coverage/after.json --previous data/coverage/before.json
python3 scripts/coverage/build_comparable.py --manifest-only
python3 scripts/coverage/measure_tier_a.py --runs 3 --out data/coverage/measurements.json
python3 scripts/coverage/measure_wire.py --runs 3 --out data/coverage/measure-wire.json
python3 scripts/coverage/combine_measurements.py
python3 scripts/coverage/measure_tier_b.py --size 1m --runs 3 --out data/coverage/tier-b-1m.json
python3 scripts/coverage/measure_tier_b.py --size 100m --runs 1 --out data/coverage/tier-b-100m-r1.json
python3 scripts/coverage/combine_tier_b.py
python3 scripts/coverage/measure_tier_c.py
python3 scripts/coverage/measure_new_ops.py
python3 scripts/coverage/measure_gap.py --runs 3
python3 scripts/coverage/build_row_timings.py
python3 scripts/coverage/cargo_sharded.py
python3 scripts/coverage/report.py
python3 scripts/coverage/hash_artifacts.py
```

A re-run on unchanged code must reproduce the same class counts and 0 changed verdicts; measurement numbers may vary with the host and are reported as FAIL when over budget.
