# Aggregate 1M vs 100M contract — four lanes

Build: `ea4afd341233620f57442278aa5ac4760b7bed9b` · daemon sha256 `351d356bfe58e2c64cca9a9444a86df52791eb65da347706c09b2c2c6d26312a`

**Headline:** this is a coverage/classification contract, **not a global PASS**. A routed 19/19 PASS; B materialized 2/2 PASS; C raw scan 2 completed / 2 FAIL; D 3 expected_error + 18 declined. There is no global `zero >5x` claim and no summing PASS across lanes.

Cold protocol: fresh daemon per side/case, cache TTL 0, the aggregate is the first call after the socket appears, then three warm calls are diagnostics; cold decides.

## Counts (separate by lane)

| lane | result | count |
|---|---|---:|
| A routed/indexed | PASS | 19 |
| A routed/indexed | FAIL | 0 |
| B materialized/metadata | PASS ≤10 s | 2 |
| B materialized/metadata | FAIL | 0 |
| C raw scan | completed (timed) | 2 |
| C raw scan | PASS ≤10 s | 0 |
| C raw scan | FAIL/timeout | 2 |
| D unsupported | expected_error | 3 |
| D unsupported | declined | 18 |
| total | | 44 |

## A — routed/indexed (ratio gate ≤3.00x, docs=1)

| id | stages | 1M/100M cold ms | ratio | p50 1M/100M | p95 1M/100M | docs 1M/100M | plan | proof hits | verdict | owner |
|---|---|---:|---:|---:|---:|---:|---|---|---|---|
| `agg-routed-group` | $match, $group | 8.117405/7.602194 | **0.93653x** | 1.246851/1.149585 | 1.424018/1.316345 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-group-accum` | $match, $group | 6.166506/4.644426 | **0.75317x** | 1.082478/1.10885 | 1.254881/1.332037 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-project` | $match, $project | 6.282272/4.464139 | **0.710593x** | 1.026077/1.065079 | 1.312551/1.284068 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-addfields` | $match, $addFields, $unset | 6.510887/4.526633 | **0.695241x** | 1.220529/1.293618 | 6.514261/1.470989 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-set` | $match, $set | 6.14182/4.550221 | **0.740859x** | 1.029897/1.161626 | 1.245433/1.435513 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-group-stats` | $match, $group | 6.583344/4.926315 | **0.7483x** | 1.561098/1.278724 | 1.860457/1.422179 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-unwind` | $match, $unwind, $group | 7.383903/4.971221 | **0.673251x** | 1.642799/1.263246 | 13.848001/1.83662 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-sort` | $match, $sort, $skip, $limit | 6.131909/4.506036 | **0.73485x** | 0.98357/1.075835 | 1.182295/1.263543 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-facet` | $match, $facet | 6.267417/4.585202 | **0.731594x** | 1.148205/1.102585 | 1.287393/1.294787 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-bucket` | $match, $bucket | 6.272563/4.498192 | **0.717122x** | 1.113761/1.092659 | 1.259036/1.30458 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-bucket-auto` | $match, $bucketAuto | 6.338833/4.75088 | **0.749488x** | 1.02244/1.109624 | 1.331139/1.368581 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-sort-by-count` | $match, $sortByCount | 6.626466/5.094066 | **0.768746x** | 1.191939/1.213792 | 1.478579/1.31855 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-count` | $match, $count | 6.227294/4.505084 | **0.723442x** | 0.988473/1.262757 | 1.290087/9.05604 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-window` | $match, $setWindowFields | 6.417796/4.719664 | **0.735403x** | 1.194625/1.356822 | 1.342747/1.449825 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-replace-root` | $match, $replaceRoot | 6.406338/4.834756 | **0.754683x** | 1.052217/1.152547 | 1.209735/1.361791 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-replace-with` | $match, $replaceWith | 6.2122/4.460936 | **0.718093x** | 1.123751/1.049114 | 1.241029/1.241215 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-sample` | $match, $sample | 14.67831/4.739425 | **0.322886x** | 0.936044/1.252011 | 1.108484/1.840141 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-densify` | $match, $densify | 6.368446/4.887982 | **0.767531x** | 1.029272/1.232879 | 1.376372/1.671908 | 1/1 | routed-aggregate | 1/1 | PASS |  |
| `agg-routed-fill` | $match, $fill | 6.248098/4.808562 | **0.769604x** | 1.230575/1.366033 | 1.48908/1.611074 | 1/1 | routed-aggregate | 1/1 | PASS |  |

A uses a shared `$in` list with one fixture-local `_id` per side (`u0000002` / `gh-34495359374-s00`). Each side returns exactly one document, so a hit is never compared with a miss. The route proof is a prefix lookup; it is not presented as an aggregate explain.

## B — materialized/sidecar or metadata (absolute ≤10 s)

| id | kind | stages | 1M/100M cold ms | p50 1M/100M | p95 1M/100M | ratio diagnostic | docs 1M/100M | plan | verdict | owner |
|---|---|---|---:|---:|---:|---:|---:|---|---|---|
| `agg-full-group` | sidecar | $group | 17.199855/545.179869 | 2.544612/2.845319 | 2.886251/3.248914 | 31.696771x | 1000000/100000045 | group-sidecar | PASS |
| `agg-full-count` | metadata | $count | 4.164045/4.338285 | 0.895565/0.691448 | 1.129571/0.871495 | 1.041844x | 1000000/100000045 | count-metadata | PASS |

B is **not a raw full scan**. `group-sidecar` reads materialized per-bucket partials; `count-metadata` reads count metadata. The sidecar contract covers only empty `$match`, sealed buckets and `$sum/$count/$avg/$min/$max`. For the sidecar row, the materialized `n` totals equal the collection count on both sides (1,000,000 / 100,000,045); this is recorded as `sidecar_matches_count=true`, not inferred from the collection count.

## C — raw full scan (no ratio; FAIL if timeout/over budget)

| id | stages | plan | 1M cold ms | 100M cold ms | warm runs | p50 | p95 | docs 100M | verdict | owner | reason |
|---|---|---|---:|---:|---|---:|---:|---:|---|---|---|
| `raw-full-sort` | $sort, $limit | raw-scan | 277.507896 | 59410.344915 | 3 | 46282.638672 | 46856.635644 | 100000045 | FAIL | T19d | raw 100M scan exceeded 10 s (59410.344915 ms) |
| `raw-full-group` | $group | raw-scan | 29.919691 | 752788.147484 | 3 | 2.389185 | 15.745304 | 100000045 | FAIL | T7 | raw 100M scan exceeded 10 s (752788.147484 ms) |

C is intentionally **not** counted as a pass. It is the honest batch path for an unindexed 100M scan. Warm runs can hit page/result caches after the cold scan; cold decides. C has no local unsharded 100M reference because the boundary forbids copying the 60 GB fixture.

## D — unsupported/declined (owner + reason, no PASS)

| id | kind | stages/accumulators | expected_error | not_measured_reason | verdict | owner |
|---|---|---|---|---|---|---|
| `agg-routed-lookup` | expected_error | $match, $lookup | invalid_query | cross-shard $lookup is not supported; expected_error backlog | EXPECTED_ERROR | T7 |
| `agg-routed-union-with` | expected_error | $match, $unionWith | invalid_query | cross-shard $unionWith is not supported; expected_error backlog | EXPECTED_ERROR | T7 |
| `agg-routed-graph-lookup` | expected_error | $match, $graphLookup | invalid_query | cross-shard $graphLookup is not supported; expected_error backlog | EXPECTED_ERROR | T7 |
| `agg-routed-out` | declined | $match, $out |  | $out writes outside the disposable contract-gap collection; out of scope | DECLINED | T19d |
| `agg-routed-merge` | declined | $match, $merge |  | $merge writes outside the disposable contract-gap collection; out of scope | DECLINED | T19d |
| `agg-full-match-group` | declined | $match, $group |  | filtered full-scan $group cannot use the materialized group sidecar without an index; named T19d scan backlog, excluded from the 10s budget | DECLINED | T19d |
| `agg-full-project-limit` | declined | $project, $limit |  | $project+$limit is not a full aggregate scan; $project is covered by routed cases, so this duplicate scan is excluded | DECLINED | T19d |
| `agg-routed-time-bucket-gapfill` | declined | $match, $timeBucketGapfill |  | $timeBucketGapfill needs a time-series bucket profile and shared time bounds; not a sharded columnar aggregate in this build | DECLINED | T19d |
| `agg-routed-market-session` | declined | $match, $marketSession |  | $marketSession needs exchange-session config unavailable on the sharded fixtures; not counted as a pass | DECLINED | T19d |
| `acc-addtosetunordered` | unsupported | $group / $addToSetUnordered |  | `$addToSetUnordered` jest wspierany lokalnie, ale nie jest mergeable w sharded $group (tylko $sum/$count/$min/$max/$avg); brak wiersza merge => expected_error/unsupported | DECLINED | T7 |
| `acc-histogram` | unsupported | $group / $histogram |  | `$histogram` jest wspierany lokalnie, ale nie jest mergeable w sharded $group (tylko $sum/$count/$min/$max/$avg); brak wiersza merge => expected_error/unsupported | DECLINED | T7 |
| `acc-counteragg` | unsupported | $group / $counterAgg |  | `$counterAgg` jest wspierany lokalnie, ale nie jest mergeable w sharded $group (tylko $sum/$count/$min/$max/$avg); brak wiersza merge => expected_error/unsupported | DECLINED | T7 |
| `acc-gaugeagg` | unsupported | $group / $gaugeAgg |  | `$gaugeAgg` jest wspierany lokalnie, ale nie jest mergeable w sharded $group (tylko $sum/$count/$min/$max/$avg); brak wiersza merge => expected_error/unsupported | DECLINED | T7 |
| `acc-vwap` | unsupported | $group / $vwap |  | `$vwap` jest wspierany lokalnie, ale nie jest mergeable w sharded $group (tylko $sum/$count/$min/$max/$avg); brak wiersza merge => expected_error/unsupported | DECLINED | T7 |
| `acc-corr` | unsupported | $group / $corr |  | `$corr` jest wspierany lokalnie, ale nie jest mergeable w sharded $group (tylko $sum/$count/$min/$max/$avg); brak wiersza merge => expected_error/unsupported | DECLINED | T7 |
| `acc-covariance` | unsupported | $group / $covariance |  | `$covariance` jest wspierany lokalnie, ale nie jest mergeable w sharded $group (tylko $sum/$count/$min/$max/$avg); brak wiersza merge => expected_error/unsupported | DECLINED | T7 |
| `acc-regression` | unsupported | $group / $regression |  | `$regression` jest wspierany lokalnie, ale nie jest mergeable w sharded $group (tylko $sum/$count/$min/$max/$avg); brak wiersza merge => expected_error/unsupported | DECLINED | T7 |
| `stage-search` | unsupported | $search |  | sharded $search requires a text/search index absent on the 100M fixture; row is explicit unsupported, not a pass | DECLINED | T7 |
| `stage-searchmeta` | unsupported | $searchMeta |  | sharded $searchMeta requires a text/search index absent on the 100M fixture; row is explicit unsupported, not a pass | DECLINED | T7 |
| `stage-vectorsearch` | unsupported | $vectorSearch |  | sharded $vectorSearch requires a vector index absent on the 100M fixture; row is explicit unsupported, not a pass | DECLINED | T7 |
| `merge-unsupported-accumulators` | unsupported | $group |  | sharded merge path supports only $sum/$count/$min/$max/$avg; $addToSet and other accumulators return ShardedUnsupported even though a 1-doc routed case can execute locally | DECLINED | T7 |

## Exact timed requests

- `agg-routed-group` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$group":{"_id":"$status","n":{"$sum":1}}}]`
  - request sha256 `37b254d86db5a2192a175e3a548e03efc7c9b5318886130992559198f4c63180`; result sha256 `9302c8aca4e6faed541d25474e2e8c53d576efc3187629d35e1ff042a75f9570`
  - cold `8.117405` ms; warm `[1.424018, 1.246851, 1.163724]`; p50 `1.246851`; p95 `1.424018`
- `agg-routed-group` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$group":{"_id":"$status","n":{"$sum":1}}}]`
  - request sha256 `37b254d86db5a2192a175e3a548e03efc7c9b5318886130992559198f4c63180`; result sha256 `f339dba122b12625aa38194d46200316f3e99bf480d920c57c57660fe1824bea`
  - cold `7.602194` ms; warm `[1.316345, 1.106527, 1.149585]`; p50 `1.149585`; p95 `1.316345`
- `agg-routed-group-accum` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$group":{"_id":null,"n":{"$sum":1},"avg_len":{"$avg":{"$strLenCP":"$_id"}},"min_id":{"$min":"$_id"},"max_id":{"$max":"$_id"},"first_status":{"$first":"$status"},"last_status":{"$last":"$status"},"statuses":{"$push":"$status"}}}]`
  - request sha256 `20d85617bec0b41a7754ba4acc92c3fb6f1c9686928b6e79b31c45c92ee81cea`; result sha256 `94e0d6ddd453aac92dbf7e830d99a7ee6d7494093a4083a5f5e78f00c6e52420`
  - cold `6.166506` ms; warm `[1.254881, 1.082478, 0.989068]`; p50 `1.082478`; p95 `1.254881`
- `agg-routed-group-accum` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$group":{"_id":null,"n":{"$sum":1},"avg_len":{"$avg":{"$strLenCP":"$_id"}},"min_id":{"$min":"$_id"},"max_id":{"$max":"$_id"},"first_status":{"$first":"$status"},"last_status":{"$last":"$status"},"statuses":{"$push":"$status"}}}]`
  - request sha256 `20d85617bec0b41a7754ba4acc92c3fb6f1c9686928b6e79b31c45c92ee81cea`; result sha256 `95e0f69a0c0990991b22871fee0d15f6311a7e049a4b0f3f335539934dc24ebc`
  - cold `4.644426` ms; warm `[1.332037, 1.10885, 1.071075]`; p50 `1.10885`; p95 `1.332037`
- `agg-routed-project` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$project":{"_id":1,"status":1,"id_len":{"$strLenCP":"$_id"}}}]`
  - request sha256 `f899c30e128aa71aa2ca32275b216a5c48afd9b82e1053021543f31f6024a275`; result sha256 `33a509c66cd99783d78c6fec249f571853228e85bf86a8ba87e63fb763ca6284`
  - cold `6.282272` ms; warm `[1.312551, 1.026077, 0.965939]`; p50 `1.026077`; p95 `1.312551`
- `agg-routed-project` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$project":{"_id":1,"status":1,"id_len":{"$strLenCP":"$_id"}}}]`
  - request sha256 `f899c30e128aa71aa2ca32275b216a5c48afd9b82e1053021543f31f6024a275`; result sha256 `c896f1612eb34184e869e63d2495072d0fd7609e2af93d71425171aee80a42f5`
  - cold `4.464139` ms; warm `[1.284068, 1.065079, 0.985494]`; p50 `1.065079`; p95 `1.284068`
- `agg-routed-addfields` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$addFields":{"label":{"$toUpper":["$status"]},"arr":[1,2]}},{"$unset":["email","blob"]}]`
  - request sha256 `b1ecffdc1031c1f4437f2903c8524e24186d86ccc860a27e6be9606b8de1ef1b`; result sha256 `bb0753ecfc9473023404de806dcfae0db72ca8a8a77ec98035319624d3ca2f2f`
  - cold `6.510887` ms; warm `[1.220529, 1.146184, 6.514261]`; p50 `1.220529`; p95 `6.514261`
- `agg-routed-addfields` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$addFields":{"label":{"$toUpper":["$status"]},"arr":[1,2]}},{"$unset":["email","blob"]}]`
  - request sha256 `b1ecffdc1031c1f4437f2903c8524e24186d86ccc860a27e6be9606b8de1ef1b`; result sha256 `016d57b9be1efac4a0b4929c3aaae430745c151cdf4d5d081879c12814497ce3`
  - cold `4.526633` ms; warm `[1.470989, 1.293618, 1.187506]`; p50 `1.293618`; p95 `1.470989`
- `agg-routed-set` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$set":{"label":{"$toUpper":["$status"]}}}]`
  - request sha256 `35d59842d42066f88cf482784c2d0ffad2d54ba5f0b6b762c23951bfea5fac15`; result sha256 `70ae16c411bbf61b27e17db919364ce729dfcd611f01108c190e8ee2eb69873f`
  - cold `6.14182` ms; warm `[1.245433, 1.029897, 0.967473]`; p50 `1.029897`; p95 `1.245433`
- `agg-routed-set` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$set":{"label":{"$toUpper":["$status"]}}}]`
  - request sha256 `35d59842d42066f88cf482784c2d0ffad2d54ba5f0b6b762c23951bfea5fac15`; result sha256 `3a9ff07e7e4343e13c775c40c50ac2fb1956176cae3c33e6d261589aa0de558f`
  - cold `4.550221` ms; warm `[1.435513, 1.161626, 1.095316]`; p50 `1.161626`; p95 `1.435513`
- `agg-routed-group-stats` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$group":{"_id":null,"sum":{"$sum":{"$strLenCP":"$_id"}},"avg":{"$avg":{"$strLenCP":"$_id"}},"min":{"$min":"$_id"},"max":{"$max":"$_id"},"first":{"$first":"$_id"},"last":{"$last":"$_id"},"push":{"$push":"$status"},"add":{"$addToSet":"$status"},"cnt":{"$count":{}},"sdpop":{"$stdDevPop":{"$strLenCP":"$_id"}},"sdsamp":{"$stdDevSamp":{"$strLenCP":"$_id"}},"med":{"$median":{"input":{"$strLenCP":"$_id"},"method":"approximate"}},"pct":{"$p…`
  - request sha256 `2401880d4d72516d4e95990ed2a729c010ad99a68388bf5f09ed4df22849042b`; result sha256 `c78920965daaa9372ac88dd1ee09eed1a3a7d5cfebe3c77c3210e18f698a418b`
  - cold `6.583344` ms; warm `[1.860457, 1.449918, 1.561098]`; p50 `1.561098`; p95 `1.860457`
- `agg-routed-group-stats` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$group":{"_id":null,"sum":{"$sum":{"$strLenCP":"$_id"}},"avg":{"$avg":{"$strLenCP":"$_id"}},"min":{"$min":"$_id"},"max":{"$max":"$_id"},"first":{"$first":"$_id"},"last":{"$last":"$_id"},"push":{"$push":"$status"},"add":{"$addToSet":"$status"},"cnt":{"$count":{}},"sdpop":{"$stdDevPop":{"$strLenCP":"$_id"}},"sdsamp":{"$stdDevSamp":{"$strLenCP":"$_id"}},"med":{"$median":{"input":{"$strLenCP":"$_id"},"method":"approximate"}},"pct":{"$p…`
  - request sha256 `2401880d4d72516d4e95990ed2a729c010ad99a68388bf5f09ed4df22849042b`; result sha256 `be9e58fabcaed2d5e719f5f1b23369cb56e158ca88618fc328b0e2229c3a30f5`
  - cold `4.926315` ms; warm `[1.422179, 1.278724, 1.203069]`; p50 `1.278724`; p95 `1.422179`
- `agg-routed-unwind` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$addFields":{"arr":[1,2]}},{"$unwind":"$arr"},{"$group":{"_id":"$_id","n":{"$sum":1}}}]`
  - request sha256 `cf27dbf03ad552564650790bb71db771ba05591c8368b3c82b116460ef640fc7`; result sha256 `2ed4bcb228696fe41d70f7c7b18c8f0a1a884c96ab078a70118dd4e05630726a`
  - cold `7.383903` ms; warm `[1.642799, 1.237397, 13.848001]`; p50 `1.642799`; p95 `13.848001`
- `agg-routed-unwind` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$addFields":{"arr":[1,2]}},{"$unwind":"$arr"},{"$group":{"_id":"$_id","n":{"$sum":1}}}]`
  - request sha256 `cf27dbf03ad552564650790bb71db771ba05591c8368b3c82b116460ef640fc7`; result sha256 `e5501d98d9b20068aa3268d8d5ab7a212aa6f61545e34e60a4148d003035f747`
  - cold `4.971221` ms; warm `[1.83662, 1.263246, 1.119417]`; p50 `1.263246`; p95 `1.83662`
- `agg-routed-sort` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$sort":{"_id":1}},{"$skip":0},{"$limit":1}]`
  - request sha256 `e2fd71a42c8ef6685ccdc4a95a508a1f40121109d9d44699bbcbaf32eff9cc4d`; result sha256 `d4bf6531430d882d07423e71d480db21b2c23fb9b80479913c1021abaadb724b`
  - cold `6.131909` ms; warm `[1.182295, 0.98357, 0.926558]`; p50 `0.98357`; p95 `1.182295`
- `agg-routed-sort` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$sort":{"_id":1}},{"$skip":0},{"$limit":1}]`
  - request sha256 `e2fd71a42c8ef6685ccdc4a95a508a1f40121109d9d44699bbcbaf32eff9cc4d`; result sha256 `2d761ade575e6afda3551cdbc025c1d1a758d1b378a30c307ff206ed59614f6c`
  - cold `4.506036` ms; warm `[1.263543, 1.075835, 1.022532]`; p50 `1.075835`; p95 `1.263543`
- `agg-routed-facet` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$facet":{"by_status":[{"$group":{"_id":"$status","n":{"$sum":1}}}],"ids":[{"$project":{"_id":1}}]}}]`
  - request sha256 `f6886bcf3ebfbb346a505f432b67d42ff46575951e7746df01b5c61b95998016`; result sha256 `d0b430a3d12378fa07bed9b56e7321fa8acbc8606933105f775422e189f9b8a5`
  - cold `6.267417` ms; warm `[1.287393, 1.096913, 1.148205]`; p50 `1.148205`; p95 `1.287393`
- `agg-routed-facet` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$facet":{"by_status":[{"$group":{"_id":"$status","n":{"$sum":1}}}],"ids":[{"$project":{"_id":1}}]}}]`
  - request sha256 `f6886bcf3ebfbb346a505f432b67d42ff46575951e7746df01b5c61b95998016`; result sha256 `b675ba32432c3e06db2b8ef6576e9d5aaa4f050cd81dbfd4ac12e73c864aa93c`
  - cold `4.585202` ms; warm `[1.294787, 1.102585, 1.072107]`; p50 `1.102585`; p95 `1.294787`
- `agg-routed-bucket` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$bucket":{"groupBy":{"$strLenCP":"$_id"},"boundaries":[0,20,40],"default":"other","output":{"n":{"$sum":1}}}}]`
  - request sha256 `72e9d0d27a34c539627c053d10f11a9188034f1cf1e87d880141d12780b14aa5`; result sha256 `44b4a3b5ed000ff92159de6065043a009e93649844129ca8c42b68b3173a7365`
  - cold `6.272563` ms; warm `[1.259036, 1.099755, 1.113761]`; p50 `1.113761`; p95 `1.259036`
- `agg-routed-bucket` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$bucket":{"groupBy":{"$strLenCP":"$_id"},"boundaries":[0,20,40],"default":"other","output":{"n":{"$sum":1}}}}]`
  - request sha256 `72e9d0d27a34c539627c053d10f11a9188034f1cf1e87d880141d12780b14aa5`; result sha256 `44b4a3b5ed000ff92159de6065043a009e93649844129ca8c42b68b3173a7365`
  - cold `4.498192` ms; warm `[1.30458, 1.092659, 1.031145]`; p50 `1.092659`; p95 `1.30458`
- `agg-routed-bucket-auto` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$bucketAuto":{"groupBy":{"$strLenCP":"$_id"},"buckets":2}}]`
  - request sha256 `55a5fb939782ca106716ef0562ec5c278cd57999e55564c11091b3f54eaa18cb`; result sha256 `0b2b7afc0d0a6a9965531d917e71f8c20d1692f351bcce3556fcc891bb2e79a7`
  - cold `6.338833` ms; warm `[1.331139, 1.016677, 1.02244]`; p50 `1.02244`; p95 `1.331139`
- `agg-routed-bucket-auto` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$bucketAuto":{"groupBy":{"$strLenCP":"$_id"},"buckets":2}}]`
  - request sha256 `55a5fb939782ca106716ef0562ec5c278cd57999e55564c11091b3f54eaa18cb`; result sha256 `77cfa256eed32328659922ddf99696954e0fff0b76230f6cb928ca01bd0bcbd3`
  - cold `4.75088` ms; warm `[1.368581, 1.109624, 1.017774]`; p50 `1.109624`; p95 `1.368581`
- `agg-routed-sort-by-count` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$sortByCount":"$status"}]`
  - request sha256 `067571fc75e2e927cb25cf73a576035cefa37b0f766fd994106d30866b8938b5`; result sha256 `7fe749143b920ea244f035025226653a26d36c3d16e380c7b0dc28b8f90bc075`
  - cold `6.626466` ms; warm `[1.478579, 1.191939, 1.108562]`; p50 `1.191939`; p95 `1.478579`
- `agg-routed-sort-by-count` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$sortByCount":"$status"}]`
  - request sha256 `067571fc75e2e927cb25cf73a576035cefa37b0f766fd994106d30866b8938b5`; result sha256 `db6f1a98517870664682a9683bba3ef86317ef753ad453ec2933c532a9dcb5fe`
  - cold `5.094066` ms; warm `[1.31855, 1.213792, 1.054792]`; p50 `1.213792`; p95 `1.31855`
- `agg-routed-count` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$count":"n"}]`
  - request sha256 `74f5d7d1150e16ee76b9f238e24ab630e6ce0e9b6ae9d7f5ab68d011d4c2bf9c`; result sha256 `b5acc7741adcb130d4c986ada5c4d3f007e8af0e1bb475c720b5081118bb4ab3`
  - cold `6.227294` ms; warm `[1.290087, 0.988473, 0.944771]`; p50 `0.988473`; p95 `1.290087`
- `agg-routed-count` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$count":"n"}]`
  - request sha256 `74f5d7d1150e16ee76b9f238e24ab630e6ce0e9b6ae9d7f5ab68d011d4c2bf9c`; result sha256 `b5acc7741adcb130d4c986ada5c4d3f007e8af0e1bb475c720b5081118bb4ab3`
  - cold `4.505084` ms; warm `[1.262757, 1.125732, 9.05604]`; p50 `1.262757`; p95 `9.05604`
- `agg-routed-window` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$setWindowFields":{"partitionBy":"$status","sortBy":{"_id":1},"output":{"row":{"$documentNumber":{}}}}}]`
  - request sha256 `a4a3b0330f0ac4ced110225fbfe7f187a5bb26b1c9a2256176a4195dd7e38d8b`; result sha256 `414f6530769a8a18d0a6b5cccb2f249b132cf3596fc6c31ba96069c5e2b8faeb`
  - cold `6.417796` ms; warm `[1.342747, 1.194625, 1.073687]`; p50 `1.194625`; p95 `1.342747`
- `agg-routed-window` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$setWindowFields":{"partitionBy":"$status","sortBy":{"_id":1},"output":{"row":{"$documentNumber":{}}}}}]`
  - request sha256 `a4a3b0330f0ac4ced110225fbfe7f187a5bb26b1c9a2256176a4195dd7e38d8b`; result sha256 `b533a7d71c4d4aa7affe4aa227efcb8bd4436af61b9230f01d555c56fad6c206`
  - cold `4.719664` ms; warm `[1.449825, 1.356822, 1.180832]`; p50 `1.356822`; p95 `1.449825`
- `agg-routed-replace-root` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$replaceRoot":{"newRoot":{"id":"$_id","status":"$status"}}}]`
  - request sha256 `bb51634131001f5b2c63043b3735325db6238a1fde3fa2607bbc108e03255fb2`; result sha256 `a604b5d735abd826d15253185b25b4da35eb102b14a81f9a1b0295467b8b9ec5`
  - cold `6.406338` ms; warm `[1.209735, 0.977356, 1.052217]`; p50 `1.052217`; p95 `1.209735`
- `agg-routed-replace-root` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$replaceRoot":{"newRoot":{"id":"$_id","status":"$status"}}}]`
  - request sha256 `bb51634131001f5b2c63043b3735325db6238a1fde3fa2607bbc108e03255fb2`; result sha256 `f9515f01495c5bda5fbdeccd9527786c9a9cea8dd4d4cde5772fe0d17c57e80e`
  - cold `4.834756` ms; warm `[1.361791, 1.152547, 1.010122]`; p50 `1.152547`; p95 `1.361791`
- `agg-routed-replace-with` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$replaceWith":{"id":"$_id","status":"$status"}}]`
  - request sha256 `d7be216e38e7a1a0aa745a48704f6d77400fd4b348983cb3e05a492237a70e1d`; result sha256 `a604b5d735abd826d15253185b25b4da35eb102b14a81f9a1b0295467b8b9ec5`
  - cold `6.2122` ms; warm `[1.241029, 1.123751, 1.01626]`; p50 `1.123751`; p95 `1.241029`
- `agg-routed-replace-with` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$replaceWith":{"id":"$_id","status":"$status"}}]`
  - request sha256 `d7be216e38e7a1a0aa745a48704f6d77400fd4b348983cb3e05a492237a70e1d`; result sha256 `f9515f01495c5bda5fbdeccd9527786c9a9cea8dd4d4cde5772fe0d17c57e80e`
  - cold `4.460936` ms; warm `[1.241215, 1.049114, 1.005188]`; p50 `1.049114`; p95 `1.241215`
- `agg-routed-sample` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$sample":{"size":1}}]`
  - request sha256 `f6a95ded2e114a66f33fcbf630165bf18d702ff12bfb2eeb1a4adee75861408f`; result sha256 `d4bf6531430d882d07423e71d480db21b2c23fb9b80479913c1021abaadb724b`
  - cold `14.67831` ms; warm `[1.108484, 0.936044, 0.918462]`; p50 `0.936044`; p95 `1.108484`
- `agg-routed-sample` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$sample":{"size":1}}]`
  - request sha256 `f6a95ded2e114a66f33fcbf630165bf18d702ff12bfb2eeb1a4adee75861408f`; result sha256 `2d761ade575e6afda3551cdbc025c1d1a758d1b378a30c307ff206ed59614f6c`
  - cold `4.739425` ms; warm `[1.840141, 1.252011, 1.098668]`; p50 `1.252011`; p95 `1.840141`
- `agg-routed-densify` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$densify":{"field":"n","range":{"step":1,"bounds":"full"}}}]`
  - request sha256 `f88991db2a7280c23e27212b4b3828cfa851c713587a0961530b075596dbd85b`; result sha256 `d4bf6531430d882d07423e71d480db21b2c23fb9b80479913c1021abaadb724b`
  - cold `6.368446` ms; warm `[1.376372, 1.029272, 0.996261]`; p50 `1.029272`; p95 `1.376372`
- `agg-routed-densify` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$densify":{"field":"n","range":{"step":1,"bounds":"full"}}}]`
  - request sha256 `f88991db2a7280c23e27212b4b3828cfa851c713587a0961530b075596dbd85b`; result sha256 `2d761ade575e6afda3551cdbc025c1d1a758d1b378a30c307ff206ed59614f6c`
  - cold `4.887982` ms; warm `[1.671908, 1.232879, 1.066428]`; p50 `1.232879`; p95 `1.671908`
- `agg-routed-fill` 1m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$fill":{"output":{"status":{"value":"unknown"}}}}]`
  - request sha256 `ad73f502e66bbb753c9204426d4329301ee6e3f39821332a4c2c3c5f2e0b7356`; result sha256 `d4bf6531430d882d07423e71d480db21b2c23fb9b80479913c1021abaadb724b`
  - cold `6.248098` ms; warm `[1.48908, 1.230575, 1.055734]`; p50 `1.230575`; p95 `1.48908`
- `agg-routed-fill` 100m: `[{"$match":{"_id":{"$in":["u0000002","gh-34495359374-s00"]}}},{"$fill":{"output":{"status":{"value":"unknown"}}}}]`
  - request sha256 `ad73f502e66bbb753c9204426d4329301ee6e3f39821332a4c2c3c5f2e0b7356`; result sha256 `2d761ade575e6afda3551cdbc025c1d1a758d1b378a30c307ff206ed59614f6c`
  - cold `4.808562` ms; warm `[1.611074, 1.366033, 1.185513]`; p50 `1.366033`; p95 `1.611074`
- `agg-full-group` 1m: `[{"$group":{"_id":"$status","n":{"$sum":1},"total":{"$sum":"$amount"}}}]`
  - request sha256 `0b7e4fbc524f60a37c6c160523cc36fbd1290f82ddd7e3a157944a2da52d455f`; result sha256 `e4a1779d3296f8857b0524cb5e22875ea761068056a8e7b3203ad2a45e147365`
  - cold `17.199855` ms; warm `[2.886251, 2.544612, 2.506399]`; p50 `2.544612`; p95 `2.886251`
- `agg-full-group` 100m: `[{"$group":{"_id":"$status","n":{"$sum":1},"total":{"$sum":"$amount"}}}]`
  - request sha256 `0b7e4fbc524f60a37c6c160523cc36fbd1290f82ddd7e3a157944a2da52d455f`; result sha256 `ad49ffd8509c5e24822e742a1e82880e706342cc1c87cd76c83531d50da046f9`
  - cold `545.179869` ms; warm `[3.248914, 2.845319, 2.679255]`; p50 `2.845319`; p95 `3.248914`
- `agg-full-count` 1m: `[{"$count":"n"}]`
  - request sha256 `6a295c07bc110442dccfbe25df28a4227d19e4fd8f1fd0a5b04ef5209bda2efb`; result sha256 `09450466dbbcc110664550da142b3dd749391dfb7e8de93164a7840c46c4b243`
  - cold `4.164045` ms; warm `[1.129571, 0.895565, 0.878871]`; p50 `0.895565`; p95 `1.129571`
- `agg-full-count` 100m: `[{"$count":"n"}]`
  - request sha256 `6a295c07bc110442dccfbe25df28a4227d19e4fd8f1fd0a5b04ef5209bda2efb`; result sha256 `637fa31bd9836e855078ea2748b817f7b5ed0829d7ece154a17ef3cd1e3d2aef`
  - cold `4.338285` ms; warm `[0.871495, 0.682037, 0.691448]`; p50 `0.691448`; p95 `0.871495`
- `raw-full-sort` 1m: `[{"$sort":{"status":1,"_id":1}},{"$limit":10}]`
  - request sha256 `b4a92c7b017c4045f0f38c638c828ce2b96c21183cf57f64dbad4d17b56f6ecf`; result sha256 `10ea4405c18f38f6daf8bc1e3a6e60867ac3d5bfe507e832b9db301274810ecd`
  - cold `277.507896` ms; warm `[144.470943, 155.230894, 140.999956]`; p50 `144.470943`; p95 `155.230894`
- `raw-full-sort` 100m: `[{"$sort":{"status":1,"_id":1}},{"$limit":10}]`
  - request sha256 `b4a92c7b017c4045f0f38c638c828ce2b96c21183cf57f64dbad4d17b56f6ecf`; result sha256 `3e8f6f25c4c2e047aceccd2b768bf7cd56c4c5162b8c3b4049be61a8656c1384`
  - cold `59410.344915` ms; warm `[45895.279895, 46282.638672, 46856.635644]`; p50 `46282.638672`; p95 `46856.635644`
- `raw-full-group` 1m: `[{"$group":{"_id":"$status","n":{"$sum":1}}}]`
  - request sha256 `eaedf48e13f5f32f2e229b1449863b5fd34e6165d8bf3bbdccf3ffcaf2d95b66`; result sha256 `6de3184b523adeedd168e68d382b38f65e9e5737b68e8e74c181b99df8a3f413`
  - cold `29.919691` ms; warm `[2.510425, 2.301491, 2.14592]`; p50 `2.301491`; p95 `2.510425`
- `raw-full-group` 100m: `[{"$group":{"_id":"$status","n":{"$sum":1}}}]`
  - request sha256 `eaedf48e13f5f32f2e229b1449863b5fd34e6165d8bf3bbdccf3ffcaf2d95b66`; result sha256 `4b28c5d565c1df14c15bcfd37d6dd8ccfa991cd632013ae99fb88500a1711675`
  - cold `752788.147484` ms; warm `[15.745304, 2.389185, 2.275672]`; p50 `2.389185`; p95 `15.745304`

## Parity

Lane A exact sharded-vs-local parity: **38/38** matches (mismatches=0). identical sharded and local unsharded result per fixture side; exact JSON equality after canonical key ordering; fixture-local ids are not cross-normalized Scope: lane A exact; lane B exact on sidecar fixture; lane C not checked. B parity is covered by sidecar-correctness sharded-vs-local comparison; C is a raw 100M scan and has no local unsharded 100M reference without copying the fixture

## B parity / sidecar correctness

Artifact `data/coverage/sidecar-correctness.json` records trigger, ready, update, delete, restart, open-bucket error, filtered `$group` error and non-mergeable `$addToSet` error. Exact sharded-vs-local sidecar result parity: True (same pipeline, exact JSON equality, no numeric type conversion). Open-bucket result: `group spec not materialized: collection `docs` has open/unsealed rows; seal them before the sidecar can serve `$group`, or set NONODB_AGGREGATE_ALLOW_SCAN=1 for an explicit general scan`. Filtered result: `group spec not materialized: filtered `$match` + `$group` cannot use the unfiltered materialized sidecar; remove the filter, or set NONODB_AGGREGATE_ALLOW_SCAN=1 for an explicit general scan`. Non-mergeable result: `sharded: $addToSet not supported ($group accumulator is not mergeable)`.

## Coverage ownership (exactly one primary row per stage/accumulator)

Additional non-primary cases remain in the JSON matrix; this table assigns each supported item exactly one primary row/lane.

| stage/operator | primary case |
|---|---|
| `$addFields` | `agg-routed-addfields` |
| `$bucket` | `agg-routed-bucket` |
| `$bucketAuto` | `agg-routed-bucket-auto` |
| `$count` | `agg-routed-count` |
| `$densify` | `agg-routed-densify` |
| `$facet` | `agg-routed-facet` |
| `$fill` | `agg-routed-fill` |
| `$graphLookup` | `agg-routed-graph-lookup` |
| `$group` | `agg-routed-group` |
| `$limit` | `agg-routed-sort` |
| `$lookup` | `agg-routed-lookup` |
| `$marketSession` | `agg-routed-market-session` |
| `$match` | `agg-routed-group` |
| `$merge` | `agg-routed-merge` |
| `$out` | `agg-routed-out` |
| `$project` | `agg-routed-project` |
| `$replaceRoot` | `agg-routed-replace-root` |
| `$replaceWith` | `agg-routed-replace-with` |
| `$sample` | `agg-routed-sample` |
| `$search` | `stage-search` |
| `$searchMeta` | `stage-searchmeta` |
| `$set` | `agg-routed-set` |
| `$setWindowFields` | `agg-routed-window` |
| `$skip` | `agg-routed-sort` |
| `$sort` | `agg-routed-sort` |
| `$sortByCount` | `agg-routed-sort-by-count` |
| `$timeBucketGapfill` | `agg-routed-time-bucket-gapfill` |
| `$unionWith` | `agg-routed-union-with` |
| `$unset` | `agg-routed-addfields` |
| `$unwind` | `agg-routed-unwind` |
| `$vectorSearch` | `stage-vectorsearch` |

## Accumulator coverage

| accumulator | primary case |
|---|---|
| `$addToSet` | `agg-routed-group-stats` |
| `$addToSetUnordered` | `acc-addtosetunordered` |
| `$avg` | `agg-routed-group-stats` |
| `$corr` | `acc-corr` |
| `$count` | `agg-routed-group-stats` |
| `$counterAgg` | `acc-counteragg` |
| `$covariance` | `acc-covariance` |
| `$first` | `agg-routed-group-stats` |
| `$gaugeAgg` | `acc-gaugeagg` |
| `$histogram` | `acc-histogram` |
| `$last` | `agg-routed-group-stats` |
| `$max` | `agg-routed-group-stats` |
| `$median` | `agg-routed-group-stats` |
| `$min` | `agg-routed-group-stats` |
| `$percentile` | `agg-routed-group-stats` |
| `$push` | `agg-routed-group-stats` |
| `$regression` | `acc-regression` |
| `$stdDevPop` | `agg-routed-group-stats` |
| `$stdDevSamp` | `agg-routed-group-stats` |
| `$sum` | `agg-routed-group-stats` |
| `$vwap` | `acc-vwap` |

## Notes

- A is an indexed/routed point aggregate; its ratio is meaningful.
- B is a materialized or metadata path; it is fast but is not a raw scan.
- C is a genuine raw scan with `NONODB_AGGREGATE_ALLOW_SCAN=1`; no ratio, only an absolute verdict.

## Fix log (before/after)

| fix | before | after | commit |
|---|---|---|---|
| Route leading `_id` `$match` to matched shards | s03-001 aggregate full scan 716 s | routed 4.5 ms cold | `5ad4c73` |
| Routed fetch by exact `_id` + limit 1 | per-shard `$in` fetch 87 ms | exact primary-key fetch ~1 ms | `5ad4c73` |
| Keep null/missing group keys in sidecar | 100M sidecar 99,999,995 rows / stale done 21815/21816 | 100,000,045 rows / rebuilt 21816/21816 | `af25533` |
| Restore raw 100M timeout to Lane C | timeout only in D | C FAIL, 3 warm runs, cold 752788.147484 ms | `7ac3623` |
- D records unsupported merge/stages and out-of-scope writes; rows are not counted as passes.
- `$search`, `$searchMeta`, `$vectorSearch` are unsupported on the 100M fixture absent their indexes and have explicit D rows.

