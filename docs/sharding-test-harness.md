# Sharding test harness

`scripts/shard_parity_gate.py` is the repeatable functional/performance gate for
logical sharded columnar collections. It is a **verification harness only**:

- it never invokes `cargo build`, `cargo test`, `gh`, or `git push`;
- it runs release example binaries that already exist in
  `target/release/examples/`;
- it reads existing phase0/measure JSON instead of re-running phase0;
- it uses only the Python standard library.

## Prerequisites

Build (or otherwise obtain) these release examples separately:

```text
target/release/examples/shard_bench
target/release/examples/shard_import
target/release/examples/shard_attach
```

Also keep `scripts/measure_run.py` available. It is used by default to capture
ingest wall time, CPU, and peak RSS. Pass `--no-measure` to run the ingest
binary directly.

The harness stops with a clear error if a required binary or input is missing.
It never tries to build one.

## Quick start

Import a source into a fresh logical collection, benchmark it, and write
reports:

```bash
python3 scripts/shard_parity_gate.py \
  --source data/smoke-10m/events.jsonl.gz \
  --work data/shard-parity \
  --shards 10 \
  --runs 3 \
  --sample 2000 \
  --report-json data/shard-parity/report.json \
  --report-md data/shard-parity/report.md
```

`--source` is resolved relative to the repository root unless it is absolute.
The session installs the collection at `WORK/docs` and logs every command under
`WORK/logs/`.

### Attach existing phase0 shards

Use this when `scripts/shard_phase0.py` has already imported per-shard data and
you do not want to re-import:

```bash
python3 scripts/shard_parity_gate.py \
  --ingest attach \
  --work data/shard-parity-attach \
  --attach-shard data/shard-phase0/shard-00 \
  --attach-shard data/shard-phase0/shard-01 \
  --attach-shard data/shard-phase0/shard-02 \
  --runs 3 \
  --sample 2000
```

Repeat `--attach-shard` for every shard. The expected shard count is the number
of supplied directories. `--shard-key hash` is the default; phase0 data whose
IDs end in `-sNN` may use `--shard-key suffix`.

### Benchmark an existing collection

```bash
python3 scripts/shard_parity_gate.py \
  --ingest none \
  --work data/shard-parity \
  --runs 3 \
  --sample 2000
```

`--ingest none` requires `WORK/COLLECTION/catalog.json` to exist.

### Dry run

```bash
python3 scripts/shard_parity_gate.py --dry-run \
  --source data/smoke-10m/events.jsonl.gz \
  --work data/shard-parity \
  --runs 3
```

A dry run prints the resolved ingest mode, commands, environment overrides,
binary/source availability, phase0 inputs, baseline, thresholds, and output
paths. It does not create directories, write reports, or run any child process.
It exits 0 even when planned files are missing; missing paths are shown as
`missing:`.

### Read phase0 import/reencode JSON

Point `--phase0` at a file or a directory:

```bash
python3 scripts/shard_parity_gate.py --ingest none --work data/shard-parity \
  --phase0 data/shard-phase0 \
  --runs 3
```

A directory is scanned non-recursively for `*.json`. The loader accepts:

- `measure_run.py` records (`label`, `wall_seconds`, `exit_code`, `peak_rss_mb`,
  `cpu_total_seconds`);
- `phase0-summary.json` (`results` list);
- wrappers containing `results`, `import`, `reencode`, `compact`, `compacts`,
  or `records` lists.

Labels are classified as `import`, `reencode`, `compact`, or `other`. Duplicate
labels (for example a summary plus its individual per-shard JSON) are counted
once and reported as a warning. For each category the report stores record
count, success/failure counts, sum and median wall time, min/max wall time, total
CPU time, and median/max peak RSS. Non-zero `exit_code` values fail the gate.

### Baseline and regression thresholds

`--baseline` accepts either a previous report from this harness or a flat JSON
metric map. The previous report is the simplest option:

```bash
python3 scripts/shard_parity_gate.py --ingest none --work data/shard-parity \
  --baseline data/shard-parity/report.json \
  --report-json data/shard-parity/report-new.json \
  --report-md data/shard-parity/report-new.md
```

A flat baseline is also valid:

```json
{
  "count_ms": 12.5,
  "point_p50_ms": 0.31,
  "point_p95_ms": 0.80,
  "find_limit_ms": 4.2,
  "find_filter_sort_ms": 42.0,
  "ingest.wall_seconds": 600.0,
  "phase0.import.total_wall_seconds": 580.0,
  "phase0.reencode.total_wall_seconds": 210.0
}
```

Comparable metrics are:

- targeted: `point_p50_ms`, `point_p95_ms`;
- scatter: `count_ms`, `find_limit_ms`, `find_filter_sort_ms`,
  `ingest.wall_seconds`, `phase0.<category>.total_wall_seconds` (or
  `.median_wall_seconds` when that is what the baseline contains).

Default limits:

| option | default | meaning |
|---|---:|---|
| `--threshold-targeted` | 1.10 | maximum ratio for targeted (one-shard) operations |
| `--threshold-scatter` | 1.25 | maximum ratio for scatter (all-shard) operations |
| `--threshold-fail` | 2.00 | absolute ceiling; no metric may exceed it even if a class limit is raised |

A metric fails when `current / baseline` exceeds its class limit **or** the
absolute fail limit. The report records which limit was hit. All three values
are configurable and must be positive.

Exit codes:

- `0` — pass, or warn only (for example unstable optional data or duplicate
  phase0 labels);
- `1` — functional check failure, benchmark regression, or phase0 failure;
- `2` — setup/execution error (missing binary, missing source, invalid JSON,
  timeout, or ingest that did not finish).

On exit code 2 the harness still writes a failure report when possible.

## What it covers

### Functional (`F`)

| Area | Check |
|---|---|
| ingest | `shard_import` or `shard_attach` exits 0 |
| ingest | completion line is parseable; import skips are reported |
| collection | catalog exists after ingest |
| shard count | ingest output and `shard_bench` stats agree with the expected count |
| row count | ingest/manifest, `shard_bench` stats, and `count({})` agree |
| expected count | optional `--expected-docs` compared with every available source |
| point reads | `shard_bench` asserts every sampled `_id` resolves; nonzero exit fails |
| stability | row/shard counts and point sample sizes are stable across runs |
| phase0 | every import/reencode/compact record exits 0 |
| inputs | malformed phase0 JSON and duplicate labels are surfaced |

### Performance (`P`)

| Metric | Class | Source |
|---|---|---|
| `point_p50_ms`, `point_p95_ms` | targeted | 2,000 point reads by `_id` |
| `count_ms` | scatter | `count({})` across all shards |
| `find_limit_ms` | scatter | `find({}, limit=sample)` |
| `find_filter_sort_ms` | scatter | status filter + `ts` sort + limit 100 |
| ingest wall time | scatter | `measure_run.py` wrapper around import/attach |
| phase0 import/reencode/compact | scatter | sum/median wall time from JSON |

For each benchmark metric the report stores the median, all samples, the
baseline value/ratio/limit, and pass/fail. Storage counters from the `stats`
line are reported for trend tracking but are not gated.

## What it does **not** cover

These require the Rust integration suite or a daemon-level end-to-end test; the
P0 subset is implemented in [P0 contract tests](#p0-contract-tests-rust-and-daemon):

- duplicate `_id` rejection and exact same-shard routing;
- cross-shard update/delete rejection (`CrossShardTransactionUnsupported`);
- restart during catalog publish, catalog rollback, and import resume;
- update/delete/findAndModify correctness and mutation latency;
- cursor pagination, `skip`, sorted-result correctness, and global TopK merge;
- aggregate merge correctness and non-mergeable-plan errors;
- text/fuzzy/vector index TopK merge and score normalization;
- graph traversal, `$lookup`, history, TTL, events;
- backup/restore, PITR, replication, failover, and rebalancing;
- memory-budget enforcement and OOM behavior under compaction;
- 10x10M / 100M scale unless the data or phase0 JSON already exists;
- disk-growth and per-shard compaction cost (only phase0 JSON is summarized);
- a clean-room build/test check — by design, the harness never runs cargo.

Correctness of shard routing is only indirectly exercised through point reads
and count consistency. A point read that silently routes to the wrong shard but
happens to find the document is not detected by this harness.

## P0 contract tests (Rust and daemon)

The Python gate above is deliberately non-invasive. The P0 correctness cases
live in the normal Rust test suites and are run separately after a build. The
harness never invokes these commands.

| Area | Test | File |
|---|---|---|
| global `skip` + `limit` (sorted and unsorted) | `sharded_skip_and_limit_are_applied_globally` | `nonodb-core/tests/shard.rs` |
| per-shard candidate limit, merge cap, exhausted offset | `sharded_limit_is_capped_after_the_merge` | `nonodb-core/tests/shard.rs` |
| `find_stream` `skip` + `limit`, sorted fallback | `sharded_find_stream_honours_skip_and_limit` | `nonodb-core/tests/shard.rs` |
| empty shards, delete-to-empty, reopen | `sharded_empty_shards_do_not_break_scans_or_reopen` | `nonodb-core/tests/shard.rs` |
| catalog reopen from a nested root after seal | `sharded_catalog_reopens_from_a_nested_root_after_seal` | `nonodb-core/tests/shard.rs` |
| missing/corrupt catalog, missing shard directory, duplicate create | `sharded_open_reports_missing_corrupt_and_incomplete_catalogs` | `nonodb-core/tests/shard.rs` |
| `Error::CrossShard` / `Error::ResourceExhausted` API mapping | `core_sharding_errors_map_to_stable_api_codes` | `nonodb-daemon/src/protocol.rs` |
| `unsupported_operation` envelope | `unsupported_operation_keeps_a_typed_code_and_message` | `nonodb-daemon/src/protocol.rs` |
| `unsupported_operation.details` shape | `unsupported_operation_details_wire_contract` (ignored until P0-0 adds `ApiError.details`) | `nonodb-daemon/src/protocol.rs` |
| additive `list_collections` metadata fixture | `list_collections_metadata_contract_is_additive` | `nonodb-daemon/src/protocol.rs` |
| daemon E2E: create sharded, list metadata, `cross_shard`, `unsupported_operation` | `scripts/sharding_daemon_test.py` | `scripts/` |

The Rust cases encode the P0 contract. On a tree that has not merged the P0
sharding fixes, the `skip`/`limit` cases fail the old per-shard `skip`
behaviour, and the API mapping test fails while `CrossShard` and
`ResourceExhausted` have no `From<Error>` arms. The `details` test is ignored
until `ApiError` grows that optional field. The Python daemon test fails until
`create_collection.sharded`, the list metadata, and typed sharded errors land;
it never imports benchmark data.

### Commands after a build

```bash
# All core sharding tests (including the new P0 cases).
cargo test -p nonodb-core --test shard -- --nocapture

# Only the skip / per-shard-limit / stream cases.
cargo test -p nonodb-core --test shard sharded_skip_and_limit -- --nocapture
cargo test -p nonodb-core --test shard sharded_limit_is_capped -- --nocapture
cargo test -p nonodb-core --test shard sharded_find_stream -- --nocapture
cargo test -p nonodb-core --test shard sharded_empty_shards -- --nocapture
cargo test -p nonodb-core --test shard sharded_catalog_reopens -- --nocapture
cargo test -p nonodb-core --test shard sharded_open_reports -- --nocapture

# Protocol unit tests (error mapping, unsupported_operation, list metadata).
cargo test -p nonodb-daemon --lib protocol::tests -- --nocapture
cargo test -p nonodb-daemon --lib protocol::tests::core_sharding_errors_map_to_stable_api_codes
cargo test -p nonodb-daemon --lib protocol::tests::list_collections_metadata_contract_is_additive

# Optional P0-0 details test once ApiError.details exists.
cargo test -p nonodb-daemon --lib protocol::tests::unsupported_operation_details_wire_contract -- --ignored --nocapture

# Daemon E2E contract (starts a temporary daemon; no import/benchmark data).
cargo build -p nonodb-daemon
python3 scripts/sharding_daemon_test.py
```

Use `NONODB_DAEMON=/path/to/nonodb-daemon` for the Python test when testing a
release or prebuilt binary. Add `--no-default-features` or other workspace
build flags consistently with the rest of the test suite.

## Adding another operation

1. Make the benchmark binary print one stable line, for example:

   ```text
   update_by_id rows=100 p50=0.42ms p95=0.91ms
   ```

   Keep the format single-line and machine-parseable, matching the style of
   `shard_bench`.
2. Add a regex next to `STATS_RE`/`COUNT_RE` in
   `scripts/shard_parity_gate.py`.
3. Parse the line in `parse_bench_output()` and add the numeric values in
   `bench_metrics()`.
4. If the value is a latency that should be gated, add it to `BENCH_GATED` with
   class `targeted` or `scatter`. Row counts and storage counters should stay
   ungated.
5. Add functional assertions in `run_benchmark()` or
   `evaluate_functional_checks()` if the new line has invariants (for example
   `rows` must equal `point_n`).
6. Add a matching key to the baseline JSON and document the operation here. Use
   a previous gate report as the new baseline.
7. For a new phase0 category, extend `PHASE0_CATEGORIES` and
   `classify_phase0_label()`; baseline keys use
   `phase0.<category>.total_wall_seconds`.

Adding an entirely different benchmark binary requires a new runner similar to
`run_benchmark()` and a separate metric section in `build_report()` and
`write_markdown()`; keep one binary/format per section so parsing failures stay
easy to diagnose.

## Artifacts

The JSON report uses schema `nono.shard_parity_gate.v1` and contains:

- resolved config, environment, and thresholds;
- ingest command/exit/wall/RSS/parsed counts;
- every benchmark run and aggregated metric samples/medians;
- phase0 sources, records, and per-category statistics;
- baseline comparisons;
- all pass/warn/fail checks plus top-level failures/warnings/status.

The Markdown report mirrors the same data in tables and adds an explicit
coverage note. Command stdout/stderr and the exact environment overrides are
stored in `WORK/logs/*.log`, one file per child process.

## Related material

- `docs/columnar-sharding-plan.md` — architecture, phases, and acceptance matrix.
- `scripts/shard_phase0.py` — phase0 import/compact runner.
- `scripts/measure_run.py` — wall/CPU/RSS wrapper used for ingest.
- `scripts/parity_gate.py` — the older columnar-vs-standard parity gate.
