# `adinteligence` raw-row threshold proof — rc.9 final re-run (2027-01-01 backup)

Final-code re-run of `/home/docker/nono-release/.pi/adinteligence-proof-2027-01-01.md`
on a fresh extraction of the untouched backup
`/home/docker/nono-fork-rob/adinteligence-nonodb-backup-2027-01-01.tar.gz`.

## Provenance

- Final commit: `494538e6f6cd9ae0fbd2b48d8e63200456c5510a`
  (`docs(columnar): document raw-row migration runbook and compaction memory guard`,
  parent `b9ab18d`, version string `0.39.0-rc.8` until the rc.9 version bump).
- Release binaries built from that HEAD with:
  `PATH=/root/.cargo/bin:$PATH cargo build --release --locked -p nonodb-daemon -p nonodb-cli`
  (`target/release/nonodb-daemon` and `target/release/nonodb-cli`, both rebuilt
  2027-01-01 21:20–21:21 UTC; daemon listens as version `0.39.0-rc.8`).
- Fresh copy: `/tmp/rc9-proof-final-2027-01-01/root/adinteligence`
  (extracted from the tar; original tar untouched and not modified).
- Settings: `NONODB_MAP_SIZE=4GiB`, `NONODB_MEMORY_LIMIT_BYTES=1369020936`
  (production-equivalent 85% of 1.5 GiB; hard guard ~1,232,118,742 B),
  `NONODB_DATA=/tmp/rc9-proof-final-2027-01-01/root`,
  `NONODB_SOCK=/tmp/rc9-proof-final-2027-01-01/n.sock`.
- Commands used for migration/verification:
  - `set_collection_columnar` with `settings: {"raw_row_threshold_bytes": 0}`
    over `/adinteligence/v1/exec` (HTTP 200).
  - `compact_collection` for `openailogs` (HTTP 200).
  - Offline `nonodb-cli compact <data-dir> --db adinteligence --force` after
    stopping the daemon.
  - `nonodb-cli seg verify <data-dir>/adinteligence openailogs`.
  - Full baseline/after metrics and scans with a copy of the prior
    `measure.py` methodology (paginated unsorted `find`, 200/page; per-document
    canonical JSON SHA-256, aggregate order-independent SHA-256, status counts,
    filtered counts, point reads 15 large + 15 small IDs x 2 rounds, map stats).

## Baseline (`openailogs` before migration)

- rows 25,940; buckets 1; sealed_buckets 1; open_buckets 0
- data_bytes 860,171,631; open_bytes 853,461,369
- raw_bytes 853,461,369; raw_rows 10,230
- sealed_bytes 6,710,262; id_bytes 1,170,428; id_entries 41,801
- settings: storage segment, compression balanced, raw_row_threshold_bytes 32768
- `database_stats`: openailogs data_bytes 879,513,600; index_bytes 21,000,192
  (7 indexes); logical_bytes 861,342,059; physical_bytes 900,513,792;
  records 25,940
- `pipelineruns`: records 432,009; data_bytes 69,095,424; index_bytes 250,712,064
  (5 indexes); physical_bytes 319,807,488
- map: used_bytes 1,266,769,920 / map_size 4 GiB (4,294,967,296); total_records
  497,924
- full scan: documents 25,940; total document JSON 929,621,901 B; aggregate
  SHA-256 `3103a04c3e4649f4bf03de03d33ff85eba82b1ae0f513ac6d92d58766d77510d`;
  status counts success 25,856 / error 84; scan wall 211.20 s
- point reads: large p50 2.369 ms / p95 3.560 ms; small p50 1.130 ms / p95 2.493 ms
- filtered count `{"status":"success"}`: 25,856
- initial extracted files: `data.mdb` 1,266,683,904 B; `seg/` 50,111,163 B
  (43 files); `search/` 659,164 B (4 files)

## Migration: threshold 0 + online compaction

1. `set_collection_columnar openailogs` with `raw_row_threshold_bytes: 0` (other
   settings preserved) — HTTP 200. Pre-compaction stats still showed
   raw_bytes 853,461,369 / raw_rows 10,230 / rows 25,940.
2. Online `compact_collection openailogs` — HTTP 200, rows 25,940,
   wall 30.143 s.
3. Memory sampler during compaction (100 ms, 301 samples on daemon PID):
   - peak `RssAnon` **185,912 kB (~181.6 MiB)**
   - peak `VmRSS` 1,072,708 kB (~1.023 GiB)
   - peak `RssFile` 886,796 kB
   - no `resource_exhausted`, no ERROR/panic in daemon log; all 396 HTTP
     requests across both daemon sessions returned HTTP 200.
4. Immediately after online compaction:
   - `data.mdb` 1,327,345,664 B (LMDB COW growth)
   - `seg/` 283,631,318 B (51 files: original 43 + 8 new compact files)
   - openailogs stats: buckets 8; sealed_buckets 8; open_buckets 0;
     raw_bytes 0; raw_rows 0; rows 25,940; data_bytes/sealed_bytes 233,393,945;
     open_bytes 0; id_bytes 1,919,560; id_entries 51,880
   - openailogs `database_stats`: data_bytes 27,541,504; index_bytes 21,000,192;
     id_bytes 1,919,560; logical_bytes 235,313,505; physical_bytes 48,541,696;
     records 25,940

## Offline compact / GC (daemon stopped)

`nonodb-cli compact <work>/root --db adinteligence --force`:

- `data.mdb`: 1,327,345,664 -> **414,449,664 B** (1,265.86 MB -> 395.25 MB)
- `seg/`: 283,631,318 B (51 files) -> **276,756,166 B (49 files)**; retired
  segment files reclaimed immediately
- `search/`: 659,164 B (4 files), unchanged
- `nonodb-cli seg verify <work>/root/adinteligence openailogs`:
  `segments verified: 1948 buckets` (exit 0)

## Post-migration verification (daemon restarted)

- openailogs stats unchanged: rows 25,940; buckets 8; raw_rows 0; raw_bytes 0;
  sealed_bytes 233,393,945; settings raw_row_threshold_bytes 0
- counts: openailogs 25,940; pipelineruns 432,009
- full content scan: 25,940 docs; total JSON bytes 929,621,901; aggregate
  SHA-256 identical
  `3103a04c3e4649f4bf03de03d33ff85eba82b1ae0f513ac6d92d58766d77510d`;
  per-ID diff: missing 0, extra 0, changed 0, identical True
- status counts identical: success 25,856 / error 84
- filtered count `{"status":"success"}`: 25,856 before and after
- point reads after: large p50 3.060 ms / p95 8.046 ms; small p50 1.136 ms /
  p95 2.951 ms
- post-restart `database_stats` openailogs: data_bytes 27,541,504;
  index_bytes 21,000,192; logical_bytes 235,313,505; physical_bytes 48,541,696;
  raw_bytes 0; raw_rows 0; records 25,940
- map: used_bytes 414,449,664 / 4 GiB
- post-restart files: `data.mdb` 414,449,664 B; `seg/` 276,756,166 B (49 files);
  `search/` 659,164 B (4 files)

## Storage result

| Metric | Before | After |
|---|---:|---:|
| `data.mdb` | 1,266,683,904 B (~1,208 MiB extracted) | 414,449,664 B (~395 MiB) |
| `seg/` | 50,111,163 B (~48 MiB, 43 files) | 276,756,166 B (~264 MiB, 49 files) |
| `data.mdb` + `seg/` | 1,316,795,067 B (~1,256 MiB) | 691,205,830 B (~659 MiB) |
| openailogs raw bytes | 853,461,369 | 0 |
| openailogs raw rows | 10,230 | 0 |
| openailogs sealed bytes | 6,710,262 | 233,393,945 |
| openailogs packed payload | 860,171,631 B data | 233,393,945 B sealed |

- `data.mdb` + `seg/` saved 625,589,237 B (~597 MiB, ~47.5%).
- `openailogs` payload moved from 853,461,369 B raw rows to 233,393,945 B
  balanced-zstd sealed segments (~3.66x smaller payload; 853 MB -> 233 MB).
- `pipelineruns` (432,009 docs) was not modified; its doc count is unchanged.
  Its `id_bytes`/logical stats changed after the writable stats-cache upgrade
  (24,210,552 -> 31,968,666 id_bytes; logical 54,939,396 -> 62,588,493), same as
  the prior proof, with records unchanged.

## Important discrepancy vs the rc.7 proof

The prior `adinteligence-proof-2027-01-01.md` recorded online-compaction peak
`RssAnon` 1,204,176 kB (~1.175 GiB) on binary `b42a160` (pre-rc.8). Re-running
the same methodology on final HEAD measured **185,912 kB (~181.6 MiB)**
`RssAnon` (301 samples, 100 ms interval), about 1.0 GiB lower, while wall time
(30.14 s), resulting stats/sizes, and content parity are the same. The final
HEAD includes the rc.8 allocator-trim watchdog work (`0248a89`, `10dd068`,
`ada4f03`), which returns freed glibc arena pages during the run; the rc.7
binary lacked it and retained ~1 GiB of anonymous arena RSS (probably from the
preceding full scan) that inflated the peak. The docs runbook currently cites
the rc.7 1.175 GiB figure; the measured final-code peak is far below the hard
guard on this 25,940-doc collection. Recommendation should still favor offline
compaction for large production migrations, but the orchestrator should decide
whether to update the runbook wording/numbers with this final measurement.

## Notes / caveats

- `find` with `sort [["_id",1]]` on the root collection is intentionally not
  used here; the parity scan used unsorted paginated `find` plus per-ID hashes,
  matching the prior proof.
- Test files under `/tmp/rc9-proof-final-2027-01-01` were temporary and have
  been removed after this report. Shared `/tmp/adinteligence-eval` and the
  original backup were not modified.
- Test was not run inside a cgroup-limited Docker container (host process
  limits only); production container memory limits should still be considered
  before online compaction of larger collections.

## Release-prep note (rc.9)

Proof binary HEAD `494538e6f6cd9ae0fbd2b48d8e63200456c5510a` is code-identical to
current RC9 release except docs/version metadata. Subsequent commits before the
rc.9 release-prep commit (`0d46b1b` docs migration guidance, `b497f2e` merge of
rc.8 publication docs) change only documentation files; the rc.9 release-prep
commit changes only versions (`0.39.0-rc.9`/`0.39.0rc9`), `CHANGELOG.md`, and
`.pi/` release notes/gates/proof records. No Rust or client source changed
after `494538e`, verified with `git diff 494538e..HEAD` limited to non-doc files
returning empty before the version bump.
