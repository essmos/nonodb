# T35b audit response

## Corrected document accounting

The visible fixture has **100,000,045** documents. The filtered sidecar matches
**100,000,000** and excludes **45** visible documents without `status`:
100,000,000 + 45 = 100,000,045.

The unfiltered reference sidecar is not a partition of the visible fixture: it
contains **1,005 stale null-status rows** (deleted/overlay residue), giving
100,001,050 total and 1,050 nulls. Parity therefore applies to the four
non-null groups only, where the filtered and unfiltered sidecars agree exactly.

The older `t35-filtered-group-projection.json` is superseded. Its smaller
two-accumulator sidecar predates five overlay status/amount updates; its
335,871 ms build and 524 ms read are not the 13-accumulator measurement.

## Sidecar metadata

- hash `b0862cd99c3f992e`, 10 files, 36,884,024 bytes per shard
- filter `{"status":{"$exists":true}}`
- group spec and query are recorded in `t35-accumulator-matrix.json`
- build 1,368,000 ms once; read 7,402.159 ms
- daemon sha256 `e7f71d90b02a935c4771e0ab1639459f840c8c1e9fce5295f9ad9cea320b1ef4`
- read-only reproduction script: `scripts/coverage/measure_t35b_read.py`
- sidecar parser used to inspect first/last ids:
  `nonodb-core/examples/t35b_inspect_sidecar.rs`

## Confirmed defect: `$first` / `$last`

The auditor was right. The typed partial used `columns[0]`, which is the group
key (`$status`), as the ordering id. The parsed sidecar shows
`first_id = last_id = "closed" / "paid" / "new" / "shipped"` — the group key —
not document `_id`. The 100M first/last values are therefore bucket-order
values, not min/max `_id` values. They are marked **FAIL**, not PASS.

A valid 100M first/last measurement needs the document `_id` added to the
sidecar projection and the sidecar rebuilt (or a fresh 100M scan). The goal
forbids both a rebuild and a 100M re-run, so completion cannot be requested.
The remaining twelve accumulator rows are unaffected by this defect.
