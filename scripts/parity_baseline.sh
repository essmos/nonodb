#!/usr/bin/env bash
# Reproducible standard-vs-columnar parity baseline.
#
# Default run: operational matrix + large-document matrix.
# Heavy runs are opt-in:
#   PARITY_RUN_1M=1      three 1M API-matrix runs per profile
#   PARITY_RUN_MUTATION=1 mutation matrix on 1M copies
#   PARITY_RUN_100M=1    selected 100M spot checks
#
# Existing 1M source stores:
#   data/api-std-1m               standard
#   data/test-normal-col-1m       columnar source for a fresh copy
set -euo pipefail
cd "$(dirname "$0")/.."
OUT="${PARITY_OUT:-docs/parity-baseline}"
mkdir -p "$OUT"
export NONODB_MAP_SIZE="${NONODB_MAP_SIZE:-4294967296}"
export PARITY_OPS_DOCS="${PARITY_OPS_DOCS:-5000}"
export LARGE_JSON_DOCS="${LARGE_JSON_DOCS:-24}"

echo "== build =="
CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-1}" cargo build --release -p nonodb-core \
  --example api_matrix_bench --example mutation_matrix --example large_json_bench \
  --example parity_ops_bench --example api_100m_spot

echo "== large JSON matrix =="
for spec in "1 24" "64 24" "256 24" "900 16"; do
  set -- $spec
  LARGE_JSON_DOCS="$2" LARGE_JSON_TEXT_KB="$1" \
    ./target/release/examples/large_json_bench > "$OUT/large-${1}kb.md"
done

echo "== operational matrix =="
./target/release/examples/parity_ops_bench > "$OUT/ops.tsv"

if [[ "${PARITY_RUN_1M:-0}" == "1" ]]; then
  echo "== 1M API matrix (3 runs/profile) =="
  mkdir -p "$OUT/api-1m"
  for run in 1 2 3; do
    API_PROFILE=standard \
      ./target/release/examples/api_matrix_bench data/api-std-1m data/test-normal-col-1m docs \
      "$OUT/api-1m/std$run"
    rm -rf data/api-col-1m
    cp -a --reflink=never data/test-normal-col-1m data/api-col-1m
    API_PROFILE=columnar \
      ./target/release/examples/api_matrix_bench data/api-std-1m data/api-col-1m docs \
      "$OUT/api-1m/col$run"
  done
  python3 - "$OUT/api-1m" <<'PY'
import csv, statistics, sys
from pathlib import Path
root = Path(sys.argv[1])
def load(path):
    with open(path) as f:
        return {r['key']: float(r['ms']) for r in csv.DictReader(f, delimiter='\t') if r.get('key') != 'key'}
std = [load(root / f'std{i}.tsv') for i in (1, 2, 3)]
col = [load(root / f'col{i}.tsv') for i in (1, 2, 3)]
keys = sorted(set.intersection(*(set(x) for x in std + col)))
with open(root / 'summary.tsv', 'w') as f:
    f.write('key\tstandard_ms\tcolumnar_ms\tratio\n')
    for key in keys:
        s = statistics.median([x[key] for x in std])
        c = statistics.median([x[key] for x in col])
        f.write(f'{key}\t{s:.6f}\t{c:.6f}\t{(c / s if s else float("nan")):.6f}\n')
PY
fi

if [[ "${PARITY_RUN_MUTATION:-0}" == "1" ]]; then
  echo "== mutation matrix =="
  rm -rf data/.mutation-matrix
  ./target/release/examples/mutation_matrix data/api-std-1m data/test-normal-col-1m \
    data/.mutation-matrix > "$OUT/mutation-1m.txt"
fi

if [[ "${PARITY_RUN_100M:-0}" == "1" ]]; then
  echo "== 100M spot =="
  export NONODB_MAP_SIZE=68719476736
  for op in find_filter find_limit_100 count_status find_one_warm aggregate_limit_warm \
            find_skip_100 lookup_id_100 aggregate_group_10k; do
    SPOT_OP="$op" ./target/release/examples/api_100m_spot \
      data/vac-std-100m data/final-col-100m docs > "$OUT/100m-${op}.txt"
  done
  for op in index_query index_backfill; do
    SPOT_OP="$op" ./target/release/examples/api_100m_spot \
      data/write-std-clean data/write-col-clean docs > "$OUT/100m-${op}.txt"
  done
fi

echo "baseline written to $OUT"
