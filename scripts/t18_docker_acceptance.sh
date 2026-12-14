#!/usr/bin/env bash
# T18/T27 acceptance lab: pinned MongoDB reference + NonoDB Mongo wire + a
# containerised openCypher TCK runner, on an isolated Docker network.
#
#   scripts/t18_docker_acceptance.sh            # full run, tears down the lab
#   KEEP=1 scripts/t18_docker_acceptance.sh     # leave the lab running
#
# Artifacts land in data/t18/. Requires: docker compose, a release daemon
# binary at target/release/nonodb-daemon, and host PyMongo for the driver and
# migration smokes (`pip install pymongo`).
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="$ROOT/data/t18"
COMPOSE=(docker compose -f "$ROOT/data/t18/docker-compose.yml")
SOCK="$OUT/run/nonodb.sock"
MONGO_URL='mongodb://127.0.0.1:37017/?directConnection=true'
SOURCE_URL='mongodb://127.0.0.1:37018/?directConnection=true'
STATUS=0

step() { printf '\n=== %s ===\n' "$*"; }
record() {
  local code=$?
  if [ "$code" -ne 0 ]; then
    STATUS=1
    printf 'STEP FAILED (exit %s)\n' "$code"
  fi
}

mkdir -p "$OUT/rundata" "$OUT/run"
cd "$ROOT"

if [ ! -x target/release/nonodb-daemon ]; then
  echo "missing target/release/nonodb-daemon; build it first (see data/t18/t18-acceptance.md)" >&2
  exit 2
fi

step "lab up (pinned mongo:7.0.14 + nonodb + isolated network nonodb-t18)"
"${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
"${COMPOSE[@]}" up -d mongod nonodb || exit 1

wait_health() {
  local service=$1 container
  container=$("${COMPOSE[@]}" ps -q "$service")
  for _ in $(seq 1 60); do
    if [ "$(docker inspect -f '{{.State.Health.Status}}' "$container" 2>/dev/null)" = "healthy" ]; then
      echo "$service healthy ($container)"
      return 0
    fi
    sleep 1
  done
  echo "$service did not become healthy" >&2
  "${COMPOSE[@]}" logs "$service" >&2 || true
  return 1
}
wait_health mongod || STATUS=1
wait_health nonodb || STATUS=1
if [ "$STATUS" -ne 0 ]; then
  "${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  exit 1
fi

step "TCK baseline (single store, containerised runner)"
"${COMPOSE[@]}" run --rm -T tck --tck-dir /tck --output /out/tck-single.json 2>&1 | tee "$OUT/tck-single.log"
record

step "TCK sharded (10 shards, same containerised runner)"
"${COMPOSE[@]}" run --rm -T tck --tck-dir /tck --shards 10 --output /out/tck-sharded-10.json 2>&1 \
  | tee "$OUT/tck-sharded-10.log"
tck_sharded_code=${PIPESTATUS[0]}
TCK_NOT_RUN=""
if [ ! -s "$OUT/tck-sharded-10.json" ]; then
  # Sharded graphs are part of the product (merged per-shard graph view), so a
  # missing sharded report is a failed run, not a blocked one. Record the exact
  # reason from the runner log and the probe evidence.
  TCK_NOT_RUN="the pinned TCK fixture binds nodes -> edges with set_graph; sharded collections are served by the merged per-shard graph view, so this leg must produce a report. The runner exited $tck_sharded_code without writing data/t18/tck-sharded-10.json; see data/t18/tck-sharded-10.log and data/t18/sharded-cypher.json."
  echo "TCK sharded: FAILED to produce a report (exit $tck_sharded_code) - see data/t18/sharded-cypher.json"
  echo "$TCK_NOT_RUN" > "$OUT/tck-sharded-not-run.txt"
  STATUS=1
fi

step "sharded Cypher probe (documents the blocked TCK binding)"
NONODB_SOCK="$SOCK" python3 scripts/t18_sharded_cypher_probe.py \
  --socket "$SOCK" --out "$OUT/sharded-cypher.json" 2>&1 | tee "$OUT/sharded-cypher.log"
record

step "TCK compare (single vs sharded, pinned baseline untouched)"
if [ -s "$OUT/tck-sharded-10.json" ]; then
  python3 scripts/t18_tck_compare.py \
    --single "$OUT/tck-single.json" \
    --sharded "$OUT/tck-sharded-10.json" \
    --baseline docs/tck-baseline.json \
    --out "$OUT/tck-compare.json" 2>&1 | tee "$OUT/tck-compare.log"
else
  python3 scripts/t18_tck_compare.py \
    --single "$OUT/tck-single.json" \
    --not-run "$TCK_NOT_RUN" \
    --baseline docs/tck-baseline.json \
    --out "$OUT/tck-compare.json" 2>&1 | tee "$OUT/tck-compare.log"
fi
record

step "PyMongo driver smoke on a real 10-shard collection"
NONODB_SOCK="$SOCK" NONODB_MONGO_URL="$MONGO_URL" \
  python3 scripts/t18_mongo_sharded_smoke.py --socket "$SOCK" --out "$OUT/mongo-sharded.json" 2>&1 \
  | tee "$OUT/mongo-sharded.log"
record

step "real mongosh smoke (mongo:7.0.14 image, isolated network)"
COLL=$(NONODB_SOCK="$SOCK" python3 scripts/t18_mongosh_setup.py \
  --socket "$SOCK" --state "$OUT/mongosh-state.json")
if [ -z "${COLL:-}" ]; then
  echo "mongosh fixture setup failed" | tee "$OUT/mongosh.log"
  STATUS=1
else
  "${COMPOSE[@]}" run --rm -T -e SHARDED_COLL="$COLL" -e SHARDS=10 mongosh \
    "mongodb://nonodb:27017/t18wire?directConnection=true" --quiet --file /src/scripts/t18_mongosh_smoke.js 2>&1 \
    | tee "$OUT/mongosh.log"
  record
fi

step "restart nonodb with a fresh data root (globally unique sharded names)"
"${COMPOSE[@]}" stop nonodb >/dev/null 2>&1 || true
rm -rf "$OUT/rundata"
"${COMPOSE[@]}" up -d nonodb >/dev/null 2>&1 || exit 1
wait_health nonodb || { echo "nonodb unhealthy after restart" >&2; exit 1; }

step "live MongoDB -> NonoDB migration into a 10-shard target"
NONODB_SOCK="$SOCK" T18_MONGO_SOURCE="$SOURCE_URL" \
  python3 scripts/t18_migration_smoke.py --socket "$SOCK" --mongo-uri "$SOURCE_URL" \
  --out "$OUT/migration.json" 2>&1 | tee "$OUT/migration.log"
record

step "summary"
python3 - "$OUT" <<'PY' | tee "$OUT/t18-summary.txt"
import json, sys
from pathlib import Path
out = Path(sys.argv[1])
def read(name):
    path = out / name
    return json.loads(path.read_text()) if path.is_file() else None
compare = read("tck-compare.json")
mongo = read("mongo-sharded.json")
migration = read("migration.json")
if compare:
    sharded = compare["sharded"]
    if sharded.get("status") == "NOT_RUN":
        print(f"TCK single={compare['single']['counts']} sharded=NOT_RUN "
              f"baseline_matches={compare['baseline_matches_single']}")
    else:
        print(f"TCK single={compare['single']['counts']} sharded={sharded['counts']} "
              f"new_fails={compare['new_fail_count']} baseline_matches={compare['baseline_matches_single']}")
if mongo:
    print(f"mongosh/PyMongo wire: {mongo['counts']}")
if migration:
    print(f"migration: {migration['counts']}")
PY

if [ "${KEEP:-0}" = "1" ]; then
  echo "KEEP=1: lab left running (docker compose -f data/t18/docker-compose.yml down -v)"
else
  step "lab down"
  "${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
fi

exit "$STATUS"
