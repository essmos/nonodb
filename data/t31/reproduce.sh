#!/usr/bin/env bash
# T31 Prometheus + Alertmanager firing drill - command log used on 2026-12-13.
# Run from the repo root. Not idempotent: it recreates data/t31/fixture.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)   # repo root when stored in data/t31/
cd "$ROOT"

D=data/t31
rm -rf "$D/fixture" "$D/prometheus/data" "$D/alertmanager/data" "$D/artifacts"
mkdir -p "$D"/{fixture,rules,prometheus/data,alertmanager/data,artifacts,artifacts/queries}

# --- auth + token (local secrets, gitignored) ------------------------------
export NONODB_AUTH_FILE="$PWD/$D/auth.json"
./target/release/nonodb-cli auth init
./target/release/nonodb-cli auth token create admin | tail -1 > "$D/prometheus-token"
chmod 644 "$D/prometheus-token"   # the Prometheus container runs as nobody

# --- rule copy + drill copy (only `for:` rewritten) ------------------------
cp deploy/prometheus-alerts.yml "$D/rules/prometheus-alerts.yml"
python3 - <<'PY'
import json, re
from pathlib import Path
src = Path('deploy/prometheus-alerts.yml').read_text()
Path('data/t31/rules/prometheus-alerts-drill.yml').write_text(
    re.sub(r'^(\s*for:\s*)(.+)$', r'\g<1>5s', src, flags=re.M))
alerts = re.findall(r'-\s+alert:\s*(\S+)[\s\S]*?for:\s*(\S+)', src)
Path('data/t31/rules/for-overrides.json').write_text(json.dumps(
    {n: {"original_for": f, "drill_for": "5s"} for n, f in alerts}, indent=2) + "\n")
PY
(cd "$D/rules" && diff -u prometheus-alerts.yml prometheus-alerts-drill.yml > rules.diff || true)

# --- daemon on TCP + socket, with the write-readiness failpoint ------------
NONODB_DATA="$PWD/$D/fixture" NONODB_SOCK="$PWD/$D/nonodb.sock" \
NONODB_TCP=0.0.0.0:17878 NONODB_AUTH_FILE="$PWD/$D/auth.json" \
NONODB_MAINTENANCE_INTERVAL_MS=60000 NONODB_SHARD_PROBE_FAIL_WRITE=writedocs:9 \
NONODB_ALLOW_SUFFIX_SHARD_KEY=1 RUST_LOG=info \
  ./target/debug/nonodb-daemon > "$D/daemon.log" 2>&1 &
sleep 3

# --- fixtures --------------------------------------------------------------
python3 - <<'PY'
import sys
sys.path.insert(0, 'client')
from nonodb import NonoDB
def fnv(s):
    h = 0xcbf29ce484222325
    for b in s.encode():
        h ^= b; h = (h * 0x100000001b3) & 0xFFFFFFFFFFFFFFFF
    return h
db = NonoDB('/home/docker/nono-ts-general/data/t31/nonodb.sock')
db.create_sharded_collection("docs", shards=10, map_size=32*1024*1024)
for coll, prefix, kw in [
    ("epochdocs", "t31-epoch", dict(shards=10, map_size=32*1024*1024)),
    ("writedocs", "t31-write", dict(shards=10, map_size=32*1024*1024)),
    ("skewdocs", "t31-skew", dict(shards=10, shard_key="suffix", map_size=32*1024*1024)),
    ("mapfull", "t31-map", dict(shards=2, map_size=8*1024*1024)),
]:
    db.create_sharded_collection(coll, **kw)
for coll, prefix in [("docs", "t31-doc"), ("epochdocs", "t31-epoch"), ("writedocs", "t31-write")]:
    ids, i = {}, 0
    while len(ids) < 10 and i < 100000:
        cid = f"{prefix}-{i:05d}"; ids.setdefault(fnv(cid) % 10, cid); i += 1
    db.collection(coll).insert_many([{"_id": ids[s], "shard": s, "payload": "x"*32} for s in sorted(ids)])
db.collection("skewdocs").insert_many(
    [{"_id": f"t31-skew-{i:04d}-s0", "n": i} for i in range(100)] +
    [{"_id": f"t31-skew-one-s{s}", "n": s} for s in range(1, 10)])
# mapfull: 4 KiB rows until map_used_ratio > 0.87 on each of 2 shards
coll, n, payload = db.collection("mapfull"), 0, "z"*4096
while n < 1800:
    coll.insert_many([{"_id": f"t31-map-{n+i:06d}", "p": payload} for i in range(20)]); n += 20
db.close()
PY

# --- Prometheus + Alertmanager on an isolated network ----------------------
cat > "$D/prometheus/prometheus.yml" <<'YML'
global:
  scrape_interval: 2s
  evaluation_interval: 2s
rule_files:
  - /rules/prometheus-alerts-drill.yml
scrape_configs:
  - job_name: nonodb
    metrics_path: /metrics/prometheus
    scheme: http
    authorization:
      type: Bearer
      credentials_file: /etc/nonodb/prometheus-token
    static_configs:
      - targets: ["172.19.0.1:17878"]
        labels: {instance: nonodb}
alerting:
  alertmanagers:
    - static_configs:
        - targets: ["t31-alertmanager:9093"]
YML
cat > "$D/alertmanager/alertmanager.yml" <<'YML'
global: {resolve_timeout: 5s}
route:
  receiver: t31-webhook
  group_by: ["alertname"]
  group_wait: 2s
  group_interval: 5s
  repeat_interval: 30s
receivers:
  - name: t31-webhook
    webhook_configs:
      - url: http://t31-webhook:8099/alerts
        send_resolved: true
YML
chmod -R 777 "$D"/{prometheus/data,alertmanager/data,artifacts}
docker network create --subnet 172.19.0.0/16 t31-drill
docker run -d --name t31-webhook --network t31-drill --network-alias t31-webhook \
  -v "$PWD/$D/webhook_receiver.py:/app/webhook_receiver.py:ro" -v "$PWD/$D/artifacts:/out" \
  python:3.13-slim-trixie python /app/webhook_receiver.py
docker run -d --name t31-alertmanager --network t31-drill --network-alias t31-alertmanager \
  -p 127.0.0.1:19093:9093 -v "$PWD/$D/alertmanager/alertmanager.yml:/etc/alertmanager/alertmanager.yml:ro" \
  -v "$PWD/$D/alertmanager/data:/alertmanager" prom/alertmanager:v0.27.0 \
  --config.file=/etc/alertmanager/alertmanager.yml --storage.path=/alertmanager
docker run -d --name t31-prometheus --network t31-drill --network-alias t31-prometheus \
  --add-host host.docker.internal:host-gateway -p 127.0.0.1:19090:9090 \
  -v "$PWD/$D/prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro" \
  -v "$PWD/$D/rules:/rules:ro" -v "$PWD/$D/prometheus-token:/etc/nonodb/prometheus-token:ro" \
  -v "$PWD/$D/prometheus/data:/prometheus" prom/prometheus:v2.55.1 \
  --config.file=/etc/prometheus/prometheus.yml --storage.tsdb.path=/prometheus
sleep 8

# --- baseline + forced faults ----------------------------------------------
TOKEN=$(cat "$D/prometheus-token")
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:17878/metrics/prometheus > "$D/artifacts/metrics-baseline.txt"
rm -f "$D/fixture/default/docs/shard-0001/data.mdb"
python3 - <<'PY'
import json
p = 'data/t31/fixture/default/epochdocs/catalog.json'
c = json.load(open(p)); c['version'] += 1; c['routing_epoch'] += 1
open(p, 'w').write(json.dumps(c, indent=2))
PY
curl -s -o "$D/artifacts/readyz-503.json" -w '%{http_code}\n' http://127.0.0.1:17878/readyz
curl -s -o "$D/artifacts/readyz-write-503.json" -w '%{http_code}\n' http://127.0.0.1:17878/readyz/write
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:17878/metrics/prometheus > "$D/artifacts/metrics-forced-faults.txt"
sleep 10
curl -s http://127.0.0.1:19090/api/v1/rules   > "$D/artifacts/prometheus-rules-firing.json"
curl -s http://127.0.0.1:19090/api/v1/alerts  > "$D/artifacts/prometheus-alerts-firing.json"
curl -s http://127.0.0.1:19093/api/v2/alerts   > "$D/artifacts/alertmanager-alerts-firing.json"

# query snapshots (ALERTS, ready==0, stale, skew, map, disk, epoch mismatch)
python3 - <<'PY'
import json, urllib.parse, urllib.request
base = 'http://127.0.0.1:19090'
queries = {
 'alerts_firing': 'ALERTS{alertstate="firing"}',
 'shard_ready_zero': 'nonodb_shard_ready == 0',
 'shard_stale': 'nonodb_shard_stale == 1',
 'shard_skew': 'nonodb_shard_row_skew_ratio > 1.5',
 'shard_map_used': 'nonodb_shard_map_used_ratio > 0.85',
 'shard_disk_used': 'nonodb_shard_disk_used_ratio > 0.85',
 'disk_used': 'nonodb_disk_used_ratio{mount="data"} > 0.85',
 'epoch_mismatch': 'nonodb_shard_routing_epoch != on(database, collection) group_left nonodb_collection_routing_epoch',
}
for name, q in queries.items():
    url = base + '/api/v1/query?' + urllib.parse.urlencode({'query': q})
    json.dump(json.load(urllib.request.urlopen(url)),
              open(f'data/t31/artifacts/queries/{name}.json', 'w'), indent=2)

# -- NonoDBDown: stop the daemon, then snapshot the down state --
PY
for p in $(pgrep -f 'target/debug/nonodb-daemon'); do
  tr '\0' '\n' < "/proc/$p/environ" 2>/dev/null | grep -q 'NONODB_DATA=.*/data/t31' && kill "$p" || true
done
sleep 12
curl -s http://127.0.0.1:19090/api/v1/rules  > "$D/artifacts/prometheus-rules-down.json"
curl -s http://127.0.0.1:19090/api/v1/alerts > "$D/artifacts/prometheus-alerts-down.json"
curl -s http://127.0.0.1:19093/api/v2/alerts  > "$D/artifacts/alertmanager-alerts-down.json"

# --- teardown --------------------------------------------------------------
docker logs t31-prometheus   > "$D/artifacts/prometheus-container.log" 2>&1 || true
docker logs t31-alertmanager > "$D/artifacts/alertmanager-container.log" 2>&1 || true
docker logs t31-webhook     > "$D/artifacts/webhook-container.log" 2>&1 || true
docker rm -f t31-prometheus t31-alertmanager t31-webhook
docker network rm t31-drill
