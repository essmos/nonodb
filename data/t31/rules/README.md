# T31 drill rule files

- `prometheus-alerts.yml` - byte-identical copy of `deploy/prometheus-alerts.yml`
  (sha256 below). This is the repo's sharded alert rule set.
- `prometheus-alerts-drill.yml` - mechanically derived from that copy by
  rewriting **only** the `for:` durations to `5s`. Every `expr:`,
  `labels:` and `annotations:` line is unchanged (see `rules.diff`).
- `for-overrides.json` - per-alert original `for:` vs drill `for:`.

The drill uses the shortened copy because the shipped windows are 1m to 15m
(10m/15m for disk/map/skew); waiting them out proves nothing extra about the
alert expression. `promtool check rules` validates the unmodified repo file.

Original sha256: 7221f588bf801651fece0d1555872c84c0c230b0275c4a0da714396a1e9b9e29
