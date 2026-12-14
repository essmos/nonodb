# Sharded HTTP and admin benchmarks

Artifact: `data/t19e/measurement.json` (raw daemon logs in `data/t19e/`).

## Method

* Both sides were started from the committed release daemon with the same environment (`NONODB_CACHE_TTL=0`, `NONODB_REQUEST_TIMEOUT=60`, `NONODB_AUTH_FILE` enabled).
* Single side: disposable copy of `data/t36-columnar-1m` — one collection `docs`, 1,000,000 documents, columnar/segment.
* Sharded side: disposable copy of the 10-shard `docs` collection from `data/comparable-1m/default/docs` — 1,000,000 documents, columnar/segment, registered through the project’s `register_sharded` archive-restore helper.
* No dataset was rebuilt, no document was inserted, the standard profile was not run, and the 100M fixture was not used.
* Three runs per side; each row is the median of the three per-run p50/p95 values. Warm-up: 3 calls.
* Ratios are `sharded / single`; they are measurements, not a new performance gate.

## Endpoint rows

| operation | single p50 ms | single p95 ms | sharded p50 ms | sharded p95 ms | p50 ratio | status |
|---|---:|---:|---:|---:|---:|---|
| `admin_database_stats` | 0.951 | 1.220 | 0.827 | 0.969 | 0.869x | measured |
| `admin_get_quota` | 0.917 | 1.147 | 0.813 | 1.037 | 0.887x | measured |
| `admin_map_info` | 0.856 | 1.062 | 0.609 | 0.885 | 0.711x | measured |
| `admin_resize_map` | 0.713 | 0.982 | 0.888 | 1.200 | 1.247x | measured |
| `admin_set_quota` | 1.498 | 1.859 | 1.433 | 1.709 | 0.956x | measured |
| `admin_sync` | 0.875 | 1.094 | 0.616 | 0.859 | 0.704x | measured |
| `http_auth` | 0.748 | 0.978 | 0.639 | 0.846 | 0.854x | measured |
| `http_capabilities` | 0.908 | 1.106 | 0.613 | 0.801 | 0.675x | measured |
| `http_healthz` | 0.476 | 0.532 | 0.514 | 0.688 | 1.081x | measured |
| `http_healthz_plus_sidebar` | 1.597 | 2.082 | 1.395 | 1.836 | 0.873x | measured |
| `http_list_collections` | 0.909 | 1.176 | 0.844 | 1.099 | 0.928x | measured |
| `http_network` | 5.393 | 5.932 | 4.943 | 5.267 | 0.916x | measured |
| `http_network_firewall_delete` | 18.755 | 23.829 | 18.769 | 24.013 | 1.001x | measured |
| `http_network_firewall_put` | 6.785 | 14.661 | 5.947 | 6.271 | 0.877x | measured |
| `http_readyz` | 0.741 | 0.910 | 0.841 | 0.965 | 1.135x | measured |
| `http_readyz_write` | 0.738 | 0.918 | 0.850 | 1.021 | 1.153x | measured |
| `http_server` | 0.520 | 0.772 | 0.538 | 0.748 | 1.035x | measured |
| `wire_hello_buildinfo_getparameter` | 0.371 | 0.425 | 0.374 | 0.571 | 1.006x | measured |
| `gui_profile_save_load` | — | — | — | — | — | typed reason |

Typed reason: typed: connection profile save/load is browser localStorage only (gui/src/api.ts saveProfiles/loadProfiles); no daemon request is issued, so sharding cannot affect it.

## Matrix rows

| id | surface | row | single p50/p95 ms | sharded p50/p95 ms | p50 ratio |
|---|---|---|---:|---:|---:|
| s11-001 | http | /healthz, /readyz, /readyz/write | 0.652 / 0.787 | 0.735 / 0.891 | 1.129x |
| s11-004 | http | /v1/server | 0.520 / 0.772 | 0.538 / 0.748 | 1.035x |
| s11-005 | http | /v1/network + firewall | 10.311 / 14.807 | 9.886 / 11.850 | 0.959x |
| s11-006 | http | /v1/auth | 0.748 / 0.978 | 0.639 / 0.846 | 0.854x |
| s13-007 | wire | Mongo hello/buildInfo/getParameter | 0.371 / 0.425 | 0.374 / 0.571 | 1.006x |
| s14-001 | gui | GUI connect / profile / server info | 0.715 / 0.974 | 0.691 / 0.924 | 0.967x |
| s14-015 | gui | GUI network | 5.393 / 5.932 | 4.943 / 5.267 | 0.916x |
| s14-016 | gui | GUI authorization | 0.748 / 0.978 | 0.639 / 0.846 | 0.854x |
| s14-017 | gui | GUI sidebar / collection list / command palette | 1.253 / 1.629 | 1.119 / 1.467 | 0.893x |
| s10-002 | api | database_stats | 0.951 / 1.220 | 0.827 / 0.969 | 0.869x |
| s10-003 | api | get_quota | 0.917 / 1.147 | 0.813 / 1.037 | 0.887x |
| s10-004 | api | set_quota | 1.498 / 1.859 | 1.433 / 1.709 | 0.956x |
| s10-010 | api | sync | 0.875 / 1.094 | 0.616 / 0.859 | 0.704x |
| s10-011 | api | map_info | 0.856 / 1.062 | 0.609 / 0.885 | 0.711x |
| s10-012 | api | resize_map | 0.713 / 0.982 | 0.888 / 1.200 | 1.247x |
| gui_profile_save_load | gui | GUI connection profile save/load | — | — | typed reason |

For grouped rows the endpoint table above is authoritative; grouped p50/p95 is the arithmetic mean of the listed operations.

## Reproduce

```sh
cargo build --release -p nonodb-daemon -p nonodb-cli -j 12
cargo build --release -p nonodb-core --example register_sharded -j 12
python3 scripts/coverage/measure_t19e_http.py
```

Build commit: `7f9ec1065722aea680d5f413131392966e032aeb` on `wip/t35-typed-partials`; daemon SHA-256 `f92427a4d3a63fed8776c5b943f685330a33cf542487d9f132f43bcc499b279b`.
