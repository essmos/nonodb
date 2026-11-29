//! Health rules for stream consumer groups.
//!
//! The stats endpoint reports numbers; this module turns them into a verdict.
//! Everything here is read-only and cheap: it walks the stream metadata, the
//! leases a group currently holds and its dead letters, and compares the result
//! against a handful of thresholds. The only state is a small in-memory sample
//! per group, used to turn a counter into a rate — the server does not persist
//! history, so a rate is "between the last two `stream_health` calls" and is
//! reported as such (`window_ms`).

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use nonodb_core::streams::{lag, LeaseStatus, StreamLease};
use nonodb_core::Store;
use serde_json::{json, Value};

use crate::ApiError;

/// No commit for this long while events are waiting is a warning.
const STALL_WARN_MS: u64 = 60_000;
/// No commit for this long while events are waiting is critical.
const STALL_CRITICAL_MS: u64 = 300_000;
/// A lease still marked `Leased` this long after it expired is a warning.
const STALE_LEASE_GRACE_MS: u64 = 5_000;
/// Dead events share of the group's history above which we warn.
const DEAD_RATIO_WARN: f64 = 0.05;
/// Ignore the dead ratio until there is enough history for it to mean anything.
const DEAD_MIN_EVENTS: u64 = 100;
/// Lag growth in events per second above which we warn.
const LAG_GROWTH_WARN: f64 = 1.0;
/// Redeliveries per second above which we warn.
const REDELIVERY_WARN: f64 = 0.5;
/// Leases returned per group in `stream_stats`.
pub const MAX_LEASES: usize = 200;

#[derive(Debug, Clone, Copy)]
struct Sample {
    at_ms: u64,
    lag: u64,
    dead: u64,
    redeliveries: u64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Rates {
    pub window_ms: u64,
    pub lag_per_s: f64,
    pub dead_per_s: f64,
    pub redeliveries_per_s: f64,
}

/// Entries kept before the oldest one is dropped.
const MAX_SAMPLES: usize = 4_096;

fn samples() -> &'static Mutex<HashMap<String, Sample>> {
    static SAMPLES: OnceLock<Mutex<HashMap<String, Sample>>> = OnceLock::new();
    SAMPLES.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Drops the oldest entries when the map grows past [`MAX_SAMPLES`].
///
/// The key is `{database}/{stream}/{coll}/{group}`, so a daemon serving many
/// short-lived groups would otherwise accumulate one entry per group for the
/// lifetime of the process. A rate needs the *previous* sample, and the map is
/// touched on every poll, so evicting the least recently seen entries costs at
/// most the first rate after an eviction.
fn evict_oldest(guard: &mut HashMap<String, Sample>) {
    while guard.len() > MAX_SAMPLES {
        let Some(oldest) = guard
            .iter()
            .min_by_key(|(_, sample)| sample.at_ms)
            .map(|(key, _)| key.clone())
        else {
            break;
        };
        guard.remove(&oldest);
    }
}

/// Records one observation and returns the rate since the previous one.
///
/// `None` on the first observation for a group, and when the previous sample is
/// too old to be a rate rather than a comparison of unrelated moments.
pub fn observe(key: &str, lag: u64, dead: u64, redeliveries: u64) -> Option<Rates> {
    observe_at(key, nonodb_core::streams::now_ms(), lag, dead, redeliveries)
}

fn observe_at(key: &str, now: u64, lag: u64, dead: u64, redeliveries: u64) -> Option<Rates> {
    let mut guard = samples().lock().unwrap_or_else(|err| err.into_inner());
    let previous = guard.insert(
        key.to_string(),
        Sample {
            at_ms: now,
            lag,
            dead,
            redeliveries,
        },
    );
    evict_oldest(&mut guard);
    let previous = previous?;
    let window_ms = now.saturating_sub(previous.at_ms);
    // Below a second the counters have not moved enough for a rate to exist.
    // Lag is signed: a group catching up drains faster than it falls behind, and
    // that is information, not a reset. Redeliveries can only grow, so a
    // decrease means the group was reset or recreated and no rate applies.
    if window_ms < 1_000 || redeliveries < previous.redeliveries {
        return None;
    }
    let seconds = window_ms as f64 / 1000.0;
    Some(Rates {
        window_ms,
        lag_per_s: (lag as f64 - previous.lag as f64) / seconds,
        dead_per_s: dead.saturating_sub(previous.dead) as f64 / seconds,
        redeliveries_per_s: (redeliveries - previous.redeliveries) as f64 / seconds,
    })
}

#[cfg(test)]
pub fn reset_samples() {
    samples()
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .clear();
}

fn finding(code: &str, severity: &str, message: String, value: Value) -> Value {
    json!({
        "code": code,
        "severity": severity,
        "message": message,
        "value": value,
    })
}

fn leases_value(leases: &[StreamLease], now: u64) -> Value {
    let mut sorted: Vec<&StreamLease> = leases.iter().collect();
    sorted.sort_by_key(|lease| lease.from_seq);
    let total = sorted.len();
    let shown: Vec<Value> = sorted
        .iter()
        .take(MAX_LEASES)
        .map(|lease| {
            json!({
                "lease_id": lease.lease_id,
                "member": lease.member,
                "from_seq": lease.from_seq,
                "to_seq": lease.to_seq,
                "events": lease.events(),
                "status": lease.status,
                "attempts": lease.attempts,
                "max_attempts": lease.max_attempts,
                "expires_at": lease.lease_until,
                "expired": lease.is_expired(now),
                "retried": lease.retried,
                "error": lease.error,
                "updated_at": lease.updated_at,
            })
        })
        .collect();
    json!({
        "leases": shown,
        "leases_total": total,
        "leases_truncated": total > shown.len(),
    })
}

/// Everything the rules need about one group.
struct GroupInput<'a> {
    def: &'a nonodb_core::streams::StreamDef,
    group: &'a nonodb_core::streams::StreamGroup,
    head: u64,
    leases: &'a [StreamLease],
    dead: u64,
    dead_ranges: u64,
    now: u64,
    /// `None` when there is no usable sample yet.
    rates: Option<Rates>,
    database: &'a str,
}

fn group_health(input: GroupInput<'_>) -> Value {
    let GroupInput {
        def,
        group,
        head,
        leases,
        dead,
        dead_ranges,
        now,
        rates,
        database,
    } = input;
    let inflight: u64 = leases
        .iter()
        .filter(|lease| lease.status == LeaseStatus::Leased)
        .map(|lease| lease.events())
        .sum();
    let expired = leases.iter().filter(|lease| lease.is_expired(now)).count();
    let oldest_expired_ms = leases
        .iter()
        .filter(|lease| lease.is_expired(now))
        .map(|lease| now.saturating_sub(lease.lease_until))
        .max()
        .unwrap_or(0);
    let lag_events = lag(head, group.committed_seq);
    let since_commit_ms = now.saturating_sub(group.updated_at);
    let history = group.committed_seq + dead;

    let mut findings: Vec<Value> = Vec::new();

    if let Some(below) = group.truncated_below {
        if below > group.committed_seq {
            findings.push(finding(
                "truncated_below_committed",
                "critical",
                format!(
                    "retention removed events the group never committed: committed {}, \
                     truncated below {}",
                    group.committed_seq, below
                ),
                json!(below),
            ));
        }
    }

    if group.paused {
        findings.push(finding(
            "paused",
            "info",
            format!("group is paused with {lag_events} events waiting"),
            json!(lag_events),
        ));
    } else if lag_events > 0 && since_commit_ms > STALL_CRITICAL_MS {
        findings.push(finding(
            "group_stalled",
            "critical",
            format!(
                "no commit for {} s with {} events waiting",
                since_commit_ms / 1000,
                lag_events
            ),
            json!(since_commit_ms),
        ));
    } else if lag_events > 0 && since_commit_ms > STALL_WARN_MS {
        findings.push(finding(
            "group_stalled",
            "warn",
            format!(
                "no commit for {} s with {} events waiting",
                since_commit_ms / 1000,
                lag_events
            ),
            json!(since_commit_ms),
        ));
    }

    if expired > 0 && oldest_expired_ms > STALE_LEASE_GRACE_MS {
        findings.push(finding(
            "expired_leases",
            "warn",
            format!(
                "{expired} lease(s) expired up to {} s ago and were not reclaimed",
                oldest_expired_ms / 1000
            ),
            json!(expired),
        ));
    }

    if let Some(rates) = rates {
        if rates.lag_per_s > LAG_GROWTH_WARN {
            findings.push(finding(
                "lag_growing",
                "warn",
                format!(
                    "lag grows by {:.1} events/s ({} over {} s)",
                    rates.lag_per_s,
                    (rates.lag_per_s * rates.window_ms as f64 / 1000.0).round(),
                    rates.window_ms / 1000
                ),
                json!(rates.lag_per_s),
            ));
        }
        if rates.redeliveries_per_s > REDELIVERY_WARN {
            findings.push(finding(
                "redelivery_storm",
                "warn",
                format!(
                    "{:.1} redeliveries/s: members keep failing batches",
                    rates.redeliveries_per_s
                ),
                json!(rates.redeliveries_per_s),
            ));
        }
    }

    if history >= DEAD_MIN_EVENTS {
        let ratio = dead as f64 / history as f64;
        if ratio > DEAD_RATIO_WARN {
            findings.push(finding(
                "dead_letter_ratio",
                "warn",
                format!(
                    "{:.1}% of this group's events are dead letters ({dead} of {history})",
                    ratio * 100.0
                ),
                json!(ratio),
            ));
        }
    }

    let state = if findings.iter().any(|f| f["severity"] == "critical") {
        "critical"
    } else if findings.iter().any(|f| f["severity"] == "warn") {
        "warn"
    } else {
        "ok"
    };

    let mut out = json!({
        "stream": def.name,
        "coll": def.coll,
        "database": database,
        "group": group.group,
        "committed_seq": group.committed_seq,
        "next_seq": group.committed_seq.max(leases.iter().map(|l| l.to_seq).max().unwrap_or(0)),
        "head_seq": head,
        "lag": lag_events,
        "inflight": inflight,
        "dead": dead,
        "dead_ranges": dead_ranges,
        "max_attempts": group.max_attempts,
        "paused": group.paused,
        "redeliveries": group.redeliveries,
        "truncations": group.truncations,
        "truncated_below": group.truncated_below,
        "updated_at": group.updated_at,
        "seconds_since_commit": since_commit_ms / 1000,
        "expired_leases": expired,
        "state": state,
        "findings": findings,
    });
    if let Some(rates) = rates {
        out["rates"] = json!({
            "window_ms": rates.window_ms,
            "lag_per_s": rates.lag_per_s,
            "dead_per_s": rates.dead_per_s,
            "redeliveries_per_s": rates.redeliveries_per_s,
        });
    }
    out
}

/// Builds `stream_health` output.
///
/// Rates are derived from the difference between this call and the previous one
/// for the same group, so the first call after a restart reports state without
/// rates. Polling from the GUI (a few seconds apart) is what makes them useful.
pub fn stream_health_value(
    store: &Store,
    coll: Option<&str>,
    database: &str,
) -> Result<Value, ApiError> {
    let now = nonodb_core::streams::now_ms();
    let mut out = Vec::new();
    for def in store.streams()? {
        if coll.is_some_and(|want| want != def.coll && want != def.name) {
            continue;
        }
        let head = store.stream_head(&def.name)?;
        let mut groups = Vec::new();
        let mut summary = json!({ "ok": 0, "warn": 0, "critical": 0 });
        for group in store.stream_groups(Some(&def.name))? {
            let leases = store.stream_leases(&def.name, &group.group)?;
            let dead_letters = store.stream_dead_letters(Some(&def.name), Some(&group.group))?;
            let dead: u64 = dead_letters.iter().map(|lease| lease.events()).sum();
            let key = format!("{database}/{}/{}/{}", def.name, def.coll, group.group);
            let rates = observe(
                &key,
                lag(head, group.committed_seq),
                dead,
                group.redeliveries,
            );
            let health = group_health(GroupInput {
                def: &def,
                group: &group,
                head,
                leases: &leases,
                dead,
                dead_ranges: dead_letters.len() as u64,
                now,
                rates,
                database,
            });
            let state = health["state"].as_str().unwrap_or("ok").to_string();
            let counter = summary[&state].as_u64().unwrap_or(0) + 1;
            summary[&state] = json!(counter);
            groups.push(health);
        }
        out.push(json!({
            "stream": def.name,
            "coll": def.coll,
            "head_seq": head,
            "retention": def.retention,
            "summary": summary,
            "groups": groups,
        }));
    }
    Ok(json!({
        "streams": out,
        "thresholds": {
            "stall_warn_ms": STALL_WARN_MS,
            "stall_critical_ms": STALL_CRITICAL_MS,
            "dead_ratio_warn": DEAD_RATIO_WARN,
            "lag_growth_warn": LAG_GROWTH_WARN,
            "redelivery_warn": REDELIVERY_WARN,
        },
        "sampled_at": now,
    }))
}

/// `stream_stats` group entry, including the leases behind the counters.
pub fn stats_group_value(
    def: &nonodb_core::streams::StreamDef,
    group: &nonodb_core::streams::StreamGroup,
    head: u64,
    leases: &[StreamLease],
    dead_letters: &[StreamLease],
    now: u64,
) -> Value {
    let inflight: u64 = leases
        .iter()
        .filter(|lease| lease.status == LeaseStatus::Leased)
        .map(|lease| lease.events())
        .sum();
    let dead: u64 = dead_letters.iter().map(|lease| lease.events()).sum();
    let leased_through = leases.iter().map(|lease| lease.to_seq).max().unwrap_or(0);
    let mut value = json!({
        "group": group.group,
        "committed_seq": group.committed_seq,
        // Derived, not the cached watermark: after a failover the next claim
        // resumes at the committed offset, not at a claim the old primary never
        // committed.
        "next_seq": group.committed_seq.max(leased_through),
        "head_seq": head,
        "lag": lag(head, group.committed_seq),
        "inflight": inflight,
        "dead": dead,
        "dead_ranges": dead_letters.len() as u64,
        "max_attempts": group.max_attempts,
        "paused": group.paused,
        "redeliveries": group.redeliveries,
        "truncations": group.truncations,
        "truncated_below": group.truncated_below,
        "updated_at": group.updated_at,
        "stream": def.name,
        "coll": def.coll,
        "expired_leases": leases.iter().filter(|lease| lease.is_expired(now)).count(),
    });
    let lease_fields = leases_value(leases, now);
    if let (Value::Object(target), Value::Object(fields)) = (&mut value, lease_fields) {
        target.extend(fields);
    }
    value
}

/// Sorts dead letters for a stable page.
pub fn sort_dead(letters: &mut [StreamLease]) {
    letters.sort_by(|a, b| {
        a.stream
            .cmp(&b.stream)
            .then(a.group.cmp(&b.group))
            .then(a.from_seq.cmp(&b.from_seq))
    });
}

/// Resolves a stream name from either the stream name or its collection.
pub fn resolve_stream(store: &Store, coll: &str) -> Result<Option<String>, ApiError> {
    for def in store.streams()? {
        if def.name == coll || def.coll == coll {
            return Ok(Some(def.name));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nonodb_core::streams::{StreamDef, StreamGroup};
    use serde_json::json;

    fn group(committed: u64, updated_at: u64) -> StreamGroup {
        let mut group = StreamGroup::new("orders", "g", committed);
        group.updated_at = updated_at;
        group
    }

    fn def() -> StreamDef {
        StreamDef::new("orders", "orders")
    }

    fn lease(from: u64, to: u64, status: LeaseStatus, lease_until: u64) -> StreamLease {
        let mut lease = StreamLease::new("orders", "g", from, to, 5);
        lease.status = status;
        lease.member = Some("m1".into());
        lease.lease_until = lease_until;
        lease
    }

    fn codes(value: &Value) -> Vec<String> {
        value["findings"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| {
                format!(
                    "{}:{}",
                    f["severity"].as_str().unwrap_or(""),
                    f["code"].as_str().unwrap_or("")
                )
            })
            .collect()
    }

    /// Runs the rules with the test defaults.
    fn health(
        group: StreamGroup,
        head: u64,
        leases: &[StreamLease],
        dead: u64,
        dead_ranges: u64,
        now: u64,
        rates: Option<Rates>,
    ) -> Value {
        group_health(GroupInput {
            def: &def(),
            group: &group,
            head,
            leases,
            dead,
            dead_ranges,
            now,
            rates,
            database: "default",
        })
    }

    #[test]
    fn a_healthy_group_has_no_findings() {
        let now = 10_000_000;
        let health = health(group(10, now - 1_000), 10, &[], 0, 0, now, None);
        assert_eq!(health["state"], "ok");
        assert_eq!(codes(&health).len(), 0);
        assert_eq!(health["lag"], 0);
    }

    #[test]
    fn retention_past_the_committed_offset_is_critical() {
        let now = 10_000_000;
        let mut group = group(5, now);
        group.truncated_below = Some(9);
        let health = health(group, 20, &[], 0, 0, now, None);
        assert_eq!(health["state"], "critical");
        assert!(codes(&health).contains(&"critical:truncated_below_committed".to_string()));
    }

    #[test]
    fn a_stalled_group_escalates_from_warn_to_critical() {
        let now = 10_000_000;
        let warn = health(group(5, now - STALL_WARN_MS - 1), 10, &[], 0, 0, now, None);
        assert_eq!(warn["state"], "warn");
        let critical = health(
            group(5, now - STALL_CRITICAL_MS - 1),
            10,
            &[],
            0,
            0,
            now,
            None,
        );
        assert_eq!(critical["state"], "critical");
    }

    #[test]
    fn a_group_without_backlog_is_not_stalled() {
        let now = 10_000_000;
        let health = health(
            group(10, now - STALL_CRITICAL_MS * 2),
            10,
            &[],
            0,
            0,
            now,
            None,
        );
        assert_eq!(health["state"], "ok");
    }

    #[test]
    fn expired_leases_and_dead_ratio_are_reported() {
        let now = 10_000_000;
        let leases = vec![lease(1, 10, LeaseStatus::Leased, now - 60_000)];
        let health = health(group(1_800, now), 2_000, &leases, 200, 2, now, None);
        let codes = codes(&health);
        assert!(
            codes.contains(&"warn:expired_leases".to_string()),
            "{codes:?}"
        );
        assert!(
            codes.contains(&"warn:dead_letter_ratio".to_string()),
            "{codes:?}"
        );
        assert_eq!(health["expired_leases"], 1);
    }

    #[test]
    fn the_sample_map_is_bounded() {
        reset_samples();
        for index in 0..(MAX_SAMPLES + 50) {
            observe_at(&format!("k{index}"), 1_000 + index as u64, 1, 0, 0);
        }
        let len = samples()
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .len();
        assert!(len <= MAX_SAMPLES, "map grew to {len}");
        reset_samples();
    }

    #[test]
    fn rates_only_exist_after_two_samples() {
        reset_samples();
        assert!(observe_at("k", 1_000, 10, 0, 5).is_none());
        let rates = observe_at("k", 11_000, 110, 0, 5).expect("second sample yields a rate");
        assert_eq!(rates.window_ms, 10_000);
        assert_eq!(rates.lag_per_s, 10.0, "100 events over 10 s");
        // Samples closer together than a second cannot produce a rate.
        assert!(observe_at("k", 11_500, 120, 0, 5).is_none());
        // Catching up is a negative rate, not a missing one.
        let draining = observe_at("k", 22_000, 20, 0, 5).expect("still a sample");
        assert!(
            (draining.lag_per_s + 100.0 / 10.5).abs() < 1e-9,
            "{draining:?}"
        );
        // Redeliveries cannot decrease: that is a recreated group, not a rate.
        assert!(observe_at("k", 33_000, 20, 0, 3).is_none());
        reset_samples();
    }

    #[test]
    fn lag_growth_and_redeliveries_warn() {
        let now = 10_000_000;
        let rates = Rates {
            window_ms: 10_000,
            lag_per_s: 5.0,
            dead_per_s: 0.0,
            redeliveries_per_s: 3.0,
        };
        let health = health(group(0, now), 50, &[], 0, 0, now, Some(rates));
        let codes = codes(&health);
        assert!(codes.contains(&"warn:lag_growing".to_string()), "{codes:?}");
        assert!(
            codes.contains(&"warn:redelivery_storm".to_string()),
            "{codes:?}"
        );
    }

    #[test]
    fn stats_group_lists_leases_and_counts_expired() {
        let now = 10_000_000;
        let leases = vec![
            lease(1, 10, LeaseStatus::Leased, now + 5_000),
            lease(11, 20, LeaseStatus::Leased, now - 1_000),
            lease(21, 30, LeaseStatus::Available, 0),
        ];
        let value = stats_group_value(&def(), &group(0, now), 30, &leases, &[], now);
        assert_eq!(value["leases_total"], 3);
        assert_eq!(value["leases_truncated"], false);
        assert_eq!(value["expired_leases"], 1);
        assert_eq!(value["inflight"], 20, "only actively leased ranges count");
        assert_eq!(value["next_seq"], 30);
        let members: Vec<&str> = value["leases"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| l["member"].as_str().unwrap())
            .collect();
        assert_eq!(members, vec!["m1", "m1", "m1"]);
    }

    #[test]
    fn dead_letters_are_paged_in_a_stable_order() {
        let mut letters = vec![
            StreamLease::new("b", "g", 5, 5, 3),
            StreamLease::new("a", "g2", 2, 2, 3),
            StreamLease::new("a", "g", 9, 9, 3),
        ];
        sort_dead(&mut letters);
        let keys: Vec<(String, String, u64)> = letters
            .iter()
            .map(|l| (l.stream.clone(), l.group.clone(), l.from_seq))
            .collect();
        assert_eq!(
            keys,
            vec![
                ("a".to_string(), "g".to_string(), 9),
                ("a".to_string(), "g2".to_string(), 2),
                ("b".to_string(), "g".to_string(), 5),
            ]
        );
    }

    #[test]
    fn json_merge_keeps_lease_fields_on_the_group() {
        let now = 10_000_000;
        let value = stats_group_value(
            &def(),
            &group(0, now),
            1,
            &[lease(1, 1, LeaseStatus::Leased, now + 1_000)],
            &[],
            now,
        );
        assert_eq!(value["group"], "g");
        assert!(value["leases"].is_array());
        assert_eq!(value["leases"][0]["from_seq"], 1);
        assert_eq!(value["leases"][0]["expires_at"].as_u64(), Some(now + 1_000));
        assert_eq!(value["leases"][0]["status"], json!("leased"));
    }
}
