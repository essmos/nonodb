//! Process memory budget and cooperative pressure checks.
//!
//! This is intentionally a coarse, operation-level budget: Rust allocation
//! failure is not recoverable, so large operations must reserve or estimate
//! their footprint before they allocate. The watchdog samples anonymous RSS
//! (the heap/stack portion that causes OOM) and exposes a pressure level for
//! long-running loops.

use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Once, OnceLock};
use std::thread;
use std::time::Duration;

use crate::error::{Error, Result};

const DEFAULT_SOFT_RATIO: f64 = 0.75;
const DEFAULT_HARD_RATIO: f64 = 0.90;
const DEFAULT_TOTAL_RATIO: f64 = 0.85;

/// Configuration for the process-wide memory budget.
#[derive(Debug, Clone)]
pub struct MemoryConfig {
    /// Total budget before ratios are applied.
    pub limit_bytes: u64,
    pub soft_ratio: f64,
    pub hard_ratio: f64,
    pub watchdog_ms: u64,
    pub disabled: bool,
}

impl MemoryConfig {
    pub fn from_env() -> Self {
        let disabled = env_truthy("NONODB_MEMORY_DISABLE");
        let detected = detected_total_bytes();
        let limit_bytes = env_bytes("NONODB_MEMORY_LIMIT_BYTES")
            .or_else(|| {
                env_bytes("NONODB_MEMORY_LIMIT_MB").map(|value| value.saturating_mul(1024 * 1024))
            })
            .filter(|value| *value > 0)
            .unwrap_or(((detected as f64) * DEFAULT_TOTAL_RATIO) as u64);
        let soft_ratio = env_ratio("NONODB_MEMORY_SOFT_RATIO").unwrap_or(DEFAULT_SOFT_RATIO);
        let hard_ratio = env_ratio("NONODB_MEMORY_HARD_RATIO").unwrap_or(DEFAULT_HARD_RATIO);
        let watchdog_ms = std::env::var("NONODB_MEMORY_WATCHDOG_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(250);
        Self {
            limit_bytes,
            soft_ratio: soft_ratio.clamp(0.1, 0.99),
            hard_ratio: hard_ratio.clamp(soft_ratio + 0.01, 0.999),
            watchdog_ms: watchdog_ms.clamp(50, 10_000),
            disabled,
        }
    }

    pub fn hard_limit(&self) -> u64 {
        ((self.limit_bytes as f64) * self.hard_ratio) as u64
    }

    pub fn soft_limit(&self) -> u64 {
        ((self.limit_bytes as f64) * self.soft_ratio) as u64
    }
}

/// A release-on-drop reservation for an operation's estimated memory.
pub struct Reservation {
    budget: &'static MemoryBudget,
    bytes: u64,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.reserved.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// Global memory budget. Pressure: 0 normal, 1 soft, 2 hard.
pub struct MemoryBudget {
    pub config: MemoryConfig,
    reserved: AtomicU64,
    pressure: AtomicU8,
}

impl MemoryBudget {
    pub fn new(config: MemoryConfig) -> Self {
        Self {
            config,
            reserved: AtomicU64::new(0),
            pressure: AtomicU8::new(0),
        }
    }

    pub fn pressure(&self) -> u8 {
        self.pressure.load(Ordering::Relaxed)
    }

    pub fn reserved_bytes(&self) -> u64 {
        self.reserved.load(Ordering::Relaxed)
    }

    pub fn used_bytes(&self) -> u64 {
        current_anonymous_rss_bytes()
    }

    /// Returns an error if `additional` bytes would exceed the hard budget.
    pub fn check_estimate(&self, operation: &str, additional: u64) -> Result<()> {
        if self.config.disabled {
            return Ok(());
        }
        let used = self.used_bytes();
        let reserved = self.reserved_bytes();
        let hard = self.config.hard_limit();
        let projected = used.saturating_add(reserved).saturating_add(additional);
        if projected > hard {
            return Err(Error::ResourceExhausted {
                operation: operation.to_string(),
                requested_bytes: additional,
                used_bytes: used.saturating_add(reserved),
                limit_bytes: hard,
            });
        }
        Ok(())
    }

    /// Reserve estimated bytes for the lifetime of the returned guard.
    pub fn reserve(&'static self, operation: &str, additional: u64) -> Result<Reservation> {
        self.check_estimate(operation, additional)?;
        self.reserved.fetch_add(additional, Ordering::AcqRel);
        Ok(Reservation {
            budget: self,
            bytes: additional,
        })
    }

    /// Cooperative check for long-running loops. Cheap enough to call every
    /// few hundred/thousand documents.
    pub fn check(&self, operation: &str) -> Result<()> {
        if self.config.disabled {
            return Ok(());
        }
        self.sample();
        if self.pressure() >= 2 {
            return Err(Error::ResourceExhausted {
                operation: operation.to_string(),
                requested_bytes: 0,
                used_bytes: self.used_bytes(),
                limit_bytes: self.config.hard_limit(),
            });
        }
        Ok(())
    }

    fn sample(&self) {
        if self.config.disabled {
            return;
        }
        let used = self.used_bytes();
        let level = if used >= self.config.hard_limit() {
            2
        } else if used >= self.config.soft_limit() {
            1
        } else {
            0
        };
        self.pressure.store(level, Ordering::Relaxed);
    }

    fn start_watchdog(budget: &'static Self) {
        if budget.config.disabled || budget.config.watchdog_ms == 0 {
            return;
        }
        let interval = Duration::from_millis(budget.config.watchdog_ms);
        let _ = thread::Builder::new()
            .name("nonodb-memory-watchdog".into())
            .spawn(move || loop {
                budget.sample();
                thread::sleep(interval);
            });
    }
}

static GLOBAL: OnceLock<MemoryBudget> = OnceLock::new();
static WATCHDOG: Once = Once::new();

/// Returns the process-wide budget, initializing it and its watchdog once.
pub fn global() -> &'static MemoryBudget {
    let budget = GLOBAL.get_or_init(|| MemoryBudget::new(MemoryConfig::from_env()));
    WATCHDOG.call_once(|| MemoryBudget::start_watchdog(budget));
    budget
}

pub fn check(operation: &str) -> Result<()> {
    global().check(operation)
}

pub fn check_estimate(operation: &str, additional: u64) -> Result<()> {
    global().check_estimate(operation, additional)
}

fn current_anonymous_rss_bytes() -> u64 {
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        let mut anon = 0u64;
        let mut shmem = 0u64;
        for line in status.lines() {
            if let Some(value) = line.strip_prefix("RssAnon:") {
                anon = parse_kb(value);
            } else if let Some(value) = line.strip_prefix("RssShmem:") {
                shmem = parse_kb(value);
            }
        }
        if anon > 0 {
            return anon.saturating_add(shmem);
        }
    }
    // Fallback for non-Linux or stripped /proc.
    if let Ok(statm) = std::fs::read_to_string("/proc/self/statm") {
        if let Some(page_count) = statm.split_whitespace().nth(1) {
            if let Ok(pages) = page_count.parse::<u64>() {
                return pages.saturating_mul(4096);
            }
        }
    }
    0
}

fn parse_kb(value: &str) -> u64 {
    value
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse::<u64>()
        .unwrap_or(0)
        .saturating_mul(1024)
}

fn detected_total_bytes() -> u64 {
    for path in [
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ] {
        if let Ok(value) = std::fs::read_to_string(path) {
            let value = value.trim();
            if value != "max" {
                if let Ok(bytes) = value.parse::<u64>() {
                    if bytes > 0 && bytes < (1u64 << 60) {
                        return bytes;
                    }
                }
            }
        }
    }
    if let Ok(meminfo) = std::fs::read_to_string("/proc/meminfo") {
        for line in meminfo.lines() {
            if let Some(value) = line.strip_prefix("MemTotal:") {
                return parse_kb(value);
            }
        }
    }
    0
}

fn env_bytes(name: &str) -> Option<u64> {
    let raw = std::env::var(name).ok()?;
    parse_bytes(&raw)
}

fn parse_bytes(raw: &str) -> Option<u64> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    let (number, multiplier) = match raw.as_bytes().last().copied() {
        Some(b'k') | Some(b'K') => (&raw[..raw.len() - 1], 1024u64),
        Some(b'm') | Some(b'M') => (&raw[..raw.len() - 1], 1024 * 1024),
        Some(b'g') | Some(b'G') => (&raw[..raw.len() - 1], 1024 * 1024 * 1024),
        _ => (raw, 1),
    };
    let value = number.trim().parse::<f64>().ok()?;
    if !value.is_finite() || value < 0.0 {
        return None;
    }
    Some((value * multiplier as f64) as u64)
}

fn env_ratio(name: &str) -> Option<f64> {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<f64>().ok())
        .filter(|value| value.is_finite() && *value > 0.0 && *value < 1.0)
}

fn env_truthy(name: &str) -> bool {
    std::env::var(name)
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_byte_suffixes() {
        assert_eq!(parse_bytes("1024"), Some(1024));
        assert_eq!(parse_bytes("2K"), Some(2048));
        assert_eq!(parse_bytes("3M"), Some(3 * 1024 * 1024));
        assert_eq!(parse_bytes("1.5G"), Some(1536 * 1024 * 1024));
        assert_eq!(parse_bytes("bad"), None);
    }

    #[test]
    fn exhausted_reservation_is_typed_and_releases() {
        let budget: &'static MemoryBudget = Box::leak(Box::new(MemoryBudget::new(MemoryConfig {
            limit_bytes: 1,
            soft_ratio: 0.7,
            hard_ratio: 0.9,
            watchdog_ms: 0,
            disabled: false,
        })));
        let error = match budget.reserve("sharded_find", 1024) {
            Ok(_) => panic!("reservation must fail under a tiny budget"),
            Err(error) => error,
        };
        match error {
            Error::ResourceExhausted {
                operation,
                requested_bytes,
                ..
            } => {
                assert_eq!(operation, "sharded_find");
                assert_eq!(requested_bytes, 1024);
            }
            other => panic!("unexpected error: {other}"),
        }
        assert_eq!(budget.reserved_bytes(), 0);
    }

    #[test]
    fn config_ratios_are_sane() {
        let config = MemoryConfig {
            limit_bytes: 1000,
            soft_ratio: 0.7,
            hard_ratio: 0.9,
            watchdog_ms: 250,
            disabled: false,
        };
        assert_eq!(config.soft_limit(), 700);
        assert_eq!(config.hard_limit(), 900);
    }
}
