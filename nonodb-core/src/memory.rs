//! Process memory budget and cooperative pressure checks.
//!
//! This is intentionally a coarse, operation-level budget: Rust allocation
//! failure is not recoverable, so large read operations must reserve or
//! estimate their footprint before they allocate and check pressure while they
//! build a result (`find`, `find_many`, aggregation scans, sharded reads). The
//! watchdog samples anonymous RSS (the heap/stack portion that causes an OOM
//! kill in a container) and exposes a pressure level for long-running loops.
//!
//! The watchdog also trims freed glibc heap pages back to the OS. glibc keeps
//! freed chunks in per-thread arenas and retains large transient allocations
//! (for example a read burst on one of the tokio blocking threads) long after
//! the request completes. `malloc_trim(0)` returns that free heap while the
//! process keeps its normal arena defaults and concurrency.

use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Once, OnceLock};
use std::thread;
use std::time::Duration;

use crate::error::{Error, Result};

const DEFAULT_SOFT_RATIO: f64 = 0.75;
const DEFAULT_HARD_RATIO: f64 = 0.90;
const DEFAULT_TOTAL_RATIO: f64 = 0.85;

/// Budget used when the host reports no usable total (for example macOS, where
/// there is neither cgroup nor `/proc/meminfo`). A zero total would make the
/// hard limit zero and reject every reservation as `resource_exhausted`.
const FALLBACK_TOTAL_BYTES: u64 = 4 * 1024 * 1024 * 1024;

/// Upper bound on how often the cooperative `check` re-reads `/proc/self/status`.
///
/// A sample costs about 20-40 us, which is more than a point read, so sampling
/// on *every* `check` made the per-shard loops (one check per shard per query)
/// pay it ten times for a scatter. The watchdog already samples in the
/// background; `check` re-samples at most once per window here, which bounds
/// pressure staleness to one window instead of removing the check.
const CHECK_SAMPLE_INTERVAL_MS: u64 = 10;

/// Estimates at or above this size always take a fresh RSS sample in
/// `check_estimate`; smaller incremental estimates reuse the last sample.
const CHECK_ESTIMATE_FRESH_BYTES: u64 = 4 * 1024 * 1024;

/// Default minimum interval between `malloc_trim(0)` calls from the watchdog.
/// The watchdog ticks every `watchdog_ms` (250 ms by default); trimming is
/// rate-limited separately so a sustained read burst cannot spend its time in
/// the allocator.
const DEFAULT_TRIM_INTERVAL_MS: u64 = 1_000;
const MIN_TRIM_INTERVAL_MS: u64 = 100;
const MAX_TRIM_INTERVAL_MS: u64 = 60_000;

/// Trim once anonymous RSS is this far above the first sampled baseline, even
/// while pressure is still below the soft limit. A completed read burst leaves
/// freed arena pages in RSS; trimming them keeps the next burst from ratcheting
/// into the hard budget.
const TRIM_EXCESS_BYTES: u64 = 32 * 1024 * 1024;

/// Bounds for `NONODB_MEMORY_MMAP_THRESHOLD`. Tiny thresholds route almost
/// every allocation through mmap and stall concurrent scans; very large values
/// disable the mmap path that would otherwise return large buffers promptly.
const MIN_MMAP_THRESHOLD_BYTES: u64 = 64 * 1024;
const MAX_MMAP_THRESHOLD_BYTES: u64 = 32 * 1024 * 1024;

/// Optional glibc allocator tuning applied at daemon startup.
///
/// Defaults are intentionally unset: capping glibc arenas (`M_ARENA_MAX`)
/// reduced RSS in a 32-way concurrent `find` burst but caused allocator lock
/// contention and request timeouts at low caps. The watchdog trim path is the
/// safe default; these knobs remain available for hosts with different
/// allocation patterns. Both are no-ops outside glibc/Linux.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AllocatorConfig {
    /// `mallopt(M_ARENA_MAX, value)` when set.
    pub arena_max: Option<i32>,
    /// `mallopt(M_MMAP_THRESHOLD, value)` when set, clamped to 64 KiB..=32 MiB.
    pub mmap_threshold_bytes: Option<usize>,
}

impl AllocatorConfig {
    pub fn from_env() -> Self {
        Self::parse(
            std::env::var("NONODB_MEMORY_ARENA_MAX").ok().as_deref(),
            std::env::var("NONODB_MEMORY_MMAP_THRESHOLD")
                .ok()
                .as_deref(),
        )
    }

    pub fn parse(arena_max: Option<&str>, mmap_threshold: Option<&str>) -> Self {
        let arena_max = arena_max
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .and_then(|value| value.parse::<i32>().ok())
            .filter(|value| *value > 0);
        let mmap_threshold_bytes = mmap_threshold
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .and_then(parse_bytes)
            .filter(|value| *value > 0)
            .map(|value| value.clamp(MIN_MMAP_THRESHOLD_BYTES, MAX_MMAP_THRESHOLD_BYTES) as usize);
        Self {
            arena_max,
            mmap_threshold_bytes,
        }
    }
}

/// Applies optional allocator tuning. No-op outside glibc/Linux.
pub fn configure_allocator() -> AllocatorConfig {
    let config = AllocatorConfig::from_env();
    apply_allocator_config(&config);
    config
}

fn apply_allocator_config(config: &AllocatorConfig) -> bool {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        let mut applied = true;
        if let Some(arena_max) = config.arena_max {
            // SAFETY: mallopt is glibc's thread-safe allocator tunable entry
            // point; M_ARENA_MAX with a positive value has no preconditions.
            if unsafe { libc::mallopt(libc::M_ARENA_MAX, arena_max) } == 0 {
                applied = false;
            }
        }
        if let Some(threshold) = config.mmap_threshold_bytes {
            let value = i32::try_from(threshold).unwrap_or(i32::MAX);
            // SAFETY: mallopt is thread-safe; the value was clamped above to a
            // valid positive byte threshold.
            if unsafe { libc::mallopt(libc::M_MMAP_THRESHOLD, value) } == 0 {
                applied = false;
            }
        }
        applied
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    {
        let _ = config;
        true
    }
}

/// Returns freed allocator pages to the OS. On glibc this is `malloc_trim(0)`;
/// it holds no application locks and returns `true` when pages were released.
/// It is a no-op returning `false` on other platforms.
pub fn trim_allocator() -> bool {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        // SAFETY: malloc_trim(0) is thread-safe and has no preconditions; the
        // caller invokes it without holding application locks.
        unsafe { libc::malloc_trim(0) != 0 }
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    {
        false
    }
}

/// Configuration for the process-wide memory budget.
#[derive(Debug, Clone)]
pub struct MemoryConfig {
    /// Total budget before ratios are applied.
    pub limit_bytes: u64,
    pub soft_ratio: f64,
    pub hard_ratio: f64,
    pub watchdog_ms: u64,
    /// Minimum interval between watchdog `malloc_trim(0)` calls; `0` disables.
    pub trim_interval_ms: u64,
    pub disabled: bool,
}

impl MemoryConfig {
    pub fn from_env() -> Self {
        let disabled = env_truthy("NONODB_MEMORY_DISABLE");
        let detected = effective_total_bytes(detected_total_bytes());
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
        let trim_interval_ms =
            parse_trim_interval_ms(std::env::var("NONODB_MEMORY_TRIM_MS").ok().as_deref());
        Self {
            limit_bytes,
            soft_ratio: soft_ratio.clamp(0.1, 0.99),
            hard_ratio: hard_ratio.clamp(soft_ratio + 0.01, 0.999),
            watchdog_ms: watchdog_ms.clamp(50, 10_000),
            trim_interval_ms,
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

fn parse_trim_interval_ms(raw: Option<&str>) -> u64 {
    match raw.map(str::trim) {
        None | Some("") => DEFAULT_TRIM_INTERVAL_MS,
        Some("0") => 0,
        Some(value) => value
            .parse::<u64>()
            .map(|ms| ms.clamp(MIN_TRIM_INTERVAL_MS, MAX_TRIM_INTERVAL_MS))
            .unwrap_or(DEFAULT_TRIM_INTERVAL_MS),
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
    /// Nanoseconds since `started` of the last sample taken by `check`, or 0
    /// when `check` has not sampled yet.
    last_check_ns: AtomicU64,
    /// Samples actually taken (watchdog + `check` + `check_estimate`).
    /// Observability for probes and tests; it never feeds a decision.
    samples: AtomicU64,
    /// RSS of the last sample, so a burst of small checks does not re-read
    /// `/proc/self/status` each time.
    last_used: AtomicU64,
    /// First sampled anonymous RSS; the idle trim trigger compares to this.
    baseline_used: AtomicU64,
    /// Nanoseconds since `started` of the last watchdog trim, or 0.
    last_trim_ns: AtomicU64,
    /// Successful `malloc_trim(0)` calls (observability, never a decision).
    trims: AtomicU64,
    started: std::time::Instant,
}

impl MemoryBudget {
    pub fn new(config: MemoryConfig) -> Self {
        Self {
            config,
            reserved: AtomicU64::new(0),
            pressure: AtomicU8::new(0),
            last_check_ns: AtomicU64::new(0),
            samples: AtomicU64::new(0),
            last_used: AtomicU64::new(0),
            baseline_used: AtomicU64::new(0),
            last_trim_ns: AtomicU64::new(0),
            trims: AtomicU64::new(0),
            started: std::time::Instant::now(),
        }
    }

    /// Number of RSS samples taken so far. Used by probes and tests to prove
    /// that a hot loop is not re-reading `/proc` on every call.
    pub fn sample_count(&self) -> u64 {
        self.samples.load(Ordering::Relaxed)
    }

    /// Number of watchdog `malloc_trim(0)` calls that released pages.
    pub fn trim_count(&self) -> u64 {
        self.trims.load(Ordering::Relaxed)
    }

    /// Interval between samples taken by `check`.
    fn check_interval_ns(&self) -> u64 {
        let window = self.config.watchdog_ms.clamp(1, CHECK_SAMPLE_INTERVAL_MS);
        window * 1_000_000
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

    /// RSS as of the last sample. Non-zero after the first sampled call, which
    /// both `check` and `check_estimate` guarantee before reading it.
    fn sampled_used_bytes(&self) -> u64 {
        self.last_used.load(Ordering::Relaxed)
    }

    /// Returns an error if `additional` bytes would exceed the hard budget.
    ///
    /// The reserved-bytes accounting stays exact. The RSS side is sampled at
    /// most once per window for the small incremental estimates a scan makes
    /// per shard; an estimate at or above [`CHECK_ESTIMATE_FRESH_BYTES`] still
    /// takes a fresh sample, because that is the case where one stale value
    /// could admit a large allocation.
    pub fn check_estimate(&self, operation: &str, additional: u64) -> Result<()> {
        if self.config.disabled {
            return Ok(());
        }
        if additional >= CHECK_ESTIMATE_FRESH_BYTES {
            self.sample();
        } else {
            self.sample_throttled();
        }
        let used = self.sampled_used_bytes();
        let reserved = self.reserved_bytes();
        let hard = self.config.hard_limit();
        let projected = used.saturating_add(reserved).saturating_add(additional);
        if projected > hard {
            return Err(Error::ResourceExhausted(format!(
                "{operation}: requested {additional} bytes, used {}, limit {hard}",
                used.saturating_add(reserved)
            )));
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
    /// few hundred/thousand documents, and per shard in a scatter: the RSS
    /// sample is rate-limited to one per window instead of one per call. The
    /// pressure it reports is therefore at most one window old.
    pub fn check(&self, operation: &str) -> Result<()> {
        if self.config.disabled {
            return Ok(());
        }
        self.sample_throttled();
        if self.pressure() >= 2 {
            return Err(Error::ResourceExhausted(format!(
                "{operation}: process memory exceeded {} bytes (used {})",
                self.config.hard_limit(),
                self.sampled_used_bytes()
            )));
        }
        Ok(())
    }

    /// Samples at most once per window. The first call in a process always
    /// samples, so a budget that is already exceeded is reported immediately
    /// (`last_check_ns == 0` is the never-sampled sentinel).
    fn sample_throttled(&self) {
        let now = self.started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let interval = self.check_interval_ns();
        loop {
            let last = self.last_check_ns.load(Ordering::Acquire);
            if last != 0 && now.saturating_sub(last) < interval {
                return;
            }
            if self
                .last_check_ns
                .compare_exchange(last, now.max(1), Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.sample();
                return;
            }
        }
    }

    fn sample(&self) {
        if self.config.disabled {
            return;
        }
        self.samples.fetch_add(1, Ordering::Relaxed);
        let used = self.used_bytes();
        self.last_used.store(used, Ordering::Relaxed);
        let _ = self.baseline_used.compare_exchange(
            0,
            used.max(1),
            Ordering::AcqRel,
            Ordering::Relaxed,
        );
        self.pressure
            .store(self.pressure_level(used), Ordering::Relaxed);
    }

    fn pressure_level(&self, used: u64) -> u8 {
        if used >= self.config.hard_limit() {
            2
        } else if used >= self.config.soft_limit() {
            1
        } else {
            0
        }
    }

    /// Whether `used` should trigger a bounded `malloc_trim(0)` pass.
    fn trim_needed(&self, used: u64) -> bool {
        if self.config.trim_interval_ms == 0 || !trim_supported() {
            return false;
        }
        if used >= self.config.soft_limit() {
            return true;
        }
        let baseline = self.baseline_used.load(Ordering::Relaxed);
        baseline > 0 && used.saturating_sub(baseline) >= TRIM_EXCESS_BYTES
    }

    /// One watchdog iteration: sample RSS, and if sufficient free heap has
    /// accumulated, trim it back to the OS at most once per trim interval.
    /// Only the watchdog thread calls this; request paths never block on a
    /// trim pass.
    fn watchdog_tick(&self) {
        self.sample();
        if self.config.disabled || !trim_supported() {
            return;
        }
        let used = self.sampled_used_bytes();
        if !self.trim_needed(used) {
            return;
        }
        let now = self.started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let interval = self.config.trim_interval_ms.saturating_mul(1_000_000);
        let last = self.last_trim_ns.load(Ordering::Acquire);
        if last != 0 && now.saturating_sub(last) < interval {
            return;
        }
        if self
            .last_trim_ns
            .compare_exchange(last, now.max(1), Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        if trim_allocator() {
            self.trims.fetch_add(1, Ordering::Relaxed);
            // Refresh pressure and last_used immediately so request checks
            // observe the returned pages instead of waiting for another tick.
            self.sample();
        }
    }

    fn start_watchdog(budget: &'static Self) {
        if budget.config.disabled || budget.config.watchdog_ms == 0 {
            return;
        }
        let interval = Duration::from_millis(budget.config.watchdog_ms);
        let _ = thread::Builder::new()
            .name("nonodb-memory-watchdog".into())
            .spawn(move || loop {
                budget.watchdog_tick();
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

const fn trim_supported() -> bool {
    cfg!(all(target_os = "linux", target_env = "gnu"))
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

/// Applies the safe fallback when host detection has no answer.
fn effective_total_bytes(detected: u64) -> u64 {
    if detected == 0 {
        FALLBACK_TOTAL_BYTES
    } else {
        detected
    }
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
            trim_interval_ms: 0,
            disabled: false,
        })));
        let error = match budget.reserve("sharded_find", 1024) {
            Ok(_) => panic!("reservation must fail under a tiny budget"),
            Err(error) => error,
        };
        match error {
            Error::ResourceExhausted(message) => {
                assert!(message.contains("sharded_find"));
                assert!(message.contains("1024"));
            }
            other => panic!("unexpected error: {other}"),
        }
        assert_eq!(budget.reserved_bytes(), 0);
    }

    #[test]
    fn cooperative_check_throttles_the_rss_sample() {
        let budget: &'static MemoryBudget = Box::leak(Box::new(MemoryBudget::new(MemoryConfig {
            limit_bytes: 64 * 1024 * 1024 * 1024,
            soft_ratio: 0.75,
            hard_ratio: 0.90,
            watchdog_ms: 250,
            trim_interval_ms: 0,
            disabled: false,
        })));
        assert_eq!(budget.sample_count(), 0);
        // The first call must sample even though the window has just opened, so
        // an already-exceeded budget is still reported on the first check.
        budget.check("first").unwrap();
        assert_eq!(budget.sample_count(), 1);
        for _ in 0..200 {
            budget.check("hot-loop").unwrap();
        }
        // 201 calls before this change meant 201 reads of /proc/self/status.
        assert!(
            budget.sample_count() <= 25,
            "check must throttle RSS sampling, took {} samples for 201 calls",
            budget.sample_count()
        );
    }

    #[test]
    fn throttled_check_still_reports_an_exceeded_budget() {
        let budget: &'static MemoryBudget = Box::leak(Box::new(MemoryBudget::new(MemoryConfig {
            limit_bytes: 1024,
            soft_ratio: 0.7,
            hard_ratio: 0.9,
            watchdog_ms: 250,
            trim_interval_ms: 0,
            disabled: false,
        })));
        // Every call after the first one is answered from the cached pressure.
        for _ in 0..10 {
            assert!(matches!(
                budget.check("sharded_find"),
                Err(Error::ResourceExhausted(_))
            ));
        }
    }

    #[test]
    fn estimate_check_samples_fresh_only_for_large_estimates() {
        let budget: &'static MemoryBudget = Box::leak(Box::new(MemoryBudget::new(MemoryConfig {
            limit_bytes: 64 * 1024 * 1024 * 1024,
            soft_ratio: 0.75,
            hard_ratio: 0.90,
            watchdog_ms: 250,
            trim_interval_ms: 0,
            disabled: false,
        })));
        budget.check_estimate("small", 4096).unwrap();
        assert_eq!(budget.sample_count(), 1);
        for _ in 0..100 {
            budget.check_estimate("small", 4096).unwrap();
        }
        let throttled = budget.sample_count();
        assert!(
            throttled <= 10,
            "small estimates must reuse the sample, took {throttled} for 101 calls"
        );
        // A single estimate big enough to matter always re-samples.
        budget
            .check_estimate("large", CHECK_ESTIMATE_FRESH_BYTES)
            .unwrap();
        assert_eq!(budget.sample_count(), throttled + 1);
    }

    #[test]
    fn unknown_host_total_falls_back_to_a_safe_budget() {
        // macOS has neither cgroup limits nor /proc/meminfo, so detection
        // returns 0; a 0-byte total made `hard_limit()` zero and turned every
        // reservation into `resource_exhausted`.
        assert_eq!(effective_total_bytes(0), FALLBACK_TOTAL_BYTES);
        assert_eq!(FALLBACK_TOTAL_BYTES, 4 * 1024 * 1024 * 1024);
        // A real detection result is preserved unchanged.
        assert_eq!(effective_total_bytes(512 * 1024 * 1024), 512 * 1024 * 1024);
        let config = MemoryConfig {
            limit_bytes: effective_total_bytes(0) * 85 / 100,
            soft_ratio: DEFAULT_SOFT_RATIO,
            hard_ratio: DEFAULT_HARD_RATIO,
            watchdog_ms: 250,
            trim_interval_ms: 0,
            disabled: false,
        };
        assert!(config.hard_limit() >= 3 * 1024 * 1024 * 1024);
    }

    #[test]
    fn config_ratios_are_sane() {
        let config = MemoryConfig {
            limit_bytes: 1000,
            soft_ratio: 0.7,
            hard_ratio: 0.9,
            watchdog_ms: 250,
            trim_interval_ms: 0,
            disabled: false,
        };
        assert_eq!(config.soft_limit(), 700);
        assert_eq!(config.hard_limit(), 900);
    }

    #[test]
    fn allocator_config_parses_optional_overrides() {
        assert_eq!(
            AllocatorConfig::parse(None, None),
            AllocatorConfig::default()
        );
        assert_eq!(
            AllocatorConfig::parse(Some("0"), Some("0")),
            AllocatorConfig::default()
        );
        let config = AllocatorConfig::parse(Some(" 32 "), Some("1M"));
        assert_eq!(config.arena_max, Some(32));
        assert_eq!(config.mmap_threshold_bytes, Some(1024 * 1024));
        let clamped = AllocatorConfig::parse(Some("-2"), Some("1K"));
        assert_eq!(clamped.arena_max, None);
        assert_eq!(
            clamped.mmap_threshold_bytes,
            Some(MIN_MMAP_THRESHOLD_BYTES as usize)
        );
        assert_eq!(
            AllocatorConfig::parse(None, Some("1G")).mmap_threshold_bytes,
            Some(MAX_MMAP_THRESHOLD_BYTES as usize)
        );
        assert_eq!(
            AllocatorConfig::parse(Some("bad"), Some("bogus")),
            AllocatorConfig::default()
        );
    }

    #[test]
    fn trim_interval_defaults_clamps_and_disables() {
        assert_eq!(parse_trim_interval_ms(None), DEFAULT_TRIM_INTERVAL_MS);
        assert_eq!(parse_trim_interval_ms(Some("")), DEFAULT_TRIM_INTERVAL_MS);
        assert_eq!(parse_trim_interval_ms(Some("0")), 0);
        assert_eq!(parse_trim_interval_ms(Some("10")), MIN_TRIM_INTERVAL_MS);
        assert_eq!(parse_trim_interval_ms(Some("999999")), MAX_TRIM_INTERVAL_MS);
        assert_eq!(
            parse_trim_interval_ms(Some("bad")),
            DEFAULT_TRIM_INTERVAL_MS
        );
    }

    #[test]
    fn trim_needed_uses_soft_pressure_or_excess_over_baseline() {
        let budget = MemoryBudget::new(MemoryConfig {
            limit_bytes: 10 * 1024 * 1024,
            soft_ratio: 0.75,
            hard_ratio: 0.90,
            watchdog_ms: 250,
            trim_interval_ms: DEFAULT_TRIM_INTERVAL_MS,
            disabled: false,
        });
        budget.baseline_used.store(1024, Ordering::Relaxed);
        assert!(!budget.trim_needed(2048));
        if trim_supported() {
            assert!(budget.trim_needed(1024 + TRIM_EXCESS_BYTES));
            assert!(budget.trim_needed(budget.config.soft_limit()));
        } else {
            assert!(!budget.trim_needed(u64::MAX));
        }
        let disabled = MemoryBudget::new(MemoryConfig {
            limit_bytes: 10 * 1024 * 1024,
            soft_ratio: 0.75,
            hard_ratio: 0.90,
            watchdog_ms: 250,
            trim_interval_ms: 0,
            disabled: false,
        });
        disabled.baseline_used.store(1024, Ordering::Relaxed);
        assert!(!disabled.trim_needed(10 * 1024 * 1024));
    }
}
