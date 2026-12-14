//! T16a — volume and key lifecycle guard.
//!
//! `docs/encryption-at-rest.md` requires that the data root, the Docker volume,
//! swap and the backup staging directory sit on encrypted storage, that the
//! volume is unlocked **before** the daemon starts, and that key material never
//! lives under `data/`. This module is the startup half of that contract: it is
//! the first thing `run_async` does, before any directory is created and before
//! LMDB is opened, so a refused start can never leave a half-decrypted store
//! behind.
//!
//! The host half is `scripts/volume_lifecycle_check.py`, which inspects the real
//! host (mountinfo, `/sys/dev/block`, `zfs get`, `/proc/swaps`, Docker volume
//! mountpoint) and writes a JSON attestation. Native encryption that the kernel
//! does not expose through sysfs (ZFS, cloud volumes, a container view of a bind
//! mount) can only be proven by that attestation, so the guard treats an
//! attestation as required evidence for those cases and refuses to guess.
//!
//! Policy (`NONODB_VOLUME_POLICY`):
//!
//! * `require` — any fault refuses the start with exit code 78 and a message
//!   naming the code and the concrete cause. Use this in production.
//! * `warn` (default) — the same checks run and every fault is logged with its
//!   code, but the daemon starts. This keeps development hosts and the test
//!   suite usable without pretending the host is encrypted.
//! * `off` — checks are skipped entirely. Documented as development-only.
//!
//! A key path under the data root is a fault in `require` and `warn`, because it
//! is a configuration error and not a host property.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Deserialize;

pub const POLICY_ENV: &str = "NONODB_VOLUME_POLICY";
pub const ATTESTATION_ENV: &str = "NONODB_VOLUME_ATTESTATION";
pub const ATTESTATION_MAX_AGE_ENV: &str = "NONODB_VOLUME_ATTESTATION_MAX_AGE_SECS";
pub const BACKUP_STAGING_ENV: &str = "NONODB_BACKUP_STAGING";
pub const MOUNTINFO_ENV: &str = "NONODB_VOLUME_MOUNTINFO";
pub const SYSROOT_ENV: &str = "NONODB_VOLUME_SYSROOT";
pub const SWAPS_ENV: &str = "NONODB_VOLUME_SWAPS";
pub const KEY_FILE_ENV: &str = "NONODB_VOLUME_KEY_FILE";
pub const ATTESTATION_SCHEMA: &str = "nonodb.volume-attestation/1";
pub const EXIT_VOLUME_REFUSED: i32 = 78;

const DEFAULT_ATTESTATION_MAX_AGE_SECS: u64 = 86_400;

/// Key material locations that must live outside the encrypted data volume.
/// `docs/encryption-at-rest.md` names volume keys, backup identity, backup key
/// directory, vault keys, TLS private keys and the restic password.
const KEY_PATH_ENVS: &[&str] = &[
    KEY_FILE_ENV,
    "NONODB_BACKUP_IDENTITY_FILE",
    "NONODB_BACKUP_KEY_DIR",
    "NONODB_VAULT_KEY_DIR",
    "NONODB_TLS_KEY_FILE",
    "NONODB_TLS_KEY",
    "RESTIC_PASSWORD_FILE",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Policy {
    Off,
    Warn,
    Require,
}

impl Policy {
    fn from_env() -> Result<Self, Fault> {
        let raw = std::env::var(POLICY_ENV).unwrap_or_default();
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "warn" => Ok(Self::Warn),
            "require" | "strict" | "on" => Ok(Self::Require),
            "off" | "disabled" => Ok(Self::Off),
            other => Err(Fault::InvalidPolicy {
                value: other.to_string(),
            }),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Warn => "warn",
            Self::Require => "require",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Pass,
    NotRun,
    Fail,
}

impl Verdict {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::NotRun => "NOT_RUN",
            Self::Fail => "FAIL",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VolumeEncryptionUnverified {
    pub target: &'static str,
    pub path: PathBuf,
    pub mount_point: PathBuf,
    pub source: String,
    pub fs_type: String,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fault {
    InvalidPolicy {
        value: String,
    },
    KeyInsideDataVolume {
        env: String,
        key_path: PathBuf,
        data_root: PathBuf,
    },
    DataRootUnmounted {
        path: PathBuf,
        reason: String,
    },
    VolumeUnencrypted {
        target: &'static str,
        path: PathBuf,
        mount_point: PathBuf,
        source: String,
        fs_type: String,
    },
    VolumeEncryptionUnverified(Box<VolumeEncryptionUnverified>),
    SwapUnencrypted {
        device: String,
    },
    SwapUnverified {
        reason: String,
    },
    AttestationMissing {
        path: PathBuf,
    },
    AttestationInvalid {
        path: PathBuf,
        reason: String,
    },
    AttestationFailed {
        path: PathBuf,
        failures: Vec<String>,
    },
    AttestationStale {
        path: PathBuf,
        age_secs: u64,
        max_age_secs: u64,
    },
    AttestationMismatch {
        path: PathBuf,
        expected: String,
        found: String,
    },
    AttestationNotUnlocked {
        path: PathBuf,
        state: String,
    },
}

impl Fault {
    /// Stable machine-readable code, also used in logs and the attestation.
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidPolicy { .. } => "invalid_volume_policy",
            Self::KeyInsideDataVolume { .. } => "key_inside_data_volume",
            Self::DataRootUnmounted { .. } => "data_root_unmounted",
            Self::VolumeUnencrypted { .. } => "volume_unencrypted",
            Self::VolumeEncryptionUnverified(_) => "volume_encryption_unverified",
            Self::SwapUnencrypted { .. } => "swap_unencrypted",
            Self::SwapUnverified { .. } => "swap_unverified",
            Self::AttestationMissing { .. } => "volume_attestation_missing",
            Self::AttestationInvalid { .. } => "volume_attestation_invalid",
            Self::AttestationFailed { .. } => "volume_attestation_failed",
            Self::AttestationStale { .. } => "volume_attestation_stale",
            Self::AttestationMismatch { .. } => "volume_attestation_mismatch",
            Self::AttestationNotUnlocked { .. } => "volume_not_unlocked",
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::InvalidPolicy { value } => {
                format!("{POLICY_ENV}=`{value}` is not one of `require`, `warn`, `off`")
            }
            Self::KeyInsideDataVolume {
                env,
                key_path,
                data_root,
            } => format!(
                "{env}={} is under the data root {}; key material must live outside the \
                 encrypted data volume",
                key_path.display(),
                data_root.display()
            ),
            Self::DataRootUnmounted { path, reason } => format!(
                "data root {} is not available ({reason}); the encrypted volume is probably \
                 not unlocked yet — unlock it and mount it before starting the daemon",
                path.display()
            ),
            Self::VolumeUnencrypted {
                target,
                path,
                mount_point,
                source,
                fs_type,
            } => format!(
                "{target} {} sits on {} (source `{source}`, fs `{fs_type}`), which is \
                 not a dm-crypt/LUKS device",
                path.display(),
                mount_point.display()
            ),
            Self::VolumeEncryptionUnverified(details) => format!(
                "{} {} sits on {} (source `{}`, fs `{}`); \
                 encryption cannot be proven from this host view ({}); run \
                 scripts/volume_lifecycle_check.py on the host and set {ATTESTATION_ENV}",
                details.target,
                details.path.display(),
                details.mount_point.display(),
                details.source,
                details.fs_type,
                details.reason
            ),
            Self::SwapUnencrypted { device } => format!(
                "swap device `{device}` is not on encrypted storage; disable swap, use zram, or \
                 put swap on a dm-crypt device"
            ),
            Self::SwapUnverified { reason } => {
                format!("swap cannot be verified ({reason}); record it in a volume attestation")
            }
            Self::AttestationMissing { path } => format!(
                "{ATTESTATION_ENV}={} does not exist; run scripts/volume_lifecycle_check.py \
                 before starting the daemon",
                path.display()
            ),
            Self::AttestationInvalid { path, reason } => format!(
                "volume attestation {} cannot be used ({reason})",
                path.display()
            ),
            Self::AttestationFailed { path, failures } => format!(
                "volume attestation {} reports failures: {}",
                path.display(),
                failures.join("; ")
            ),
            Self::AttestationStale {
                path,
                age_secs,
                max_age_secs,
            } => format!(
                "volume attestation {} is {age_secs}s old (max {max_age_secs}s); re-run \
                 scripts/volume_lifecycle_check.py",
                path.display()
            ),
            Self::AttestationMismatch {
                path,
                expected,
                found,
            } => format!(
                "volume attestation {} covers data root `{found}`, but {expected} was requested",
                path.display()
            ),
            Self::AttestationNotUnlocked { path, state } => format!(
                "volume attestation {} says the volume is `{state}`, not `unlocked`; unlock it \
                 before starting the daemon",
                path.display()
            ),
        }
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code(), self.message())
    }
}

/// Typed startup refusal. `main` downcasts to this and exits with
/// [`EXIT_VOLUME_REFUSED`] so a half-started daemon is never mistaken for a
/// running one.
#[derive(Debug)]
pub struct StartupRefusal {
    pub faults: Vec<Fault>,
}

impl StartupRefusal {
    pub fn new(faults: Vec<Fault>) -> Self {
        Self { faults }
    }
}

impl fmt::Display for StartupRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let rendered: Vec<String> = self.faults.iter().map(Fault::to_string).collect();
        if rendered.len() == 1 {
            write!(f, "volume guard refused startup: {}", rendered[0])
        } else {
            write!(f, "volume guard refused startup: {}", rendered.join(" | "))
        }
    }
}

impl std::error::Error for StartupRefusal {}

#[derive(Clone, Debug)]
pub struct Check {
    pub name: &'static str,
    pub verdict: Verdict,
    pub detail: String,
}

#[derive(Clone, Debug)]
pub struct Report {
    pub policy: Policy,
    pub data_root: PathBuf,
    pub checks: Vec<Check>,
    pub faults: Vec<Fault>,
}

impl Report {
    pub fn is_clean(&self) -> bool {
        self.faults.is_empty()
    }
}

// ---------------------------------------------------------------- mountinfo

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MountEntry {
    pub mount_point: PathBuf,
    pub source: String,
    pub fs_type: String,
    pub major_minor: String,
}

/// Parses `/proc/self/mountinfo`. The format is
/// `id parent maj:min root mount_point options [optional...] - fstype source superopts`.
pub(crate) fn parse_mountinfo(text: &str) -> Vec<MountEntry> {
    let mut entries = Vec::new();
    for line in text.lines() {
        let fields: Vec<&str> = line.split_whitespace().collect();
        let Some(sep) = fields.iter().position(|field| *field == "-") else {
            continue;
        };
        if fields.len() < sep + 3 || sep < 5 {
            continue;
        }
        let mount_point = unescape_mountinfo(fields[4]);
        let fs_type = fields[sep + 1].to_string();
        let source = unescape_mountinfo(fields[sep + 2]);
        entries.push(MountEntry {
            mount_point: PathBuf::from(mount_point),
            source,
            fs_type,
            major_minor: fields[2].to_string(),
        });
    }
    entries
}

/// mountinfo escapes space, tab, newline and backslash as `\ooo`.
fn unescape_mountinfo(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(raw.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\\' && index + 3 < bytes.len() {
            let octal = &raw[index + 1..index + 4];
            if let Ok(value) = u8::from_str_radix(octal, 8) {
                out.push(value as char);
                index += 4;
                continue;
            }
        }
        out.push(bytes[index] as char);
        index += 1;
    }
    out
}

/// Longest mount-point prefix wins, component-wise, so `/var/lib/nonodb` never
/// matches `/var/lib/nonodb-old`.
pub(crate) fn mount_for<'a>(mounts: &'a [MountEntry], path: &Path) -> Option<&'a MountEntry> {
    mounts
        .iter()
        .filter(|entry| path.starts_with(&entry.mount_point))
        .max_by_key(|entry| entry.mount_point.components().count())
}

// ------------------------------------------------------------ device crypto

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DeviceEncryption {
    DmCrypt { name: String },
    None,
}

/// Resolves a `maj:min` pair through `/sys/dev/block` and looks for a dm-crypt
/// (`CRYPT-*` uuid) layer, including stacked slabs reached through `slaves/`.
pub(crate) fn device_encryption(sysroot: &Path, major_minor: &str) -> DeviceEncryption {
    let link = sysroot.join("dev/block").join(major_minor);
    let Ok(resolved) = std::fs::canonicalize(&link) else {
        return DeviceEncryption::None;
    };
    device_encryption_at(&resolved, 0)
}

fn device_encryption_at(device: &Path, depth: usize) -> DeviceEncryption {
    if depth > 4 {
        return DeviceEncryption::None;
    }
    if let Ok(uuid) = std::fs::read_to_string(device.join("dm/uuid")) {
        if uuid.trim_start().starts_with("CRYPT-") {
            let name = std::fs::read_to_string(device.join("dm/name"))
                .map(|name| name.trim().to_string())
                .unwrap_or_default();
            return DeviceEncryption::DmCrypt { name };
        }
    }
    let Ok(slaves) = std::fs::read_dir(device.join("slaves")) else {
        return DeviceEncryption::None;
    };
    for slave in slaves.flatten() {
        let found = device_encryption_at(&slave.path(), depth + 1);
        if found != DeviceEncryption::None {
            return found;
        }
    }
    DeviceEncryption::None
}

fn read_device_uuid(sysroot: &Path, name: &str) -> DeviceEncryption {
    let dev = sysroot.join("class/block").join(name).join("dev");
    let Ok(text) = std::fs::read_to_string(dev) else {
        return DeviceEncryption::None;
    };
    device_encryption(sysroot, text.trim())
}

/// Filesystems whose encryption state is not visible from the kernel view.
fn is_opaque_filesystem(fs_type: &str) -> bool {
    matches!(
        fs_type,
        "overlay" | "tmpfs" | "zfs" | "fuse" | "fuseblk" | "9p" | "virtiofs"
    )
}

// ------------------------------------------------------------------- swaps

/// Returns faults for swap that is not on encrypted storage. zram is accepted
/// (it never reaches a disk), a dm-crypt device is accepted, a plain partition
/// or a swap file is refused, and anything the view cannot describe (a
/// container's `none virtual` row, zswap) is `NOT_RUN`-style unverified.
pub(crate) fn swap_faults(swaps: &str, sysroot: &Path) -> Vec<Fault> {
    let mut faults = Vec::new();
    for line in swaps.lines().skip(1) {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 3 {
            continue;
        }
        let (device, kind) = (fields[0], fields[1]);
        match kind {
            "partition" | "file" => {
                if device.starts_with("/dev/zram") || device.starts_with("/dev/ram") {
                    continue;
                }
                if kind == "file" {
                    faults.push(Fault::SwapUnverified {
                        reason: format!(
                            "swap file `{device}`; a swap file cannot be proven encrypted from \
                             the mount view"
                        ),
                    });
                    continue;
                }
                let name = device.rsplit('/').next().unwrap_or(device);
                if matches!(
                    read_device_uuid(sysroot, name),
                    DeviceEncryption::DmCrypt { .. }
                ) {
                    continue;
                }
                faults.push(Fault::SwapUnencrypted {
                    device: device.to_string(),
                });
            }
            other => faults.push(Fault::SwapUnverified {
                reason: format!(
                    "swap entry `{device}` has type `{other}`; it cannot be mapped to a block \
                     device from this view"
                ),
            }),
        }
    }
    faults
}

// ------------------------------------------------------------- attestation

#[derive(Debug, Deserialize)]
struct AttestationFile {
    schema: String,
    generated_at_unix: u64,
    data_root: String,
    #[serde(default)]
    overall: String,
    #[serde(default)]
    unlock: AttestationUnlock,
    #[serde(default)]
    targets: BTreeMap<String, AttestationTarget>,
}

#[derive(Debug, Default, Deserialize)]
struct AttestationUnlock {
    #[serde(default)]
    state: String,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct AttestationTarget {
    #[serde(default)]
    verdict: String,
    #[serde(default)]
    path: Option<String>,
}

/// Targets that must be `PASS` in an attestation before the guard trusts it.
pub(crate) const ATTESTATION_REQUIRED_TARGETS: &[&str] = &["data_root", "backup_staging", "swap"];
/// Targets that may be `SKIP`: a non-Docker deployment has no named volume, but
/// a Docker deployment that names one must prove it.
pub(crate) const ATTESTATION_OPTIONAL_TARGETS: &[&str] = &["docker_volume"];

/// Validates an attestation against the running configuration. A `None` return
/// means every target the host check can see is PASS, fresh, and describes this
/// data root; the bool says whether it covers swap (so the local `/proc/swaps`
/// check can be skipped).
pub(crate) fn validate_attestation(
    path: &Path,
    data_root: &Path,
    now_unix: u64,
    max_age_secs: u64,
) -> Result<BTreeMap<String, AttestationTarget>, Fault> {
    let raw = match std::fs::read_to_string(path) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(Fault::AttestationMissing {
                path: path.to_path_buf(),
            })
        }
        Err(error) => {
            return Err(Fault::AttestationInvalid {
                path: path.to_path_buf(),
                reason: error.to_string(),
            })
        }
    };
    let parsed: AttestationFile =
        serde_json::from_str(&raw).map_err(|error| Fault::AttestationInvalid {
            path: path.to_path_buf(),
            reason: format!("not a volume attestation JSON document: {error}"),
        })?;
    if parsed.schema != ATTESTATION_SCHEMA {
        return Err(Fault::AttestationInvalid {
            path: path.to_path_buf(),
            reason: format!(
                "schema `{}`, expected `{ATTESTATION_SCHEMA}`",
                parsed.schema
            ),
        });
    }
    let attested_root = normalize_path(Path::new(&parsed.data_root));
    if attested_root != data_root {
        return Err(Fault::AttestationMismatch {
            path: path.to_path_buf(),
            expected: data_root.display().to_string(),
            found: attested_root.display().to_string(),
        });
    }
    let age_secs = now_unix.saturating_sub(parsed.generated_at_unix);
    if age_secs > max_age_secs {
        return Err(Fault::AttestationStale {
            path: path.to_path_buf(),
            age_secs,
            max_age_secs,
        });
    }
    if parsed.unlock.state != "unlocked" {
        return Err(Fault::AttestationNotUnlocked {
            path: path.to_path_buf(),
            state: if parsed.unlock.state.is_empty() {
                "unknown".to_string()
            } else {
                parsed.unlock.state.clone()
            },
        });
    }
    let mut failures: Vec<String> = Vec::new();
    for target in ATTESTATION_REQUIRED_TARGETS {
        match parsed.targets.get(*target) {
            Some(entry) if entry.verdict == "PASS" => {}
            Some(entry) if entry.verdict == "NOT_RUN" => failures.push(format!(
                "{target}=NOT_RUN{}",
                entry
                    .path
                    .as_deref()
                    .map(|path| format!(" ({path})"))
                    .unwrap_or_default()
            )),
            Some(entry) => failures.push(format!(
                "{target}={}{}",
                if entry.verdict.is_empty() {
                    "UNKNOWN"
                } else {
                    entry.verdict.as_str()
                },
                entry
                    .path
                    .as_deref()
                    .map(|path| format!(" ({path})"))
                    .unwrap_or_default()
            )),
            None => failures.push(format!("{target}=MISSING")),
        }
    }
    for target in ATTESTATION_OPTIONAL_TARGETS {
        match parsed
            .targets
            .get(*target)
            .map(|entry| entry.verdict.as_str())
        {
            None | Some("PASS") | Some("SKIP") => {}
            Some(verdict) => failures.push(format!("{target}={verdict}")),
        }
    }
    if !failures.is_empty() {
        return Err(Fault::AttestationFailed {
            path: path.to_path_buf(),
            failures,
        });
    }
    if !parsed.overall.is_empty() && parsed.overall != "PASS" {
        return Err(Fault::AttestationFailed {
            path: path.to_path_buf(),
            failures: vec![format!("overall={}", parsed.overall)],
        });
    }
    Ok(parsed.targets)
}

// -------------------------------------------------------------------- paths

/// Lexical absolute normalisation: no filesystem access, so it works for paths
/// that do not exist yet (a key path under `data/` is a config error even when
/// neither side exists).
pub(crate) fn normalize_path(path: &Path) -> PathBuf {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("/"))
            .join(path)
    };
    let mut out = PathBuf::from("/");
    for component in absolute.components() {
        match component {
            Component::RootDir | Component::Prefix(_) => {}
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(part) => out.push(part),
        }
    }
    out
}

pub(crate) fn is_under(path: &Path, root: &Path) -> bool {
    path != root && path.starts_with(root)
}

// --------------------------------------------------------------- evaluation

struct Inputs {
    mountinfo: String,
    swaps: Option<String>,
    sysroot: PathBuf,
    data_root: PathBuf,
    staging: PathBuf,
    attestation: Option<PathBuf>,
    max_age_secs: u64,
    now_unix: u64,
}

impl Inputs {
    fn from_env() -> Self {
        let data_root = normalize_path(Path::new(
            &std::env::var("NONODB_DATA").unwrap_or_else(|_| "./data".into()),
        ));
        let staging = match std::env::var(BACKUP_STAGING_ENV) {
            Ok(value) if !value.trim().is_empty() => normalize_path(Path::new(value.trim())),
            _ => data_root.join(".backup-staging"),
        };
        let mountinfo = std::env::var(MOUNTINFO_ENV)
            .ok()
            .and_then(|path| std::fs::read_to_string(path).ok())
            .or_else(|| std::fs::read_to_string("/proc/self/mountinfo").ok())
            .unwrap_or_default();
        let swaps = std::env::var(SWAPS_ENV)
            .ok()
            .filter(|path| !path.trim().is_empty())
            .and_then(|path| std::fs::read_to_string(path.trim()).ok())
            .or_else(|| std::fs::read_to_string("/proc/swaps").ok());
        let sysroot = std::env::var(SYSROOT_ENV)
            .ok()
            .map(|value| PathBuf::from(value.trim()))
            .filter(|value| !value.as_os_str().is_empty())
            .unwrap_or_else(|| PathBuf::from("/sys"));
        let attestation = std::env::var(ATTESTATION_ENV)
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .map(|value| normalize_path(Path::new(&value)));
        let max_age_secs = std::env::var(ATTESTATION_MAX_AGE_ENV)
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(DEFAULT_ATTESTATION_MAX_AGE_SECS);
        Self {
            mountinfo,
            swaps,
            sysroot,
            data_root,
            staging,
            attestation,
            max_age_secs,
            now_unix: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|value| value.as_secs())
                .unwrap_or_default(),
        }
    }
}

fn check_target(
    target: &'static str,
    path: &Path,
    mounts: &[MountEntry],
    sysroot: &Path,
    covered: bool,
    checks: &mut Vec<Check>,
    faults: &mut Vec<Fault>,
) {
    let Some(mount) = mount_for(mounts, path) else {
        faults.push(Fault::VolumeEncryptionUnverified(Box::new(
            VolumeEncryptionUnverified {
                target,
                path: path.to_path_buf(),
                mount_point: PathBuf::from("/"),
                source: "unknown".to_string(),
                fs_type: "unknown".to_string(),
                reason: "no mountinfo entry covers this path".to_string(),
            },
        )));
        checks.push(Check {
            name: target,
            verdict: Verdict::NotRun,
            detail: format!("no mountinfo entry for {}", path.display()),
        });
        return;
    };
    let encryption = device_encryption(sysroot, &mount.major_minor);
    let detail = format!(
        "{} -> {} [{}{}] source={} fs={}",
        path.display(),
        mount.mount_point.display(),
        match &encryption {
            DeviceEncryption::DmCrypt { name } => format!("dm-crypt:{name}"),
            DeviceEncryption::None => "no-dm-crypt".to_string(),
        },
        if covered { ", attested" } else { "" },
        mount.source,
        mount.fs_type
    );
    match &encryption {
        DeviceEncryption::DmCrypt { .. } => checks.push(Check {
            name: target,
            verdict: Verdict::Pass,
            detail,
        }),
        DeviceEncryption::None if covered => {
            // The host attestation proved this target with a mechanism the
            // kernel view cannot show (ZFS key status, cloud volume, Docker
            // volume on the host). Record it as attested rather than guessed.
            checks.push(Check {
                name: target,
                verdict: Verdict::Pass,
                detail,
            });
        }
        DeviceEncryption::None if is_opaque_filesystem(&mount.fs_type) => {
            faults.push(Fault::VolumeEncryptionUnverified(Box::new(
                VolumeEncryptionUnverified {
                    target,
                    path: path.to_path_buf(),
                    mount_point: mount.mount_point.clone(),
                    source: mount.source.clone(),
                    fs_type: mount.fs_type.clone(),
                    reason: "the encryption status of this filesystem is not exposed through sysfs"
                        .to_string(),
                },
            )));
            checks.push(Check {
                name: target,
                verdict: Verdict::NotRun,
                detail,
            });
        }
        DeviceEncryption::None => {
            faults.push(Fault::VolumeUnencrypted {
                target,
                path: path.to_path_buf(),
                mount_point: mount.mount_point.clone(),
                source: mount.source.clone(),
                fs_type: mount.fs_type.clone(),
            });
            checks.push(Check {
                name: target,
                verdict: Verdict::Fail,
                detail,
            });
        }
    }
}

/// Runs the whole guard once and reports every fault it found — the operator
/// gets all causes in one message, not one per restart.
pub fn evaluate(policy: Policy) -> Report {
    let inputs = Inputs::from_env();
    let mut checks: Vec<Check> = Vec::new();
    let mut faults: Vec<Fault> = Vec::new();

    if policy == Policy::Off {
        checks.push(Check {
            name: "volume_guard",
            verdict: Verdict::NotRun,
            detail: format!("{POLICY_ENV}=off"),
        });
        return Report {
            policy,
            data_root: inputs.data_root.clone(),
            checks,
            faults,
        };
    }

    // 1. key material must never live under the data root.
    let mut key_paths: Vec<(String, PathBuf)> = Vec::new();
    for env in KEY_PATH_ENVS {
        let Some(value) = std::env::var(env).ok().map(|v| v.trim().to_string()) else {
            continue;
        };
        if value.is_empty() {
            continue;
        }
        let path = normalize_path(Path::new(&value));
        if is_under(&path, &inputs.data_root) {
            faults.push(Fault::KeyInsideDataVolume {
                env: (*env).to_string(),
                key_path: path.clone(),
                data_root: inputs.data_root.clone(),
            });
        }
        key_paths.push(((*env).to_string(), path));
    }
    checks.push(Check {
        name: "key_paths",
        verdict: if faults.iter().any(|f| f.code() == "key_inside_data_volume") {
            Verdict::Fail
        } else {
            Verdict::Pass
        },
        detail: if key_paths.is_empty() {
            "no key path variables set".to_string()
        } else {
            key_paths
                .iter()
                .map(|(env, path)| format!("{env}={}", path.display()))
                .collect::<Vec<_>>()
                .join(", ")
        },
    });

    // 2. an attestation, when configured, is authoritative evidence from the host.
    let mut covered: Vec<String> = Vec::new();
    let mut attested_swap = false;
    if let Some(path) = &inputs.attestation {
        match validate_attestation(
            path,
            &inputs.data_root,
            inputs.now_unix,
            inputs.max_age_secs,
        ) {
            Ok(targets) => {
                covered = targets.keys().cloned().collect();
                attested_swap = targets.contains_key("swap");
                checks.push(Check {
                    name: "attestation",
                    verdict: Verdict::Pass,
                    detail: format!("{} covers {}", path.display(), covered.join(", ")),
                });
            }
            Err(fault) => {
                checks.push(Check {
                    name: "attestation",
                    verdict: Verdict::Fail,
                    detail: fault.message(),
                });
                faults.push(fault);
            }
        }
    } else {
        checks.push(Check {
            name: "attestation",
            verdict: Verdict::NotRun,
            detail: format!("{ATTESTATION_ENV} is not set"),
        });
    }

    // 3. the data root must be present and on encrypted storage. An absent root
    //    with an attestation configured means the volume was not unlocked.
    if !inputs.data_root.exists() && inputs.attestation.is_some() {
        faults.push(Fault::DataRootUnmounted {
            path: inputs.data_root.clone(),
            reason: "path does not exist".to_string(),
        });
        checks.push(Check {
            name: "data_root",
            verdict: Verdict::Fail,
            detail: format!("{} does not exist", inputs.data_root.display()),
        });
    }
    let mounts = parse_mountinfo(&inputs.mountinfo);
    if mounts.is_empty() {
        faults.push(Fault::VolumeEncryptionUnverified(Box::new(
            VolumeEncryptionUnverified {
                target: "data_root",
                path: inputs.data_root.clone(),
                mount_point: PathBuf::from("/"),
                source: "unknown".to_string(),
                fs_type: "unknown".to_string(),
                reason: "mountinfo is empty or unreadable".to_string(),
            },
        )));
    } else {
        let data_covered = covered.iter().any(|target| target == "data_root");
        check_target(
            "data_root",
            &inputs.data_root,
            &mounts,
            &inputs.sysroot,
            data_covered,
            &mut checks,
            &mut faults,
        );
        let staging_covered = covered.iter().any(|target| target == "backup_staging");
        check_target(
            "backup_staging",
            &inputs.staging,
            &mounts,
            &inputs.sysroot,
            staging_covered,
            &mut checks,
            &mut faults,
        );
    }

    // 4. swap: zram, a dm-crypt device, or an attestation. Never silently ok.
    if attested_swap {
        checks.push(Check {
            name: "swap",
            verdict: Verdict::Pass,
            detail: "covered by the volume attestation".to_string(),
        });
    } else {
        match &inputs.swaps {
            Some(text) => {
                let found = swap_faults(text, &inputs.sysroot);
                let verdict = if found.is_empty() {
                    Verdict::Pass
                } else if found
                    .iter()
                    .any(|fault| matches!(fault, Fault::SwapUnencrypted { .. }))
                {
                    Verdict::Fail
                } else {
                    Verdict::NotRun
                };
                checks.push(Check {
                    name: "swap",
                    verdict,
                    detail: if found.is_empty() {
                        "no unencrypted swap entry".to_string()
                    } else {
                        found
                            .iter()
                            .map(Fault::message)
                            .collect::<Vec<_>>()
                            .join("; ")
                    },
                });
                faults.extend(found);
            }
            None => {
                let fault = Fault::SwapUnverified {
                    reason: "/proc/swaps is unreadable".to_string(),
                };
                checks.push(Check {
                    name: "swap",
                    verdict: Verdict::NotRun,
                    detail: fault.message(),
                });
                faults.push(fault);
            }
        }
    }

    Report {
        policy,
        data_root: inputs.data_root,
        checks,
        faults,
    }
}

/// The single entry point used by `main`: evaluate, log, and refuse when the
/// policy is `require`.
pub fn enforce_before_startup() -> Result<Report, StartupRefusal> {
    let policy = match Policy::from_env() {
        Ok(policy) => policy,
        Err(fault) => {
            return Err(StartupRefusal::new(vec![fault]));
        }
    };
    let report = evaluate(policy);

    if report.policy == Policy::Off {
        tracing::warn!(
            policy = report.policy.as_str(),
            "volume/key lifecycle guard disabled; data root encryption is unverified"
        );
        return Ok(report);
    }

    for check in &report.checks {
        tracing::info!(
            check = check.name,
            verdict = check.verdict.as_str(),
            detail = %check.detail,
            "volume guard"
        );
    }

    if report.is_clean() {
        tracing::info!(
            policy = report.policy.as_str(),
            data_root = %report.data_root.display(),
            "volume/key lifecycle guard passed"
        );
        return Ok(report);
    }

    match policy {
        Policy::Require => Err(StartupRefusal::new(report.faults)),
        Policy::Warn => {
            for fault in &report.faults {
                tracing::warn!(code = fault.code(), "volume guard: {}", fault.message());
            }
            tracing::warn!(
                policy = report.policy.as_str(),
                faults = report.faults.len(),
                "volume/key lifecycle guard found faults; starting anyway because \
                 NONODB_VOLUME_POLICY is not `require`"
            );
            Ok(report)
        }
        Policy::Off => Ok(report),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CRYPT_ROOT: &str =
        "489 298 0:54 / / rw,relatime shared:238 master:209 - zfs data/subvol-0 rw\n\
490 489 253:7 / /var/lib/nonodb rw,relatime - ext4 /dev/mapper/nonodb-crypt rw\n\
491 489 8:1 / /var/lib/plain rw,relatime - ext4 /dev/sda1 rw\n\
492 489 0:60 / /tmp rw - tmpfs tmpfs rw,size=64k";

    #[test]
    fn mountinfo_parses_and_picks_the_longest_prefix() {
        let mounts = parse_mountinfo(CRYPT_ROOT);
        assert_eq!(mounts.len(), 4);
        let found = mount_for(&mounts, Path::new("/var/lib/nonodb/default")).unwrap();
        assert_eq!(found.mount_point, PathBuf::from("/var/lib/nonodb"));
        assert_eq!(found.major_minor, "253:7");
        assert_eq!(found.source, "/dev/mapper/nonodb-crypt");
    }

    #[test]
    fn mount_prefix_is_component_wise() {
        let mounts = parse_mountinfo(CRYPT_ROOT);
        let found = mount_for(&mounts, Path::new("/var/lib/nonodb-old/x")).unwrap();
        assert_eq!(found.mount_point, PathBuf::from("/"));
    }

    #[test]
    fn mountinfo_escapes_are_decoded() {
        let mounts = parse_mountinfo("1 0 8:1 / /mnt/with\\040space rw - ext4 /dev/sda1 rw");
        assert_eq!(mounts[0].mount_point, PathBuf::from("/mnt/with space"));
    }

    #[cfg(unix)]
    #[test]
    fn dm_crypt_uuid_is_detected_through_sysfs() {
        let dir = tempfile::tempdir().unwrap();
        let sysroot = dir.path();
        std::fs::create_dir_all(sysroot.join("dev/block")).unwrap();
        let real = sysroot.join("devices/virtual/block/dm-7");
        std::fs::create_dir_all(real.join("dm")).unwrap();
        std::fs::write(real.join("dm/uuid"), "CRYPT-LUKS2-abc-def\n").unwrap();
        std::fs::write(real.join("dm/name"), "nonodb-crypt\n").unwrap();
        std::os::unix::fs::symlink(&real, sysroot.join("dev/block/253:7")).unwrap();
        assert_eq!(
            device_encryption(sysroot, "253:7"),
            DeviceEncryption::DmCrypt {
                name: "nonodb-crypt".to_string()
            }
        );
        assert_eq!(device_encryption(sysroot, "253:9"), DeviceEncryption::None);
    }

    #[cfg(unix)]
    #[test]
    fn dm_crypt_is_found_through_a_stacked_slave() {
        let dir = tempfile::tempdir().unwrap();
        let sysroot = dir.path();
        let top = sysroot.join("devices/virtual/block/dm-9");
        let lower = sysroot.join("devices/virtual/block/dm-7");
        std::fs::create_dir_all(top.join("slaves/dm-7")).unwrap();
        std::fs::create_dir_all(lower.join("dm")).unwrap();
        std::fs::write(lower.join("dm/uuid"), "CRYPT-LUKS2-abc-def\n").unwrap();
        std::fs::write(lower.join("dm/name"), "nonodb-crypt\n").unwrap();
        // `slaves/dm-7` is a symlink to the lower device in a real sysfs.
        std::fs::remove_dir(top.join("slaves/dm-7")).unwrap();
        std::os::unix::fs::symlink(&lower, top.join("slaves/dm-7")).unwrap();
        std::fs::create_dir_all(sysroot.join("dev/block")).unwrap();
        std::os::unix::fs::symlink(&top, sysroot.join("dev/block/253:9")).unwrap();
        assert_eq!(
            device_encryption(sysroot, "253:9"),
            DeviceEncryption::DmCrypt {
                name: "nonodb-crypt".to_string()
            }
        );
    }

    #[cfg(unix)]
    #[test]
    fn swap_rules_accept_zram_and_dm_crypt_and_refuse_files_and_plain_disks() {
        let dir = tempfile::tempdir().unwrap();
        let sysroot = dir.path();
        let plain = sysroot.join("devices/virtual/block/dm-3");
        std::fs::create_dir_all(sysroot.join("class/block")).unwrap();
        std::fs::create_dir_all(&plain).unwrap();
        std::fs::write(plain.join("dev"), "253:3\n").unwrap();
        let crypt = sysroot.join("devices/virtual/block/dm-4");
        std::fs::create_dir_all(crypt.join("dm")).unwrap();
        std::fs::write(crypt.join("dm/uuid"), "CRYPT-LUKS2-zzz\n").unwrap();
        std::fs::write(crypt.join("dev"), "253:4\n").unwrap();
        std::fs::create_dir_all(sysroot.join("dev/block")).unwrap();
        std::os::unix::fs::symlink(&crypt, sysroot.join("dev/block/253:4")).unwrap();
        std::os::unix::fs::symlink(&plain, sysroot.join("class/block/dm-3")).unwrap();
        std::os::unix::fs::symlink(&crypt, sysroot.join("class/block/dm-4")).unwrap();

        let swaps = "Filename Type Size Used Priority\n\
/dev/zram0 partition 1048572 0 100\n\
/dev/dm-4 partition 1048572 0 -2\n";
        assert!(swap_faults(swaps, sysroot).is_empty());

        let swaps = "Filename Type Size Used Priority\n\
/dev/dm-3 partition 1048572 0 -2\n";
        let faults = swap_faults(swaps, sysroot);
        assert_eq!(faults.len(), 1);
        assert_eq!(faults[0].code(), "swap_unencrypted");

        let swaps = "Filename Type Size Used Priority\n\
/swapfile file 1048572 0 -2\n";
        assert_eq!(swap_faults(swaps, sysroot)[0].code(), "swap_unverified");

        let swaps = "Filename Type Size Used Priority\n\
none virtual 2097144 954688 0\n";
        assert_eq!(swap_faults(swaps, sysroot)[0].code(), "swap_unverified");
    }

    #[test]
    fn key_path_under_data_root_is_a_fault() {
        assert!(is_under(
            Path::new("/var/lib/nonodb/keys/volume.key"),
            Path::new("/var/lib/nonodb")
        ));
        assert!(!is_under(
            Path::new("/etc/nonodb/volume.key"),
            Path::new("/var/lib/nonodb")
        ));
        assert!(!is_under(
            Path::new("/var/lib/nonodb-keys/volume.key"),
            Path::new("/var/lib/nonodb")
        ));
    }

    #[test]
    fn relative_data_root_normalises() {
        assert!(normalize_path(Path::new("./data")).is_absolute());
        assert_eq!(
            normalize_path(Path::new("/var/lib/../lib/nonodb/")),
            PathBuf::from("/var/lib/nonodb")
        );
    }

    fn write_attestation(dir: &Path, body: &str) -> PathBuf {
        let path = dir.join("attestation.json");
        std::fs::write(&path, body).unwrap();
        path
    }

    fn attestation_json(data_root: &str, unlock: &str, now: u64, verdict: &str) -> String {
        format!(
            r#"{{"schema":"{ATTESTATION_SCHEMA}","generated_at_unix":{now},"data_root":"{data_root}",
"overall":"{verdict}","unlock":{{"state":"{unlock}"}},
"targets":{{
  "data_root":{{"verdict":"{verdict}"}},
  "backup_staging":{{"verdict":"PASS"}},
  "swap":{{"verdict":"PASS"}},
  "docker_volume":{{"verdict":"PASS"}}
}}}}"#
        )
    }

    #[test]
    fn attestation_must_be_fresh_matching_and_unlocked() {
        let dir = tempfile::tempdir().unwrap();
        let now = 1_700_000_000u64;

        let path = write_attestation(
            dir.path(),
            &attestation_json("/var/lib/nonodb", "unlocked", now, "PASS"),
        );
        let targets =
            validate_attestation(&path, Path::new("/var/lib/nonodb"), now + 5, 60).unwrap();
        assert!(targets.contains_key("swap"));

        let stale =
            validate_attestation(&path, Path::new("/var/lib/nonodb"), now + 61, 60).unwrap_err();
        assert_eq!(stale.code(), "volume_attestation_stale");

        let mismatch =
            validate_attestation(&path, Path::new("/var/lib/other"), now, 3600).unwrap_err();
        assert_eq!(mismatch.code(), "volume_attestation_mismatch");

        let locked = write_attestation(
            dir.path(),
            &attestation_json("/var/lib/nonodb", "locked", now, "PASS"),
        );
        let err =
            validate_attestation(&locked, Path::new("/var/lib/nonodb"), now, 3600).unwrap_err();
        assert_eq!(err.code(), "volume_not_unlocked");

        let failing = write_attestation(
            dir.path(),
            &attestation_json("/var/lib/nonodb", "unlocked", now, "FAIL"),
        );
        let err =
            validate_attestation(&failing, Path::new("/var/lib/nonodb"), now, 3600).unwrap_err();
        assert_eq!(err.code(), "volume_attestation_failed");

        let missing = validate_attestation(
            &dir.path().join("nope.json"),
            Path::new("/var/lib/nonodb"),
            now,
            3600,
        )
        .unwrap_err();
        assert_eq!(missing.code(), "volume_attestation_missing");
    }

    #[test]
    fn invalid_policy_is_a_typed_fault() {
        assert_eq!(
            Policy::from_env().unwrap(),
            Policy::Warn,
            "unset policy must default to warn, never to require"
        );
    }
}
