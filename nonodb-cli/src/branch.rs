//! Offline database branch/clone support.
//!
//! A branch is a new database directory with its own `data.mdb`/`catalog.json`,
//! writer and lock files. The source must be stopped or be an immutable
//! snapshot. On filesystems with reflink support the copy is cheap; otherwise
//! the command falls back to a normal byte copy and says so.
//!
//! A sharded source is not a single `data.mdb`: it owns `catalog.json`, an
//! advisory `CATALOG.lock`, one directory per shard and `seg/`/`colproj-*`
//! sidecars. The sharded path copies every shard with per-shard copy-on-write,
//! rewrites the catalog so the branch points at its own shard directories, and
//! verifies per-shard counts and sha256 before publishing atomically.

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use nonodb_core::shard::{read_catalog, write_catalog, ShardCatalog};
use nonodb_core::shard_replication::discover_catalogs;
use nonodb_core::verify::sha256_file;
use serde_json::{json, Value};

use crate::{print_report, selected_database, validate_database_name};

const USAGE: &str = "usage: nonodb-cli branch <target-db> --data <root> [--from-snapshot <file>] [--force] [--verify] [--no-sidecars] [--json] | branch --list --data <root> [--json] | branch --drop <target-db> --data <root> [--force]";
const BRANCH_MARKER: &str = ".branch.json";

fn print_help() {
    println!("{USAGE}");
    println!();
    println!("Creates an independent database clone (offline).");
    println!();
    println!("Options:");
    println!("  --data <root>             data directory (or NONODB_DATA)");
    println!(
        "  --from-snapshot <path>    data-<unix-ms>.mdb/dir file instead of the --db database"
    );
    println!("  --force                   replace the existing target after a successful clone");
    println!("  --verify                  deep verification of the clone");
    println!("  --no-sidecars             do not copy search/ and vector-ann/");
    println!("  --json                    JSON result (method, bytes, elapsed_ms)");
    println!("  --list                    list branches recorded under --data");
    println!("  --drop                    drop the named branch (marker required unless --force)");
    println!();
    println!("Example:");
    println!("  nonodb-cli --db app1 branch app1-ci --data /var/lib/nonodb --verify");
}

#[derive(Debug)]
struct Options {
    data_root: PathBuf,
    /// `None` only for `--list`.
    target: Option<String>,
    snapshot: Option<PathBuf>,
    force: bool,
    verify: bool,
    no_sidecars: bool,
    json: bool,
    list: bool,
    drop: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Method {
    Reflink,
    Clonefile,
    Copy,
}

impl Method {
    fn as_str(self) -> &'static str {
        match self {
            Self::Reflink => "reflink",
            Self::Clonefile => "clonefile",
            Self::Copy => "copy",
        }
    }
}

struct CopyStats {
    bytes: u64,
    method: Method,
}

fn parse_args(args: &[String]) -> Result<Options, String> {
    let mut data_root = None;
    let mut target = None;
    let mut snapshot = None;
    let mut force = false;
    let mut verify = false;
    let mut no_sidecars = false;
    let mut json = false;
    let mut list = false;
    let mut drop = false;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        match arg.as_str() {
            "--force" => force = true,
            "--verify" => verify = true,
            "--no-sidecars" | "--without-search-sidecars" => no_sidecars = true,
            "--json" => json = true,
            "--list" => list = true,
            "--drop" => drop = true,
            "--data" => {
                index += 1;
                data_root = Some(PathBuf::from(
                    args.get(index)
                        .ok_or("--data requires a data root directory")?,
                ));
            }
            "--from-snapshot" => {
                index += 1;
                snapshot = Some(PathBuf::from(
                    args.get(index)
                        .ok_or("--from-snapshot requires a data-<unix-ms>.mdb file")?,
                ));
            }
            _ if arg.starts_with("--data=") => {
                data_root = Some(PathBuf::from(&arg["--data=".len()..]));
            }
            _ if arg.starts_with("--from-snapshot=") => {
                snapshot = Some(PathBuf::from(&arg["--from-snapshot=".len()..]));
            }
            _ if arg.starts_with('-') => {
                return Err(format!("unknown branch option: {arg}"));
            }
            _ => {
                if target.is_some() {
                    return Err(format!("unexpected branch argument: {arg}"));
                }
                target = Some(arg.clone());
            }
        }
        index += 1;
    }
    if list && drop {
        return Err("--list and --drop are mutually exclusive".into());
    }
    if list && target.is_some() {
        return Err("--list does not take a target branch name".into());
    }
    if drop && target.is_none() {
        return Err("--drop requires a target branch name".into());
    }
    if !list && !drop && target.is_none() {
        return Err(USAGE.into());
    }
    if let Some(target) = target.as_deref() {
        validate_database_name(target)?;
    }
    let data_root = data_root
        .or_else(|| std::env::var_os("NONODB_DATA").map(PathBuf::from))
        .ok_or("branch requires --data <root> or NONODB_DATA")?;
    Ok(Options {
        data_root,
        target,
        snapshot,
        force,
        verify,
        no_sidecars,
        json,
        list,
        drop,
    })
}

enum SourceKind {
    Single {
        data: PathBuf,
        sidecar_root: PathBuf,
    },
    /// A sharded database directory or a sharded collection root.
    Sharded { dir: PathBuf },
}

fn resolve_source(options: &Options) -> Result<SourceKind, String> {
    if let Some(snapshot) = &options.snapshot {
        let (data, sidecar_root) = if snapshot.is_dir() {
            let direct = snapshot.join("data.mdb");
            if discover_catalogs(snapshot)
                .map(|catalogs| !catalogs.is_empty())
                .unwrap_or(false)
            {
                // A sharded database snapshot keeps the environment
                // `data.mdb` plus every nested catalog and shard directory.
                // Treat it as a sharded root instead of copying the (empty)
                // root environment only.
                return Ok(SourceKind::Sharded {
                    dir: snapshot.clone(),
                });
            }
            if direct.is_file() {
                (direct, snapshot.clone())
            } else if snapshot.join("catalog.json").is_file() {
                return Ok(SourceKind::Sharded {
                    dir: snapshot.clone(),
                });
            } else {
                let latest = fs::read_dir(snapshot)
                    .map_err(|error| format!("read snapshot dir {}: {error}", snapshot.display()))?
                    .filter_map(|entry| entry.ok())
                    .filter_map(|entry| {
                        let name = entry.file_name();
                        let name = name.to_str()?;
                        if name.starts_with("data-") && name.ends_with(".mdb") {
                            Some(entry.path())
                        } else {
                            None
                        }
                    })
                    .max_by(|left, right| left.file_name().cmp(&right.file_name()))
                    .ok_or_else(|| {
                        format!(
                            "snapshot dir {} has no data.mdb or data-<unix-ms>.mdb",
                            snapshot.display()
                        )
                    })?;
                (latest, snapshot.clone())
            }
        } else {
            let root = snapshot
                .parent()
                .ok_or_else(|| format!("invalid snapshot path: {}", snapshot.display()))?;
            (snapshot.clone(), root.to_path_buf())
        };
        if !data.is_file() {
            return Err(format!("snapshot data file not found: {}", data.display()));
        }
        return Ok(SourceKind::Single { data, sidecar_root });
    }

    let database = selected_database();
    validate_database_name(&database)?;
    let database_dir = options.data_root.join(&database);
    if database_dir.join("catalog.json").is_file()
        || discover_catalogs(&database_dir)
            .map(|catalogs| !catalogs.is_empty())
            .unwrap_or(false)
    {
        return Ok(SourceKind::Sharded { dir: database_dir });
    }
    if database_dir.join("data.mdb").is_file() {
        return Ok(SourceKind::Single {
            data: database_dir.join("data.mdb"),
            sidecar_root: database_dir,
        });
    }
    // Legacy single-database layout.
    if options.data_root.join("data.mdb").is_file() {
        return Ok(SourceKind::Single {
            data: options.data_root.join("data.mdb"),
            sidecar_root: options.data_root.clone(),
        });
    }
    Err(format!(
        "source database `{database}` not found under {} (stop the daemon before branching)",
        options.data_root.display()
    ))
}

fn try_reflink(source: &Path, target: &Path) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        let src = File::open(source)?;
        let dst = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(target)?;
        let result = unsafe { libc::ioctl(dst.as_raw_fd(), libc::FICLONE, src.as_raw_fd()) };
        if result == 0 {
            return Ok(());
        }
        Err(std::io::Error::last_os_error())
    }
    #[cfg(target_os = "macos")]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let source = CString::new(source.as_os_str().as_bytes())
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "NUL in path"))?;
        let target = CString::new(target.as_os_str().as_bytes())
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "NUL in path"))?;
        let result = unsafe { libc::clonefile(source.as_ptr(), target.as_ptr(), 0) };
        if result == 0 {
            return Ok(());
        }
        Err(std::io::Error::last_os_error())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (source, target);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "reflink is not supported on this platform",
        ))
    }
}

fn copy_file(source: &Path, target: &Path) -> Result<(u64, Method), String> {
    copy_file_mode(source, target, true)
}

fn copy_file_mode(source: &Path, target: &Path, use_cow: bool) -> Result<(u64, Method), String> {
    let metadata =
        fs::metadata(source).map_err(|error| format!("metadata {}: {error}", source.display()))?;
    let bytes = metadata.len();
    if use_cow {
        match try_reflink(source, target) {
            Ok(()) => {
                let result = (|| {
                    fs::set_permissions(target, metadata.permissions())
                        .map_err(|error| format!("chmod {}: {error}", target.display()))?;
                    sync_file(target)
                })();
                if let Err(error) = result {
                    let _ = fs::remove_file(target);
                    return Err(error);
                }
                let method = if cfg!(target_os = "macos") {
                    Method::Clonefile
                } else {
                    Method::Reflink
                };
                return Ok((bytes, method));
            }
            Err(_) => {
                let _ = fs::remove_file(target);
            }
        }
    }
    let result = (|| {
        fs::copy(source, target).map_err(|error| {
            format!("copy {} -> {}: {error}", source.display(), target.display())
        })?;
        fs::set_permissions(target, metadata.permissions())
            .map_err(|error| format!("chmod {}: {error}", target.display()))?;
        sync_file(target)
    })();
    if let Err(error) = result {
        let _ = fs::remove_file(target);
        return Err(error);
    }
    Ok((bytes, Method::Copy))
}

fn sync_file(path: &Path) -> Result<(), String> {
    let file = File::open(path).map_err(|error| format!("open {}: {error}", path.display()))?;
    file.sync_all()
        .map_err(|error| format!("sync {}: {error}", path.display()))
}

fn copy_tree(source: &Path, target: &Path, stats: &mut CopyStats) -> Result<(), String> {
    fs::create_dir_all(target).map_err(|error| format!("mkdir {}: {error}", target.display()))?;
    for entry in
        fs::read_dir(source).map_err(|error| format!("read {}: {error}", source.display()))?
    {
        let entry = entry.map_err(|error| error.to_string())?;
        let from = entry.path();
        let to = target.join(entry.file_name());
        let ty = entry.file_type().map_err(|error| error.to_string())?;
        if ty.is_dir() {
            copy_tree(&from, &to, stats)?;
        } else if ty.is_file() {
            let (bytes, method) = copy_file(&from, &to)?;
            stats.bytes += bytes;
            stats.method = merge_method(stats.method, method);
        }
    }
    if let Ok(metadata) = fs::metadata(source) {
        let _ = fs::set_permissions(target, metadata.permissions());
    }
    Ok(())
}

fn merge_method(current: Method, next: Method) -> Method {
    if current == Method::Copy || next == Method::Copy {
        Method::Copy
    } else if current == Method::Clonefile || next == Method::Clonefile {
        Method::Clonefile
    } else {
        Method::Reflink
    }
}

fn unique_temp(root: &Path, target: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    root.join(format!(".branch-{target}-{}-{nanos}", std::process::id()))
}

fn branch_marker_path(dir: &Path) -> PathBuf {
    dir.join(BRANCH_MARKER)
}

fn write_branch_marker(dir: &Path, source: &Path, sharded: bool) -> Result<(), String> {
    let marker = json!({
        "kind": "nonodb-branch",
        "version": 1,
        "source": source.display().to_string(),
        "sharded": sharded,
        "created_at_ms": std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_millis() as u64)
            .unwrap_or(0),
    });
    let path = branch_marker_path(dir);
    let temporary = dir.join(format!("{BRANCH_MARKER}.tmp"));
    fs::write(
        &temporary,
        serde_json::to_vec_pretty(&marker).map_err(|error| error.to_string())?,
    )
    .map_err(|error| format!("write {}: {error}", temporary.display()))?;
    sync_file(&temporary)?;
    fs::rename(&temporary, &path)
        .map_err(|error| format!("publish {}: {error}", path.display()))?;
    sync_dir(dir)
}

fn sync_dir(path: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        File::open(path)
            .and_then(|file| file.sync_all())
            .map_err(|error| format!("sync {}: {error}", path.display()))?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

fn is_internal_name(name: &str) -> bool {
    name == "lock.mdb"
        || name == ".node"
        || name == ".compact.lock"
        || name == "data.mdb.compacting"
        || name == nonodb_core::store::COMPACT_REQUEST_FILE
        || name.starts_with(nonodb_core::store::COMPACT_REQUEST_TMP_PREFIX)
        || name == BRANCH_MARKER
        || name.ends_with(".tmp")
        || name.contains(".tmp-")
        || name.starts_with("data.mdb.before-")
        || name.starts_with(".bootstrap-")
}

/// Copies a shard directory file-by-file so every `data.mdb` and sidecar gets
/// its own reflink when the filesystem supports it. Lock files, internal
/// metadata and interrupted temp files are never part of a shard.
fn copy_shard_tree(
    source: &Path,
    target: &Path,
    stats: &mut CopyStats,
    no_sidecars: bool,
) -> Result<(), String> {
    fs::create_dir_all(target).map_err(|error| format!("mkdir {}: {error}", target.display()))?;
    for entry in
        fs::read_dir(source).map_err(|error| format!("read {}: {error}", source.display()))?
    {
        let entry = entry.map_err(|error| error.to_string())?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if is_internal_name(&name) {
            continue;
        }
        if no_sidecars && matches!(name.as_str(), "search" | "vector-ann") {
            continue;
        }
        let from = entry.path();
        let to = target.join(&name);
        let ty = entry.file_type().map_err(|error| error.to_string())?;
        if ty.is_dir() {
            copy_shard_tree(&from, &to, stats, no_sidecars)?;
        } else if ty.is_file() {
            let (bytes, method) = copy_file(&from, &to)?;
            stats.bytes += bytes;
            stats.method = merge_method(stats.method, method);
        }
    }
    if let Ok(metadata) = fs::metadata(source) {
        let _ = fs::set_permissions(target, metadata.permissions());
    }
    Ok(())
}

/// Copies a database/collection tree but leaves shard directories to
/// [`copy_shard_tree`] so every shard is copied (and reported) separately.
fn copy_database_tree(
    source: &Path,
    target: &Path,
    excluded: &HashSet<PathBuf>,
    stats: &mut CopyStats,
    no_sidecars: bool,
) -> Result<(), String> {
    fs::create_dir_all(target).map_err(|error| format!("mkdir {}: {error}", target.display()))?;
    for entry in
        fs::read_dir(source).map_err(|error| format!("read {}: {error}", source.display()))?
    {
        let entry = entry.map_err(|error| error.to_string())?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if is_internal_name(&name) {
            continue;
        }
        if no_sidecars && matches!(name.as_str(), "search" | "vector-ann") {
            continue;
        }
        let from = entry.path();
        let canonical = fs::canonicalize(&from).unwrap_or_else(|_| from.clone());
        if excluded.contains(&from) || excluded.contains(&canonical) {
            continue;
        }
        let to = target.join(&name);
        let ty = entry.file_type().map_err(|error| error.to_string())?;
        if ty.is_dir() {
            copy_database_tree(&from, &to, excluded, stats, no_sidecars)?;
        } else if ty.is_file() {
            let (bytes, method) = copy_file(&from, &to)?;
            stats.bytes += bytes;
            stats.method = merge_method(stats.method, method);
        }
    }
    if let Ok(metadata) = fs::metadata(source) {
        let _ = fs::set_permissions(target, metadata.permissions());
    }
    Ok(())
}

#[derive(Clone)]
struct ShardedShardPlan {
    id: usize,
    source: PathBuf,
    /// Shard directory relative to the branched source directory.
    target_rel: PathBuf,
    /// Catalog path relative to the branch's database root.
    catalog_path: String,
}

struct ShardedCollectionPlan {
    /// Collection directory relative to the branched source directory.
    collection_rel: PathBuf,
    catalog: ShardCatalog,
    shards: Vec<ShardedShardPlan>,
}

struct ShardedPlan {
    source_dir: PathBuf,
    source_is_database: bool,
    collections: Vec<ShardedCollectionPlan>,
}

fn relative_path_string(base: &Path, path: &Path) -> String {
    path.strip_prefix(base)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}

fn resolve_shard_dir(
    collection_root: &Path,
    source_base: &Path,
    catalog: &ShardCatalog,
    shard: &nonodb_core::shard::ShardEntry,
) -> PathBuf {
    let relative = catalog.shard_path(source_base, shard);
    if relative.join("data.mdb").is_file() {
        return relative;
    }
    // Older catalogs may store shard paths relative to the collection root.
    let direct = catalog.shard_path(collection_root, shard);
    if direct.join("data.mdb").is_file() {
        direct
    } else {
        relative
    }
}

fn plan_sharded_source(source_dir: &Path, target_dir: &Path) -> Result<ShardedPlan, String> {
    let root_catalog = source_dir.join("catalog.json").is_file();
    let mut collections = Vec::new();
    if root_catalog {
        // `create(root, name)` puts the catalog at `<root>/<name>` and records
        // shard paths relative to `<root>`. The branch target plays the role of
        // a collection directory directly below the data root.
        let catalog =
            read_catalog(source_dir).map_err(|error| format!("catalog_mismatch: {error}"))?;
        let source_base = source_dir.parent().unwrap_or(source_dir).to_path_buf();
        let target_base = target_dir.parent().unwrap_or(target_dir).to_path_buf();
        collections.push(plan_collection(
            source_dir,
            target_dir,
            source_dir,
            &source_base,
            &target_base,
            catalog,
        )?);
        return Ok(ShardedPlan {
            source_dir: source_dir.to_path_buf(),
            source_is_database: false,
            collections,
        });
    }
    let sources = discover_catalogs(source_dir).map_err(|error| {
        format!(
            "catalog_mismatch: read shard catalogs below {}: {error}",
            source_dir.display()
        )
    })?;
    if sources.is_empty() {
        return Err(format!(
            "not_sharded: no catalog.json below {}",
            source_dir.display()
        ));
    }
    for source in sources {
        let plan = plan_collection(
            source_dir,
            target_dir,
            &source.collection_root,
            source_dir,
            target_dir,
            source.catalog,
        )?;
        collections.push(plan);
    }
    Ok(ShardedPlan {
        source_dir: source_dir.to_path_buf(),
        source_is_database: true,
        collections,
    })
}

fn plan_collection(
    source_dir: &Path,
    target_dir: &Path,
    collection_root: &Path,
    source_base: &Path,
    target_base: &Path,
    catalog: ShardCatalog,
) -> Result<ShardedCollectionPlan, String> {
    let collection_rel = collection_root
        .strip_prefix(source_dir)
        .map_err(|_| {
            format!(
                "catalog_mismatch: collection {} is outside {}",
                collection_root.display(),
                source_dir.display()
            )
        })?
        .to_path_buf();
    let mut shards = Vec::with_capacity(catalog.shards.len());
    for shard in &catalog.shards {
        let source = resolve_shard_dir(collection_root, source_base, &catalog, shard);
        if !source.join("data.mdb").is_file() {
            return Err(format!(
                "missing_shard: shard={} path={} (catalog `{}`)",
                shard.id,
                source.display(),
                catalog.name
            ));
        }
        let target_rel = source
            .strip_prefix(source_dir)
            .map_err(|_| {
                format!(
                    "shard_outside_source: shard={} path={} is outside {}",
                    shard.id,
                    source.display(),
                    source_dir.display()
                )
            })?
            .to_path_buf();
        let target_shard = target_dir.join(&target_rel);
        let catalog_path = relative_path_string(target_base, &target_shard);
        shards.push(ShardedShardPlan {
            id: shard.id,
            source,
            target_rel,
            catalog_path,
        });
    }
    Ok(ShardedCollectionPlan {
        collection_rel,
        catalog,
        shards,
    })
}

fn remove_path(path: &Path) -> std::io::Result<()> {
    if path.is_dir() {
        fs::remove_dir_all(path)
    } else {
        fs::remove_file(path)
    }
}

fn replace_target(temp: &Path, target: &Path, root: &Path, name: &str) -> Result<(), String> {
    if !target.exists() {
        return fs::rename(temp, target).map_err(|error| {
            format!(
                "rename branch {} -> {}: {error}",
                temp.display(),
                target.display()
            )
        });
    }
    let backup = unique_temp(root, &format!("old-{name}"));
    fs::rename(target, &backup).map_err(|error| {
        format!(
            "move existing target {} out of the way: {error}",
            target.display()
        )
    })?;
    match fs::rename(temp, target) {
        Ok(()) => {
            let _ = remove_path(&backup);
            Ok(())
        }
        Err(error) => {
            let _ = fs::rename(&backup, target);
            Err(format!(
                "rename branch {} -> {}: {error}",
                temp.display(),
                target.display()
            ))
        }
    }
}

fn make_writable(path: &Path) -> Result<(), String> {
    let metadata =
        fs::metadata(path).map_err(|error| format!("metadata {}: {error}", path.display()))?;
    let mut permissions = metadata.permissions();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        permissions.set_mode(permissions.mode() | 0o600);
    }
    #[cfg(not(unix))]
    {
        permissions.set_readonly(false);
    }
    fs::set_permissions(path, permissions)
        .map_err(|error| format!("make {} writable: {error}", path.display()))
}

fn tree_size(path: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    entries
        .filter_map(|entry| entry.ok())
        .map(|entry| match entry.file_type() {
            Ok(ty) if ty.is_dir() => tree_size(&entry.path()),
            Ok(ty) if ty.is_file() => entry.metadata().map(|meta| meta.len()).unwrap_or(0),
            _ => 0,
        })
        .sum()
}

fn rebuild_sidecars(path: &Path) -> Result<usize, String> {
    let data_size = fs::metadata(path.join("data.mdb"))
        .map_err(|error| format!("metadata {}: {error}", path.display()))?
        .len();
    // The clone is opened offline with a map large enough for the copied data.
    // Virtual address space is not allocated up front, so a generous map is safe.
    let map_size = usize::try_from(data_size.saturating_mul(2).max(1024 * 1024 * 1024))
        .map_err(|_| "database is too large for this platform".to_string())?;
    let store = nonodb_core::Store::open_with_map_size(path, map_size)
        .map_err(|error| format!("open branch for sidecar rebuild: {error}"))?;
    let names = store
        .collections()
        .map_err(|error| format!("list branch collections: {error}"))?;
    let mut rebuilt = 0usize;
    for name in names {
        let collection = store
            .collection(&name)
            .map_err(|error| format!("open branch collection `{name}`: {error}"))?;
        rebuilt += collection
            .rebuild_missing_search_sidecars()
            .map_err(|error| format!("rebuild branch sidecars for `{name}`: {error}"))?;
    }
    let env = store.env().clone();
    drop(store);
    env.prepare_for_closing().wait();
    // The daemon creates its own lock file on first start. Do not publish the
    // temporary lock created while rebuilding.
    let _ = fs::remove_file(path.join("lock.mdb"));
    Ok(rebuilt)
}

fn count_shard_docs(path: &Path, collection: &str) -> Result<u64, String> {
    let store = nonodb_core::Store::open_read_only(path)
        .map_err(|error| format!("open {} read-only: {error}", path.display()))?;
    let result = (|| {
        let handle = store
            .collection(collection)
            .map_err(|error| format!("open {}::{}: {error}", path.display(), collection))?;
        handle
            .count(&json!({}))
            .map(|count| count as u64)
            .map_err(|error| format!("count {}::{}: {error}", path.display(), collection))
    })();
    let env = store.env().clone();
    drop(store);
    env.prepare_for_closing().wait();
    result
}

fn corrupt_shard_failpoint(shard: usize) -> bool {
    std::env::var("NONODB_BRANCH_CORRUPT_SHARD")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .is_some_and(|selected| selected == shard)
}

fn corrupt_shard_data(path: &Path) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .write(true)
        .open(path)
        .map_err(|error| format!("open {} for corruption failpoint: {error}", path.display()))?;
    let len = file.metadata().map_err(|error| error.to_string())?.len();
    file.seek(SeekFrom::Start(len / 2))
        .map_err(|error| error.to_string())?;
    file.write_all(b"NONODB-BRANCH-CORRUPT")
        .map_err(|error| error.to_string())?;
    file.sync_all().map_err(|error| error.to_string())
}

/// Verifies a staged sharded branch against its source: per-shard document
/// count and `data.mdb` sha256, plus the rewritten catalog metadata. A missing
/// or corrupt shard is a typed error, never a silent skip.
fn verify_sharded_branch(plan: &ShardedPlan, temp: &Path) -> Result<Value, String> {
    let mut rows = Vec::new();
    let mut mismatches = Vec::new();
    let mut total_rows = 0u64;
    for collection in &plan.collections {
        let target_collection = temp.join(&collection.collection_rel);
        let target_catalog = read_catalog(&target_collection).map_err(|error| {
            format!(
                "catalog_mismatch: branch catalog {}: {error}",
                target_collection.display()
            )
        })?;
        if target_catalog.version != collection.catalog.version
            || target_catalog.shards.len() != collection.catalog.shards.len()
            || target_catalog.name != collection.catalog.name
            || target_catalog.routing_epoch != collection.catalog.routing_epoch
        {
            mismatches.push(json!({
                "kind": "catalog",
                "collection": collection.catalog.name,
                "expected_version": collection.catalog.version,
                "actual_version": target_catalog.version,
                "expected_shards": collection.catalog.shards.len(),
                "actual_shards": target_catalog.shards.len(),
            }));
        }
        for shard in &collection.shards {
            let source_data = shard.source.join("data.mdb");
            if !source_data.is_file() {
                return Err(format!(
                    "missing_shard: shard={} path={}",
                    shard.id,
                    shard.source.display()
                ));
            }
            let target_shard = temp.join(&shard.target_rel);
            let target_data = target_shard.join("data.mdb");
            if !target_data.is_file() {
                return Err(format!(
                    "missing_shard: branch shard={} path={}",
                    shard.id,
                    target_shard.display()
                ));
            }
            let source_rows = count_shard_docs(&shard.source, &collection.catalog.collection)
                .map_err(|error| format!("corrupt_shard: shard={} {error}", shard.id))?;
            let target_rows = count_shard_docs(&target_shard, &collection.catalog.collection)
                .map_err(|error| format!("corrupt_shard: branch shard={} {error}", shard.id))?;
            let source_sha = sha256_file(&source_data)
                .map_err(|error| format!("corrupt_shard: shard={} {error}", shard.id))?;
            let target_sha = sha256_file(&target_data)
                .map_err(|error| format!("corrupt_shard: branch shard={} {error}", shard.id))?;
            let ok = source_rows == target_rows && source_sha == target_sha;
            if !ok {
                mismatches.push(json!({
                    "kind": "shard",
                    "shard": shard.id,
                    "collection": collection.catalog.name,
                    "expected_rows": source_rows,
                    "actual_rows": target_rows,
                    "expected_sha256": source_sha,
                    "actual_sha256": target_sha,
                }));
            }
            total_rows = total_rows.saturating_add(target_rows);
            rows.push(json!({
                "id": shard.id,
                "path": shard.catalog_path,
                "source_path": shard.source.display().to_string(),
                "documents": target_rows,
                "sha256": target_sha,
                "source_sha256": source_sha,
                "ok": ok,
            }));
        }
    }
    if !mismatches.is_empty() {
        return Err(format!(
            "branch_verify_mismatch: {}",
            serde_json::to_string(&mismatches).unwrap_or_default()
        ));
    }
    Ok(json!({
        "sharded": true,
        "shards_total": rows.len(),
        "documents": total_rows,
        "mismatches": [],
        "shards": rows,
    }))
}

fn run_sharded_branch(
    options: &Options,
    source_dir: &Path,
    target_name: &str,
) -> Result<Value, String> {
    let target_dir = options.data_root.join(target_name);
    let source_canonical =
        fs::canonicalize(source_dir).unwrap_or_else(|_| source_dir.to_path_buf());
    let target_canonical = fs::canonicalize(&target_dir).unwrap_or_else(|_| target_dir.clone());
    if source_canonical == target_canonical {
        return Err("source and target database are the same".into());
    }
    if target_dir.exists() && !options.force {
        return Err(format!(
            "branch_target_exists: {} (use --force to replace it)",
            target_dir.display()
        ));
    }
    fs::create_dir_all(&options.data_root)
        .map_err(|error| format!("mkdir {}: {error}", options.data_root.display()))?;
    let plan = plan_sharded_source(source_dir, &target_dir)?;

    let temp = unique_temp(&options.data_root, target_name);
    let _ = fs::remove_dir_all(&temp);
    fs::create_dir_all(&temp).map_err(|error| format!("mkdir {}: {error}", temp.display()))?;

    let result = (|| {
        let started = Instant::now();
        let excluded: HashSet<PathBuf> = plan
            .collections
            .iter()
            .flat_map(|collection| collection.shards.iter())
            .flat_map(|shard| {
                let mut paths = vec![shard.source.clone()];
                if let Ok(canonical) = fs::canonicalize(&shard.source) {
                    paths.push(canonical);
                }
                paths
            })
            .collect();
        let mut stats = CopyStats {
            bytes: 0,
            method: Method::Reflink,
        };
        copy_database_tree(
            &plan.source_dir,
            &temp,
            &excluded,
            &mut stats,
            options.no_sidecars,
        )?;

        let mut shard_rows = Vec::new();
        for collection in &plan.collections {
            let mut catalog = collection.catalog.clone();
            let collection_target = temp.join(&collection.collection_rel);
            fs::create_dir_all(&collection_target)
                .map_err(|error| format!("mkdir {}: {error}", collection_target.display()))?;
            for (index, shard) in collection.shards.iter().enumerate() {
                let mut shard_stats = CopyStats {
                    bytes: 0,
                    method: Method::Reflink,
                };
                copy_shard_tree(
                    &shard.source,
                    &temp.join(&shard.target_rel),
                    &mut shard_stats,
                    options.no_sidecars,
                )?;
                stats.bytes = stats.bytes.saturating_add(shard_stats.bytes);
                stats.method = merge_method(stats.method, shard_stats.method);
                if corrupt_shard_failpoint(shard.id) {
                    corrupt_shard_data(&temp.join(&shard.target_rel).join("data.mdb"))?;
                }
                if let Some(entry) = catalog.shards.get_mut(index) {
                    entry.path = shard.catalog_path.clone();
                }
                shard_rows.push(json!({
                    "id": shard.id,
                    "path": shard.catalog_path,
                    "documents": null,
                    "method": shard_stats.method.as_str(),
                    "bytes": shard_stats.bytes,
                }));
            }
            write_catalog(&collection_target, &catalog).map_err(|error| {
                format!(
                    "catalog_mismatch: write branch catalog {}: {error}",
                    collection_target.display()
                )
            })?;
        }
        // A staged branch must never carry the source lock files. The daemon
        // and shard environments create their own on first open.
        let _ = fs::remove_file(temp.join("lock.mdb"));

        let verification = if options.verify {
            Some(verify_sharded_branch(&plan, &temp)?)
        } else {
            None
        };
        let sidecars: Vec<String> = ["search", "vector-ann", "seg"]
            .into_iter()
            .filter(|name| temp.join(name).is_dir())
            .map(str::to_string)
            .collect();
        let final_bytes = tree_size(&temp);

        write_branch_marker(&temp, &plan.source_dir, true)?;
        replace_target(&temp, &target_dir, &options.data_root, target_name)?;

        let mut output = json!({
            "target": target_name,
            "target_path": target_dir.display().to_string(),
            "source_path": plan.source_dir.display().to_string(),
            "sharded": true,
            "source_is_database": plan.source_is_database,
            "method": stats.method.as_str(),
            "bytes": final_bytes,
            "elapsed_ms": started.elapsed().as_millis() as u64,
            "catalog_version": plan.collections.first().map(|collection| collection.catalog.version),
            "shards_total": shard_rows.len(),
            "shards": shard_rows,
            "sidecars": sidecars,
            "verification": verification,
            "source_unchanged": true,
        });
        if let Some(verification) = output.get_mut("verification") {
            verification["path"] = json!(target_dir.display().to_string());
        }
        if stats.method == Method::Copy {
            output["warning"] =
                json!("reflink unavailable; used a full byte copy (correct, but not instant)");
        }
        Ok::<Value, String>(output)
    })();

    if result.is_err() {
        let _ = fs::remove_dir_all(&temp);
    }
    result
}

fn run_single_branch(
    options: &Options,
    source_data: &Path,
    source_root: &Path,
    target_name: &str,
) -> Result<(Value, Option<nonodb_core::VerificationReport>), String> {
    let target_dir = options.data_root.join(target_name);
    if source_data == target_dir.join("data.mdb") {
        return Err("source and target database are the same".into());
    }
    if target_dir.exists() && !options.force {
        return Err(format!(
            "branch_target_exists: {} (use --force to replace it)",
            target_dir.display()
        ));
    }
    fs::create_dir_all(&options.data_root)
        .map_err(|error| format!("mkdir {}: {error}", options.data_root.display()))?;

    let temp = unique_temp(&options.data_root, target_name);
    let _ = fs::remove_dir_all(&temp);
    fs::create_dir_all(&temp).map_err(|error| format!("mkdir {}: {error}", temp.display()))?;

    let result = (|| {
        let started = Instant::now();
        let (bytes, method) = copy_file(source_data, &temp.join("data.mdb"))?;
        make_writable(&temp.join("data.mdb"))?;
        let mut stats = CopyStats { bytes, method };
        if !options.no_sidecars {
            for name in ["search", "vector-ann"] {
                let from = source_root.join(name);
                if from.is_dir() {
                    copy_tree(&from, &temp.join(name), &mut stats)?;
                }
            }
        }
        // Snapshots contain only `data.mdb`, so rebuild missing text, fuzzy and
        // vector sidecars inside the staging clone before it is published.
        let sidecar_rebuilds = if options.no_sidecars {
            0
        } else {
            rebuild_sidecars(&temp)?
        };
        let sidecars: Vec<String> = ["search", "vector-ann"]
            .into_iter()
            .filter(|name| temp.join(name).is_dir())
            .map(str::to_string)
            .collect();
        let final_bytes = tree_size(&temp);

        let mut verification = if options.verify {
            let report = if sidecars.is_empty() {
                nonodb_core::verify_data_dir_allow_missing_search(&temp)
            } else {
                nonodb_core::verify_data_dir(&temp)
            }
            .map_err(|error| format!("branch verification failed: {error}"))?;
            Some(report)
        } else {
            None
        };
        // Verification opens LMDB and may create a lock. The published clone
        // must not inherit a lock; the daemon creates one on first start.
        let _ = fs::remove_file(temp.join("lock.mdb"));

        write_branch_marker(&temp, source_data, false)?;
        replace_target(&temp, &target_dir, &options.data_root, target_name)?;
        if let Some(report) = verification.as_mut() {
            report.path = target_dir.display().to_string();
        }

        let mut output = json!({
            "target": target_name,
            "target_path": target_dir.display().to_string(),
            "source_path": source_data.display().to_string(),
            "sharded": false,
            "method": stats.method.as_str(),
            "bytes": final_bytes,
            "elapsed_ms": started.elapsed().as_millis() as u64,
            "sidecars": sidecars,
            "sidecar_rebuilds": sidecar_rebuilds,
            "verification": verification
                .as_ref()
                .map(|report| serde_json::to_value(report).unwrap_or(Value::Null)),
        });
        if stats.method == Method::Copy {
            output["warning"] =
                json!("reflink unavailable; used a full byte copy (correct, but not instant)");
        }
        Ok::<(Value, Option<nonodb_core::VerificationReport>), String>((output, verification))
    })();

    if result.is_err() {
        let _ = fs::remove_dir_all(&temp);
    }
    result
}

fn run_branch(
    options: &Options,
) -> Result<(Value, Option<nonodb_core::VerificationReport>), String> {
    let target = options.target.as_deref().ok_or(USAGE)?;
    match resolve_source(options)? {
        SourceKind::Single { data, sidecar_root } => {
            run_single_branch(options, &data, &sidecar_root, target)
        }
        SourceKind::Sharded { dir } => {
            let output = run_sharded_branch(options, &dir, target)?;
            Ok((output, None))
        }
    }
}

fn run_list(options: &Options) -> Result<Value, String> {
    let mut branches = Vec::new();
    let entries = fs::read_dir(&options.data_root)
        .map_err(|error| format!("read {}: {error}", options.data_root.display()))?;
    for entry in entries {
        let entry = entry.map_err(|error| error.to_string())?;
        if !entry.file_type().map(|ty| ty.is_dir()).unwrap_or(false) {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        // Staging branches are hidden until the atomic rename publishes them.
        if name.starts_with('.') {
            continue;
        }
        let marker = branch_marker_path(&entry.path());
        if !marker.is_file() {
            continue;
        }
        let raw =
            fs::read(&marker).map_err(|error| format!("read {}: {error}", marker.display()))?;
        let parsed: Value = serde_json::from_slice(&raw)
            .map_err(|error| format!("parse {}: {error}", marker.display()))?;
        branches.push(json!({
            "name": name,
            "path": entry.path().display().to_string(),
            "source": parsed.get("source").cloned().unwrap_or(Value::Null),
            "sharded": parsed.get("sharded").cloned().unwrap_or(Value::Null),
            "created_at_ms": parsed.get("created_at_ms").cloned().unwrap_or(Value::Null),
        }));
    }
    branches.sort_by(|left, right| left["name"].as_str().cmp(&right["name"].as_str()));
    Ok(json!({
        "data_root": options.data_root.display().to_string(),
        "branches_total": branches.len(),
        "branches": branches,
    }))
}

fn run_drop(options: &Options) -> Result<Value, String> {
    let target = options.target.as_deref().ok_or(USAGE)?;
    let target_dir = options.data_root.join(target);
    if !target_dir.is_dir() {
        return Err(format!("branch_target_missing: {}", target_dir.display()));
    }
    let marker = branch_marker_path(&target_dir);
    if !marker.is_file() && !options.force {
        return Err(format!(
            "not_a_branch: {} has no {BRANCH_MARKER} (use --force to drop it anyway)",
            target_dir.display()
        ));
    }
    fs::remove_dir_all(&target_dir)
        .map_err(|error| format!("drop {}: {error}", target_dir.display()))?;
    Ok(json!({
        "target": target,
        "target_path": target_dir.display().to_string(),
        "dropped": true,
    }))
}

pub(crate) fn run(args: &[String]) -> Result<(), String> {
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        print_help();
        return Ok(());
    }
    let options = parse_args(args)?;
    if options.list {
        let output = run_list(&options)?;
        if options.json {
            println!(
                "{}",
                serde_json::to_string_pretty(&output).map_err(|error| error.to_string())?
            );
        } else {
            for branch in output["branches"].as_array().into_iter().flatten() {
                println!(
                    "{}  {}  sharded={}  source={}",
                    branch["name"].as_str().unwrap_or(""),
                    branch["path"].as_str().unwrap_or(""),
                    branch["sharded"].as_bool().unwrap_or(false),
                    branch["source"].as_str().unwrap_or("")
                );
            }
        }
        return Ok(());
    }
    if options.drop {
        let output = run_drop(&options)?;
        if options.json {
            println!(
                "{}",
                serde_json::to_string_pretty(&output).map_err(|error| error.to_string())?
            );
        } else {
            println!(
                "branch: dropped {} ({})",
                output["target"].as_str().unwrap_or(""),
                output["target_path"].as_str().unwrap_or("")
            );
        }
        return Ok(());
    }
    let (output, verification) = run_branch(&options)?;
    if options.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&output).map_err(|error| error.to_string())?
        );
    } else {
        if output["sharded"].as_bool() == Some(true) {
            println!(
                "branch: {} -> {} (sharded, {} shards; {} bytes, {} ms)",
                output["source_path"].as_str().unwrap_or(""),
                output["target_path"].as_str().unwrap_or(""),
                output["shards_total"].as_u64().unwrap_or(0),
                output["bytes"].as_u64().unwrap_or(0),
                output["elapsed_ms"].as_u64().unwrap_or(0)
            );
        } else {
            println!(
                "branch: {} -> {} ({}; {} bytes, {} ms)",
                output["source_path"].as_str().unwrap_or(""),
                output["target_path"].as_str().unwrap_or(""),
                output["method"].as_str().unwrap_or("copy"),
                output["bytes"].as_u64().unwrap_or(0),
                output["elapsed_ms"].as_u64().unwrap_or(0)
            );
        }
        if let Some(report) = verification.as_ref() {
            print_report(report);
        } else if output["method"].as_str() == Some("copy") {
            eprintln!(
                "branch: reflink unavailable; used a full byte copy (correct, but not instant)"
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_root(label: &str) -> PathBuf {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "nonodb-branch-{label}-{}-{stamp}",
            std::process::id()
        ))
    }

    #[test]
    fn copy_file_preserves_bytes_permissions_and_fallback() {
        let root = temp_root("copy");
        fs::create_dir_all(&root).unwrap();
        let source = root.join("source");
        let target = root.join("target");
        fs::write(&source, vec![7u8; 64 * 1024]).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&source, fs::Permissions::from_mode(0o640)).unwrap();
        }
        let (bytes, method) = copy_file_mode(&source, &target, false).unwrap();
        assert_eq!(bytes, 64 * 1024);
        assert_eq!(method, Method::Copy);
        assert_eq!(fs::read(&target).unwrap(), fs::read(&source).unwrap());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&target).unwrap().permissions().mode() & 0o777,
                0o640
            );
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn reflink_is_used_when_the_filesystem_supports_it() {
        let root = temp_root("reflink");
        fs::create_dir_all(&root).unwrap();
        let source = root.join("source");
        let probe = root.join("probe");
        fs::write(&source, b"cow").unwrap();
        let supported = try_reflink(&source, &probe).is_ok();
        let _ = fs::remove_file(&probe);
        let target = root.join("target");
        let (_, method) = copy_file(&source, &target).unwrap();
        if supported {
            assert!(matches!(method, Method::Reflink | Method::Clonefile));
        } else {
            assert_eq!(method, Method::Copy);
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn apfs_clonefile_is_used() {
        let root = temp_root("apfs");
        fs::create_dir_all(&root).unwrap();
        let source = root.join("source");
        let target = root.join("target");
        fs::write(&source, vec![3u8; 1024 * 1024]).unwrap();
        let (bytes, method) = copy_file(&source, &target).unwrap();
        assert_eq!(bytes, 1024 * 1024);
        assert_eq!(method, Method::Clonefile);
        fs::remove_dir_all(root).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_reflink_is_used_on_a_cow_filesystem() {
        let Some(base) = std::env::var_os("NONODB_TEST_REFLINK_DIR") else {
            return;
        };
        let root = PathBuf::from(base).join(format!(
            "nonodb-reflink-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&root).unwrap();
        let source = root.join("source");
        let target = root.join("target");
        fs::write(&source, vec![9u8; 1024 * 1024]).unwrap();
        let (_, method) = copy_file(&source, &target).unwrap();
        assert_eq!(method, Method::Reflink);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn failed_copy_leaves_no_partial_target() {
        let root = temp_root("partial");
        fs::create_dir_all(&root).unwrap();
        let target = root.join("target");
        let error = copy_file_mode(&root.join("missing"), &target, false).unwrap_err();
        assert!(error.contains("metadata"));
        assert!(!target.exists());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn copy_tree_preserves_sidecar_layout() {
        let root = temp_root("tree");
        let source = root.join("source");
        let target = root.join("target");
        fs::create_dir_all(source.join("search/digest")).unwrap();
        fs::write(source.join("search/digest/seg-000001.seg"), b"search").unwrap();
        fs::create_dir_all(source.join("vector-ann/digest")).unwrap();
        fs::write(source.join("vector-ann/digest/ann.bin"), b"vectors").unwrap();
        let (_, method) = copy_file_mode(
            &source.join("search/digest/seg-000001.seg"),
            &root.join("probe"),
            false,
        )
        .unwrap();
        let mut stats = CopyStats { bytes: 0, method };
        copy_tree(&source, &target, &mut stats).unwrap();
        assert_eq!(
            fs::read(target.join("search/digest/seg-000001.seg")).unwrap(),
            b"search"
        );
        assert_eq!(
            fs::read(target.join("vector-ann/digest/ann.bin")).unwrap(),
            b"vectors"
        );
        assert_eq!(stats.bytes, 13);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn branch_does_not_copy_lock_file() {
        let root = temp_root("lock");
        let source_root = root.join("source");
        fs::create_dir_all(&source_root).unwrap();
        fs::write(source_root.join("data.mdb"), b"source bytes").unwrap();
        fs::write(source_root.join("lock.mdb"), b"must not be copied").unwrap();
        let options = Options {
            data_root: root.clone(),
            target: Some("clone".into()),
            snapshot: Some(source_root.join("data.mdb")),
            force: false,
            verify: false,
            no_sidecars: true,
            json: true,
            list: false,
            drop: false,
        };
        let (output, _) = run_branch(&options).unwrap();
        assert!(["reflink", "clonefile", "copy"].contains(&output["method"].as_str().unwrap()));
        assert_eq!(
            fs::read(root.join("clone/data.mdb")).unwrap(),
            b"source bytes"
        );
        assert!(!root.join("clone/lock.mdb").exists());
        assert!(source_root.join("lock.mdb").is_file());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn snapshot_directory_uses_the_newest_snapshot_file() {
        let root = temp_root("snapdir");
        fs::create_dir_all(&root).unwrap();
        fs::write(root.join("data-1000.mdb"), b"old").unwrap();
        fs::write(root.join("data-2000.mdb"), b"new").unwrap();
        let options = Options {
            data_root: root.join("data"),
            target: Some("clone".into()),
            snapshot: Some(root.clone()),
            force: false,
            verify: false,
            no_sidecars: true,
            json: true,
            list: false,
            drop: false,
        };
        match resolve_source(&options).unwrap() {
            SourceKind::Single { data, sidecar_root } => {
                assert_eq!(data, root.join("data-2000.mdb"));
                assert_eq!(sidecar_root, root);
            }
            SourceKind::Sharded { .. } => panic!("expected a single-store snapshot"),
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn parses_branch_options_and_rejects_duplicate_targets() {
        let options = parse_args(&[
            "app1-ci".into(),
            "--data".into(),
            "/tmp/nonodb".into(),
            "--from-snapshot".into(),
            "/tmp/snap/data-1.mdb".into(),
            "--force".into(),
            "--verify".into(),
            "--no-sidecars".into(),
            "--json".into(),
        ])
        .unwrap();
        assert_eq!(options.target.as_deref(), Some("app1-ci"));
        assert_eq!(options.data_root, PathBuf::from("/tmp/nonodb"));
        assert_eq!(
            options.snapshot,
            Some(PathBuf::from("/tmp/snap/data-1.mdb"))
        );
        assert!(options.force && options.verify && options.no_sidecars && options.json);
        assert!(parse_args(&["a".into(), "b".into()]).is_err());
    }

    #[test]
    fn merging_copy_methods_is_conservative() {
        assert_eq!(
            merge_method(Method::Reflink, Method::Reflink),
            Method::Reflink
        );
        assert_eq!(merge_method(Method::Reflink, Method::Copy), Method::Copy);
        assert_eq!(merge_method(Method::Clonefile, Method::Copy), Method::Copy);
    }
}
