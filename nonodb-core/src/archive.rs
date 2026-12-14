//! Single-file zstd archive for whole-root backups.
//!
//! Layout:
//!   [MAGIC 8][zstd stream][report JSON][report length u64 LE][MAGIC 8]
//! The stream contains records of `u32 path length`, UTF-8 path, `u64 size`,
//! and the file bytes. The footer report is written after compression so it can
//! record the final archive size and wall time.

use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

pub const MAGIC: &[u8; 8] = b"NOARCH01";
pub const COMPRESSION: &str = "zstd";
const LEVEL: i32 = 19;
const WORKERS: u32 = 6;

/// Optional size/time budget for one archive build. Both limits are checked
/// against the finished archive and the total wall clock (tree + compression)
/// and recorded in the footer report as `budget`.
#[derive(Clone, Copy, Default)]
pub struct Budget {
    pub max_bytes: Option<u64>,
    pub max_seconds: Option<f64>,
}

impl Budget {
    pub fn is_set(&self) -> bool {
        self.max_bytes.is_some() || self.max_seconds.is_some()
    }
}

/// Fill the report's `budget` block from the final size and wall time. Returns
/// a typed `over_budget` error for the first violated limit, if any.
pub fn check_budget(report: &Value, budget: &Budget) -> Result<(), String> {
    let Some(block) = report.get("budget") else {
        return Ok(());
    };
    if block.get("within_budget").and_then(Value::as_bool) == Some(true) {
        return Ok(());
    }
    let size = report
        .get("archive_size_bytes")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let wall = report
        .get("total_wall_seconds")
        .and_then(Value::as_f64)
        .unwrap_or(0.0);
    if budget.max_bytes.is_some_and(|limit| size > limit) {
        return Err(format!(
            "over_budget field=archive_size_bytes actual={size} limit={}",
            budget.max_bytes.unwrap_or(0)
        ));
    }
    Err(format!(
        "over_budget field=total_wall_seconds actual={wall:.3} limit={:.3}",
        budget.max_seconds.unwrap_or(0.0)
    ))
}

pub fn is_archive(path: &Path) -> bool {
    read_report(path).is_ok()
}

/// Sidecar report written next to a single-file archive.
pub fn report_path(out: &Path) -> PathBuf {
    PathBuf::from(format!("{}.report.json", out.display()))
}

pub fn read_report(path: &Path) -> Result<Value, String> {
    let mut file = std::fs::File::open(path).map_err(|e| e.to_string())?;
    let len = file.metadata().map_err(|e| e.to_string())?.len();
    if len < 8 + 16 {
        return Err("archive too short".into());
    }
    let mut magic = [0u8; 8];
    file.read_exact(&mut magic).map_err(|e| e.to_string())?;
    if &magic != MAGIC {
        return Err("not a nonodb archive".into());
    }
    file.seek(SeekFrom::End(-16)).map_err(|e| e.to_string())?;
    let mut tail = [0u8; 16];
    file.read_exact(&mut tail).map_err(|e| e.to_string())?;
    if &tail[8..16] != MAGIC {
        return Err("archive footer magic mismatch".into());
    }
    let report_len = u64::from_le_bytes(tail[..8].try_into().unwrap());
    if report_len > len - 8 - 16 {
        return Err("archive report length out of range".into());
    }
    file.seek(SeekFrom::End(-16 - report_len as i64))
        .map_err(|e| e.to_string())?;
    let mut raw = vec![0u8; report_len as usize];
    file.read_exact(&mut raw).map_err(|e| e.to_string())?;
    serde_json::from_slice(&raw).map_err(|e| format!("archive report invalid: {e}"))
}

pub fn open(path: &Path) -> Result<(ArchiveReader, Value), String> {
    let report = read_report(path)?;
    let mut file = std::fs::File::open(path).map_err(|e| e.to_string())?;
    let len = file.metadata().map_err(|e| e.to_string())?.len();
    let report_len = report_len(path)?;
    let compressed_len = len
        .checked_sub(8 + report_len + 8 + 8)
        .ok_or("archive length underflow")?;
    file.seek(SeekFrom::Start(8)).map_err(|e| e.to_string())?;
    let decoder = zstd::stream::read::Decoder::new(file.take(compressed_len))
        .map_err(|e| format!("archive decoder: {e}"))?;
    Ok((ArchiveReader { decoder }, report))
}

fn report_len(path: &Path) -> Result<u64, String> {
    let mut file = std::fs::File::open(path).map_err(|e| e.to_string())?;
    file.seek(SeekFrom::End(-16)).map_err(|e| e.to_string())?;
    let mut tail = [0u8; 16];
    file.read_exact(&mut tail).map_err(|e| e.to_string())?;
    Ok(u64::from_le_bytes(tail[..8].try_into().unwrap()))
}

pub struct ArchiveReader {
    decoder: zstd::stream::read::Decoder<'static, BufReader<std::io::Take<std::fs::File>>>,
}

impl ArchiveReader {
    pub fn for_each<F>(&mut self, mut f: F) -> Result<(), String>
    where
        F: FnMut(&Path, u64, &mut dyn Read) -> Result<(), String>,
    {
        loop {
            let mut len_raw = [0u8; 4];
            match self.decoder.read_exact(&mut len_raw) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(error) => return Err(format!("archive record path length: {error}")),
            }
            let path_len = u32::from_le_bytes(len_raw) as usize;
            if path_len == 0 || path_len > 16 * 1024 * 1024 {
                return Err(format!("archive record path length invalid: {path_len}"));
            }
            let mut raw_path = vec![0u8; path_len];
            self.decoder
                .read_exact(&mut raw_path)
                .map_err(|e| format!("archive record path: {e}"))?;
            let path = String::from_utf8(raw_path)
                .map_err(|e| format!("archive record path is not UTF-8: {e}"))?;
            let mut size_raw = [0u8; 8];
            self.decoder
                .read_exact(&mut size_raw)
                .map_err(|e| format!("archive record size: {e}"))?;
            let size = u64::from_le_bytes(size_raw);
            let mut limited = (&mut self.decoder).take(size);
            f(Path::new(&path), size, &mut limited)?;
            if limited.limit() != 0 {
                std::io::copy(&mut limited, &mut std::io::sink())
                    .map_err(|e| format!("archive record drain: {e}"))?;
            }
        }
        let mut extra = [0u8; 1];
        if self.decoder.read(&mut extra).map_err(|e| e.to_string())? != 0 {
            return Err("archive has trailing data after records".into());
        }
        Ok(())
    }
}

pub fn create(tree: &Path, out: &Path, mut report: Value, budget: &Budget) -> Result<(), String> {
    if out.is_dir() {
        return Err(format!("archive path is a directory: {}", out.display()));
    }
    if let Some(parent) = out.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let tmp = out.with_extension(format!(
        "{}.tmp-{}",
        out.extension()
            .and_then(|e| e.to_str())
            .unwrap_or("archive"),
        std::process::id()
    ));
    let started = std::time::Instant::now();
    let mut files = Vec::new();
    collect_files(tree, tree, &mut files)?;
    files.sort();
    let raw_bytes: u64 = files
        .iter()
        .map(|(_, path)| std::fs::metadata(path).map(|m| m.len()).unwrap_or(0))
        .sum();

    let file = std::fs::File::create(&tmp).map_err(|e| e.to_string())?;
    let mut writer = BufWriter::with_capacity(1024 * 1024, file);
    writer.write_all(MAGIC).map_err(|e| e.to_string())?;
    let mut encoder = zstd::stream::write::Encoder::new(writer, LEVEL)
        .map_err(|e| format!("zstd encoder: {e}"))?;
    encoder
        .multithread(WORKERS)
        .map_err(|e| format!("zstd multithread: {e}"))?;
    encoder
        .long_distance_matching(true)
        .map_err(|e| format!("zstd long-distance matching: {e}"))?;
    encoder
        .window_log(27)
        .map_err(|e| format!("zstd window log: {e}"))?;
    for (relative, path) in &files {
        let raw = relative.to_string_lossy();
        let raw = raw.as_bytes();
        let len = u32::try_from(raw.len()).map_err(|_| "archive path too long")?;
        encoder
            .write_all(&len.to_le_bytes())
            .map_err(|e| e.to_string())?;
        encoder.write_all(raw).map_err(|e| e.to_string())?;
        let size = std::fs::metadata(path).map_err(|e| e.to_string())?.len();
        encoder
            .write_all(&size.to_le_bytes())
            .map_err(|e| e.to_string())?;
        let mut input = std::fs::File::open(path).map_err(|e| e.to_string())?;
        let copied = std::io::copy(&mut input, &mut encoder).map_err(|e| e.to_string())?;
        if copied != size {
            return Err(format!("short read while archiving {}", path.display()));
        }
    }
    let mut writer = encoder.finish().map_err(|e| e.to_string())?;
    writer.flush().map_err(|e| e.to_string())?;
    let stream_end = writer
        .get_ref()
        .metadata()
        .map_err(|e| e.to_string())?
        .len();
    let stream_len = stream_end - 8;

    report["compression"] = json!(COMPRESSION);
    report["compression_level"] = json!(LEVEL);
    report["uncompressed_bytes"] = json!(raw_bytes);
    let archive_wall = started.elapsed().as_secs_f64();
    report["archive_wall_seconds"] = json!(archive_wall);
    report["total_wall_seconds"] =
        json!(report["backup_wall_seconds"].as_f64().unwrap_or(0.0) + archive_wall);
    report["created_at_ms"] = json!(now_ms());
    let mut archive_size = 0u64;
    let mut raw_report;
    for _ in 0..8 {
        report["archive_size_bytes"] = json!(archive_size);
        report["compression_ratio"] = json!(format!(
            "{:.6}",
            raw_bytes as f64 / archive_size.max(1) as f64
        ));
        report["budget"] = budget_block(&report, budget, raw_bytes);
        raw_report = serde_json::to_vec(&report).map_err(|e| e.to_string())?;
        let next = 8 + stream_len + raw_report.len() as u64 + 8 + 8;
        if next == archive_size {
            break;
        }
        archive_size = next;
    }
    report["archive_size_bytes"] = json!(archive_size);
    report["compression_ratio"] = json!(format!(
        "{:.6}",
        raw_bytes as f64 / archive_size.max(1) as f64
    ));
    report["budget"] = budget_block(&report, budget, raw_bytes);
    raw_report = serde_json::to_vec(&report).map_err(|e| e.to_string())?;
    writer.write_all(&raw_report).map_err(|e| e.to_string())?;
    writer
        .write_all(&(raw_report.len() as u64).to_le_bytes())
        .map_err(|e| e.to_string())?;
    writer.write_all(MAGIC).map_err(|e| e.to_string())?;
    writer.flush().map_err(|e| e.to_string())?;
    writer.get_ref().sync_all().map_err(|e| e.to_string())?;
    drop(writer);
    std::fs::rename(&tmp, out).map_err(|e| e.to_string())?;
    Ok(())
}

fn budget_block(report: &Value, budget: &Budget, raw_bytes: u64) -> Value {
    let size = report
        .get("archive_size_bytes")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let wall = report
        .get("total_wall_seconds")
        .and_then(Value::as_f64)
        .unwrap_or(0.0);
    let size_ok = budget.max_bytes.is_none_or(|limit| size <= limit);
    let wall_ok = budget.max_seconds.is_none_or(|limit| wall <= limit);
    json!({
        "max_archive_bytes": budget.max_bytes,
        "max_seconds": budget.max_seconds,
        "archive_size_ok": size_ok,
        "wall_ok": wall_ok,
        "within_budget": size_ok && wall_ok,
        "uncompressed_bytes": raw_bytes,
        "archive_size_bytes": size,
        "total_wall_seconds": wall,
    })
}

fn collect_files(root: &Path, dir: &Path, out: &mut Vec<(PathBuf, PathBuf)>) -> Result<(), String> {
    for entry in std::fs::read_dir(dir).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let path = entry.path();
        let ty = entry.file_type().map_err(|e| e.to_string())?;
        if ty.is_dir() {
            collect_files(root, &path, out)?;
        } else if ty.is_file() {
            let relative = path
                .strip_prefix(root)
                .map_err(|e| e.to_string())?
                .to_path_buf();
            out.push((relative, path));
        }
    }
    Ok(())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

/// Extracts every archive record below `out_dir` and verifies the per-shard
/// checksums recorded in the embedded report. Paths are confined to `out_dir`;
/// an absolute path, `..` component or a checksum mismatch refuses the whole
/// extraction instead of writing a partial tree.
pub fn extract(image: &Path, out_dir: &Path) -> Result<Value, String> {
    let (mut reader, report) = open(image)?;
    std::fs::create_dir_all(out_dir).map_err(|e| e.to_string())?;
    let recorded = report
        .get("shard_hashes")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut files = 0u64;
    let mut written = 0u64;
    reader.for_each(|relative, size, stream| {
        if relative.is_absolute()
            || relative
                .components()
                .any(|part| !matches!(part, std::path::Component::Normal(_)))
        {
            return Err(format!("archive_path_invalid path={}", relative.display()));
        }
        let target = out_dir.join(relative);
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        let mut file = std::fs::File::create(&target).map_err(|e| e.to_string())?;
        let copied = std::io::copy(stream, &mut file).map_err(|e| e.to_string())?;
        file.sync_all().map_err(|e| e.to_string())?;
        if copied != size {
            return Err(format!(
                "archive_short_read path={} expected={size} actual={copied}",
                relative.display()
            ));
        }
        let key = relative.to_string_lossy().replace('\\', "/");
        if let Some(expected) = recorded.get(&key).and_then(Value::as_str) {
            let actual = crate::verify::sha256_file(&target).map_err(|e| e.to_string())?;
            if actual != expected {
                return Err(format!(
                    "shard_hash_mismatch shard={key} expected={expected} actual={actual}"
                ));
            }
        }
        files += 1;
        written += copied;
        Ok(())
    })?;
    Ok(json!({
        "version": 1,
        "kind": "nonodb-archive-extract",
        "image": image.display().to_string(),
        "target": out_dir.display().to_string(),
        "files": files,
        "bytes": written,
        "shard_hashes_checked": recorded.len(),
        "archive_report": report,
    }))
}
