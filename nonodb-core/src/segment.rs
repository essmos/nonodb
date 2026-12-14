//! Append-only column-bucket segment files (`.seg`).
//!
//! A segment contains a fixed header, compressed bucket bodies, a 48-byte
//! directory and a fixed footer. It is written once and only read afterwards.
//! Every offset, length and checksum is validated before it is used; corrupted
//! files return [`Error`] instead of panicking.
//!
//! ```text
//! HEADER 128 B
//! BUCKET BODIES (32 KiB blocks, optional zstd/lz4 per block)
//! ZONE-MAP SIDECAR (16 B per bucket: min_key/max_key; kept out of the 48 B directory)
//! DIRECTORY (48 B per bucket, sorted by bucket_id)
//! FOOTER 64 B
//! ```
//!
//! The sidecar is an implementation detail needed to preserve the optional
//! `min_key`/`max_key` metadata while keeping directory entries at exactly
//! 48 bytes, as required by the on-disk format.

use std::borrow::Cow;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crc32fast::Hasher;
use memmap2::Mmap;

use crate::error::{Error, Result};

pub const MAGIC: &[u8; 4] = b"NSEG";
pub const FOOTER_MAGIC: &[u8; 8] = b"NSEGEND\0";
pub const VERSION: u16 = 1;
pub const HEADER_LEN: usize = 128;
pub const FOOTER_LEN: usize = 64;
/// Directory entries are exactly 48 bytes on disk.
pub const DIRECTORY_ENTRY_LEN: usize = 48;
pub const BLOCK_BYTES: usize = 32 * 1024;
/// Per-entry optional key zone map kept in the sidecar (2 x i64).
const ZONE_ENTRY_LEN: usize = 16;
const MAX_BUCKETS: u32 = 1_000_000;

/// Aliases for callers that prefer the `_SIZE` suffix.
pub const HEADER_SIZE: usize = HEADER_LEN;
pub const FOOTER_SIZE: usize = FOOTER_LEN;
pub const BLOCK_SIZE: usize = BLOCK_BYTES;

/// Compression codec used for every block in a segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Codec {
    None,
    Zstd,
    Lz4,
}

impl Codec {
    /// Numeric codec id stored in the header.
    pub fn id(self) -> u8 {
        match self {
            Self::None => 0,
            Self::Zstd => 1,
            Self::Lz4 => 2,
        }
    }

    /// Parse a codec id from disk.
    pub fn from_id(id: u8) -> Result<Self> {
        match id {
            0 => Ok(Self::None),
            1 => Ok(Self::Zstd),
            2 => Ok(Self::Lz4),
            other => Err(segment_error(format!("unknown segment codec id {other}"))),
        }
    }
}

/// Fixed header metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentHeader {
    pub coll_id: u32,
    pub shard_id: u32,
    pub first_bucket: u64,
    pub last_bucket: u64,
    pub bucket_count: u32,
    pub row_count: u64,
    pub created_unix: u64,
    pub codec: Codec,
}

/// One 48-byte directory entry plus its optional zone-map sidecar fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BucketEntry {
    pub bucket_id: u64,
    pub offset: u64,
    pub len: u32,
    pub rows: u32,
    pub min_ts: i64,
    pub max_ts: i64,
    pub min_key: Option<i64>,
    pub max_key: Option<i64>,
    pub crc32: u32,
}

/// Result of sealing a segment.
#[derive(Clone, Debug)]
pub struct SegmentInfo {
    pub path: PathBuf,
    pub header: SegmentHeader,
    pub entries: Vec<BucketEntry>,
    pub body_bytes: u64,
}

fn segment_error(message: impl Into<String>) -> Error {
    Error::Query(format!("segment: {}", message.into()))
}

fn crc(bytes: &[u8]) -> u32 {
    crc32fast::hash(bytes)
}

fn get_u16(buf: &[u8], at: usize) -> Result<u16> {
    let end = at
        .checked_add(2)
        .ok_or_else(|| segment_error("offset overflow"))?;
    let bytes = buf
        .get(at..end)
        .ok_or_else(|| segment_error("truncated u16"))?;
    Ok(u16::from_le_bytes([bytes[0], bytes[1]]))
}

fn get_u32(buf: &[u8], at: usize) -> Result<u32> {
    let end = at
        .checked_add(4)
        .ok_or_else(|| segment_error("offset overflow"))?;
    let bytes = buf
        .get(at..end)
        .ok_or_else(|| segment_error("truncated u32"))?;
    Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

fn get_u64(buf: &[u8], at: usize) -> Result<u64> {
    let end = at
        .checked_add(8)
        .ok_or_else(|| segment_error("offset overflow"))?;
    let bytes = buf
        .get(at..end)
        .ok_or_else(|| segment_error("truncated u64"))?;
    Ok(u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]))
}

fn get_i64(buf: &[u8], at: usize) -> Result<i64> {
    Ok(get_u64(buf, at)? as i64)
}

fn put_u16(buf: &mut [u8], at: usize, value: u16) {
    buf[at..at + 2].copy_from_slice(&value.to_le_bytes());
}

fn put_u32(buf: &mut [u8], at: usize, value: u32) {
    buf[at..at + 4].copy_from_slice(&value.to_le_bytes());
}

fn put_u64(buf: &mut [u8], at: usize, value: u64) {
    buf[at..at + 8].copy_from_slice(&value.to_le_bytes());
}

fn put_i64(buf: &mut [u8], at: usize, value: i64) {
    buf[at..at + 8].copy_from_slice(&value.to_le_bytes());
}

fn encode_header(header: &SegmentHeader) -> [u8; HEADER_LEN] {
    let mut out = [0u8; HEADER_LEN];
    out[..4].copy_from_slice(MAGIC);
    put_u16(&mut out, 4, VERSION);
    put_u16(&mut out, 6, 0); // flags
    put_u32(&mut out, 8, header.coll_id);
    put_u32(&mut out, 12, header.shard_id);
    put_u64(&mut out, 16, header.first_bucket);
    put_u64(&mut out, 24, header.last_bucket);
    put_u32(&mut out, 32, header.bucket_count);
    put_u64(&mut out, 36, header.row_count);
    put_u64(&mut out, 44, header.created_unix);
    out[52] = header.codec.id();
    let checksum = crc(&out[..124]);
    put_u32(&mut out, 124, checksum);
    out
}

fn decode_header(buf: &[u8]) -> Result<SegmentHeader> {
    if buf.len() < HEADER_LEN {
        return Err(segment_error("truncated header"));
    }
    if buf.get(..4) != Some(MAGIC) {
        return Err(segment_error("bad header magic"));
    }
    let version = get_u16(buf, 4)?;
    if version != VERSION {
        return Err(segment_error(format!(
            "unsupported segment version {version}"
        )));
    }
    if get_u32(buf, 124)? != crc(&buf[..124]) {
        return Err(segment_error("header crc mismatch"));
    }
    let bucket_count = get_u32(buf, 32)?;
    if bucket_count > MAX_BUCKETS {
        return Err(segment_error("bucket count out of range"));
    }
    Ok(SegmentHeader {
        coll_id: get_u32(buf, 8)?,
        shard_id: get_u32(buf, 12)?,
        first_bucket: get_u64(buf, 16)?,
        last_bucket: get_u64(buf, 24)?,
        bucket_count,
        row_count: get_u64(buf, 36)?,
        created_unix: get_u64(buf, 44)?,
        codec: Codec::from_id(
            *buf.get(52)
                .ok_or_else(|| segment_error("truncated header"))?,
        )?,
    })
}

fn encode_entry(entry: &BucketEntry) -> [u8; DIRECTORY_ENTRY_LEN] {
    let mut out = [0u8; DIRECTORY_ENTRY_LEN];
    put_u64(&mut out, 0, entry.bucket_id);
    put_u64(&mut out, 8, entry.offset);
    put_u32(&mut out, 16, entry.len);
    put_u32(&mut out, 20, entry.rows);
    put_i64(&mut out, 24, entry.min_ts);
    put_i64(&mut out, 32, entry.max_ts);
    put_u32(&mut out, 40, entry.crc32);
    // 44..48 reserved, zeroed.
    out
}

fn decode_entry(buf: &[u8]) -> Result<BucketEntry> {
    if buf.len() < DIRECTORY_ENTRY_LEN {
        return Err(segment_error("truncated directory entry"));
    }
    Ok(BucketEntry {
        bucket_id: get_u64(buf, 0)?,
        offset: get_u64(buf, 8)?,
        len: get_u32(buf, 16)?,
        rows: get_u32(buf, 20)?,
        min_ts: get_i64(buf, 24)?,
        max_ts: get_i64(buf, 32)?,
        min_key: None,
        max_key: None,
        crc32: get_u32(buf, 40)?,
    })
}

fn encode_zone(entry: &BucketEntry) -> [u8; ZONE_ENTRY_LEN] {
    let mut out = [0u8; ZONE_ENTRY_LEN];
    put_i64(&mut out, 0, entry.min_key.unwrap_or(i64::MIN));
    put_i64(&mut out, 8, entry.max_key.unwrap_or(i64::MAX));
    out
}

fn decode_zone(buf: &[u8]) -> Result<(Option<i64>, Option<i64>)> {
    if buf.len() < ZONE_ENTRY_LEN {
        return Err(segment_error("truncated zone map entry"));
    }
    let min = get_i64(buf, 0)?;
    let max = get_i64(buf, 8)?;
    Ok((
        Some(min).filter(|value| *value != i64::MIN),
        Some(max).filter(|value| *value != i64::MAX),
    ))
}

fn compress_block(codec: Codec, raw: &[u8]) -> Result<Vec<u8>> {
    match codec {
        Codec::None => Ok(raw.to_vec()),
        Codec::Zstd => zstd::bulk::compress(raw, 1)
            .map_err(|error| segment_error(format!("zstd compression failed: {error}"))),
        Codec::Lz4 => Ok(lz4_flex::block::compress(raw)),
    }
}

fn decompress_block(codec: Codec, raw_len: usize, compressed: &[u8]) -> Result<Vec<u8>> {
    if raw_len == 0 || raw_len > BLOCK_BYTES {
        return Err(segment_error("invalid raw block length"));
    }
    let out = match codec {
        Codec::None => compressed.to_vec(),
        Codec::Zstd => zstd::bulk::decompress(compressed, raw_len)
            .map_err(|error| segment_error(format!("zstd decompression failed: {error}")))?,
        Codec::Lz4 => lz4_flex::block::decompress(compressed, raw_len)
            .map_err(|error| segment_error(format!("lz4 decompression failed: {error}")))?,
    };
    if out.len() != raw_len {
        return Err(segment_error("decompressed block length mismatch"));
    }
    Ok(out)
}

fn encode_body(codec: Codec, encoded_body: &[u8]) -> Result<Vec<u8>> {
    if codec == Codec::None {
        return Ok(encoded_body.to_vec());
    }
    let blocks: Vec<&[u8]> = encoded_body.chunks(BLOCK_BYTES).collect();
    let block_count =
        u32::try_from(blocks.len()).map_err(|_| segment_error("too many body blocks"))?;
    let mut compressed = Vec::with_capacity(blocks.len());
    let mut table_len = 4usize;
    for block in &blocks {
        let packed = compress_block(codec, block)?;
        table_len = table_len
            .checked_add(8 + packed.len())
            .ok_or_else(|| segment_error("encoded body size overflow"))?;
        compressed.push(packed);
    }
    let mut out = Vec::with_capacity(table_len);
    out.extend_from_slice(&block_count.to_le_bytes());
    for (block, packed) in blocks.iter().zip(&compressed) {
        let packed_len =
            u32::try_from(packed.len()).map_err(|_| segment_error("compressed block too large"))?;
        let raw_len =
            u32::try_from(block.len()).map_err(|_| segment_error("raw block too large"))?;
        out.extend_from_slice(&packed_len.to_le_bytes());
        out.extend_from_slice(&raw_len.to_le_bytes());
    }
    for packed in compressed {
        out.extend_from_slice(&packed);
    }
    Ok(out)
}

fn decode_body(codec: Codec, body: &[u8]) -> Result<Vec<u8>> {
    if codec == Codec::None {
        return Ok(body.to_vec());
    }
    if body.len() < 4 {
        return Err(segment_error("truncated bucket body"));
    }
    let blocks = get_u32(body, 0)? as usize;
    let table_len = blocks
        .checked_mul(8)
        .and_then(|value| value.checked_add(4))
        .ok_or_else(|| segment_error("bucket block table overflow"))?;
    if table_len > body.len() {
        return Err(segment_error("truncated bucket block table"));
    }
    let mut packed_at = table_len;
    let mut out = Vec::new();
    for block in 0..blocks {
        let at = 4 + block * 8;
        let packed_len = get_u32(body, at)? as usize;
        let raw_len = get_u32(body, at + 4)? as usize;
        let end = packed_at
            .checked_add(packed_len)
            .ok_or_else(|| segment_error("bucket block offset overflow"))?;
        let packed = body
            .get(packed_at..end)
            .ok_or_else(|| segment_error("truncated compressed bucket block"))?;
        out.extend_from_slice(&decompress_block(codec, raw_len, packed)?);
        packed_at = end;
    }
    if packed_at != body.len() {
        return Err(segment_error("trailing bytes in bucket body"));
    }
    Ok(out)
}

/// Append-only segment writer.
pub struct SegmentWriter {
    file: File,
    path: PathBuf,
    header: SegmentHeader,
    entries: Vec<BucketEntry>,
    body_crc: Hasher,
    offset: u64,
    finished: bool,
}

impl SegmentWriter {
    /// Create a new segment. An existing file is replaced.
    pub fn create(path: &Path, mut header: SegmentHeader) -> Result<Self> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        // Replacing an existing segment: remove it first so Windows does not
        // reject truncation while an old mapping or handle is still open.
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(path)?;
        header.bucket_count = 0;
        header.row_count = 0;
        header.first_bucket = 0;
        header.last_bucket = 0;
        file.write_all(&encode_header(&header))?;
        file.sync_all()?;
        Ok(Self {
            file,
            path: path.to_path_buf(),
            header,
            entries: Vec::new(),
            body_crc: Hasher::new(),
            offset: HEADER_LEN as u64,
            finished: false,
        })
    }

    /// Append one encoded bucket body. Bucket ids must strictly increase.
    #[allow(clippy::too_many_arguments)]
    pub fn append(
        &mut self,
        bucket_id: u64,
        rows: u32,
        encoded_body: &[u8],
        min_ts: i64,
        max_ts: i64,
        min_key: Option<i64>,
        max_key: Option<i64>,
    ) -> Result<()> {
        if self.finished {
            return Err(segment_error("append after finish"));
        }
        if let Some(last) = self.entries.last() {
            if bucket_id <= last.bucket_id {
                return Err(segment_error("bucket ids must strictly increase"));
            }
        }
        let body = encode_body(self.header.codec, encoded_body)?;
        let len = u32::try_from(body.len())
            .map_err(|_| segment_error("encoded bucket body too large"))?;
        let entry = BucketEntry {
            bucket_id,
            offset: self.offset,
            len,
            rows,
            min_ts,
            max_ts,
            min_key,
            max_key,
            crc32: crc(encoded_body),
        };
        self.file.write_all(&body)?;
        self.offset = self
            .offset
            .checked_add(u64::from(len))
            .ok_or_else(|| segment_error("segment offset overflow"))?;
        self.body_crc.update(encoded_body);
        self.header.bucket_count = u32::try_from(self.entries.len() + 1)
            .map_err(|_| segment_error("too many buckets in segment"))?;
        self.header.row_count = self
            .header
            .row_count
            .checked_add(u64::from(rows))
            .ok_or_else(|| segment_error("segment row count overflow"))?;
        if self.entries.is_empty() {
            self.header.first_bucket = bucket_id;
        }
        self.header.last_bucket = bucket_id;
        self.entries.push(entry);
        Ok(())
    }

    /// Seal the segment and return its metadata.
    pub fn finish(mut self) -> Result<SegmentInfo> {
        self.finish_ref()?;
        let body_bytes = self.body_bytes();
        Ok(SegmentInfo {
            path: self.path,
            header: self.header,
            entries: self.entries,
            body_bytes,
        })
    }

    /// Seal in place. Useful before checking the write-after-finish guard.
    pub fn finish_ref(&mut self) -> Result<()> {
        if self.finished {
            return Err(segment_error("segment already finished"));
        }
        let entries_len =
            u64::try_from(self.entries.len()).map_err(|_| segment_error("too many buckets"))?;
        let zone_len = entries_len
            .checked_mul(ZONE_ENTRY_LEN as u64)
            .ok_or_else(|| segment_error("zone map size overflow"))?;
        let directory_offset = self
            .offset
            .checked_add(zone_len)
            .ok_or_else(|| segment_error("directory offset overflow"))?;
        let directory_len = entries_len
            .checked_mul(DIRECTORY_ENTRY_LEN as u64)
            .and_then(|len| u32::try_from(len).ok())
            .ok_or_else(|| segment_error("directory too large"))?;

        let mut zones = Vec::with_capacity(self.entries.len() * ZONE_ENTRY_LEN);
        let mut directory = Vec::with_capacity(self.entries.len() * DIRECTORY_ENTRY_LEN);
        for entry in &self.entries {
            zones.extend_from_slice(&encode_zone(entry));
            directory.extend_from_slice(&encode_entry(entry));
        }
        self.file.write_all(&zones)?;
        self.file.write_all(&directory)?;

        let mut footer = [0u8; FOOTER_LEN];
        put_u64(&mut footer, 0, directory_offset);
        put_u32(&mut footer, 8, directory_len);
        put_u32(&mut footer, 12, self.body_crc.clone().finalize());
        footer[16..24].copy_from_slice(FOOTER_MAGIC);
        // 24..60 reserved.
        let footer_crc = crc(&footer[..60]);
        put_u32(&mut footer, 60, footer_crc);
        self.file.write_all(&footer)?;

        // Counts are only known now; rewrite the fixed header in place.
        self.file.seek(SeekFrom::Start(0))?;
        self.file.write_all(&encode_header(&self.header))?;
        self.file.flush()?;
        self.file.sync_all()?;
        sync_parent(&self.path)?;
        self.finished = true;
        Ok(())
    }

    fn body_bytes(&self) -> u64 {
        self.entries.iter().map(|entry| u64::from(entry.len)).sum()
    }
}

type DecodedCache = (
    std::collections::HashMap<u64, std::sync::Arc<[u8]>>,
    std::collections::VecDeque<u64>,
);

/// Read-only segment reader backed by a read-only mmap.
pub struct SegmentReader {
    path: PathBuf,
    mmap: Mmap,
    header: SegmentHeader,
    entries: Vec<BucketEntry>,
    body_end: usize,
    body_crc32: u32,
    verified_buckets: std::sync::Mutex<std::collections::HashSet<u64>>,
    decoded_cache: std::sync::Mutex<DecodedCache>,
}

type DecodedSegmentKey = (PathBuf, u64, u64);
type DecodedSegmentCache = (
    std::collections::HashMap<DecodedSegmentKey, std::sync::Arc<[u8]>>,
    std::collections::VecDeque<DecodedSegmentKey>,
);

fn decoded_segment_cache() -> &'static std::sync::Mutex<DecodedSegmentCache> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<DecodedSegmentCache>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(|| {
        std::sync::Mutex::new((
            std::collections::HashMap::new(),
            std::collections::VecDeque::new(),
        ))
    })
}

type SegmentReaderKey = (PathBuf, u64, u128);
type SegmentReaderCache =
    std::collections::HashMap<SegmentReaderKey, std::sync::Arc<SegmentReader>>;

static SEGMENT_READERS: std::sync::OnceLock<std::sync::Mutex<SegmentReaderCache>> =
    std::sync::OnceLock::new();

fn segment_reader_cache() -> &'static std::sync::Mutex<SegmentReaderCache> {
    SEGMENT_READERS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

impl SegmentReader {
    /// Opens a segment through a process-wide immutable-reader cache.
    pub fn open_cached(path: &Path) -> Result<std::sync::Arc<Self>> {
        let meta = std::fs::metadata(path)?;
        let len = meta.len();
        let mtime = meta
            .modified()
            .ok()
            .and_then(|value| value.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |value| value.as_nanos());
        let key = (path.to_path_buf(), len, mtime);
        if let Ok(cache) = segment_reader_cache().lock() {
            if let Some(reader) = cache.get(&key) {
                return Ok(std::sync::Arc::clone(reader));
            }
        }
        let reader = std::sync::Arc::new(Self::open(path)?);
        if let Ok(mut cache) = segment_reader_cache().lock() {
            cache.insert(key, std::sync::Arc::clone(&reader));
        }
        Ok(reader)
    }

    /// Open a segment file read-only and validate its structure.
    pub fn open(path: &Path) -> Result<Self> {
        let file = File::open(path)?;
        let len = usize::try_from(file.metadata()?.len())
            .map_err(|_| segment_error("segment file too large to map"))?;
        if len < HEADER_LEN + FOOTER_LEN {
            return Err(segment_error("file too short for header and footer"));
        }
        // SAFETY: the file is opened read-only; the format forbids truncation
        // while a reader is alive, and the mapping never outlives the file.
        let mmap = unsafe { Mmap::map(&file)? };
        Self::from_mmap(path, mmap, len)
    }

    fn from_mmap(path: &Path, mmap: Mmap, len: usize) -> Result<Self> {
        let header = decode_header(&mmap[..HEADER_LEN])?;
        let footer_at = len - FOOTER_LEN;
        let footer = &mmap[footer_at..];
        if footer.get(16..24) != Some(FOOTER_MAGIC) {
            return Err(segment_error("bad footer magic"));
        }
        if get_u32(footer, 60)? != crc(&footer[..60]) {
            return Err(segment_error("footer crc mismatch"));
        }
        let directory_offset = usize::try_from(get_u64(footer, 0)?)
            .map_err(|_| segment_error("directory offset does not fit in usize"))?;
        let directory_len = get_u32(footer, 8)? as usize;
        let body_crc32 = get_u32(footer, 12)?;
        if directory_offset < HEADER_LEN {
            return Err(segment_error("directory overlaps header"));
        }
        if !directory_len.is_multiple_of(DIRECTORY_ENTRY_LEN) {
            return Err(segment_error("directory length is not a multiple of 48"));
        }
        let directory_end = directory_offset
            .checked_add(directory_len)
            .ok_or_else(|| segment_error("directory offset overflow"))?;
        if directory_end != footer_at {
            return Err(segment_error("directory does not end at footer"));
        }
        let entry_count = directory_len / DIRECTORY_ENTRY_LEN;
        if entry_count != header.bucket_count as usize {
            return Err(segment_error("header bucket count mismatch"));
        }
        let zone_len = entry_count
            .checked_mul(ZONE_ENTRY_LEN)
            .ok_or_else(|| segment_error("zone map size overflow"))?;
        let zone_offset = directory_offset
            .checked_sub(zone_len)
            .ok_or_else(|| segment_error("zone map overlaps header"))?;
        if zone_offset < HEADER_LEN {
            return Err(segment_error("zone map overlaps header"));
        }
        let directory = &mmap[directory_offset..directory_end];
        let zones = &mmap[zone_offset..directory_offset];

        let mut entries = Vec::with_capacity(entry_count);
        let (chunks, _) = directory.as_chunks::<DIRECTORY_ENTRY_LEN>();
        for (index, chunk) in chunks.iter().enumerate() {
            let mut entry = decode_entry(chunk)?;
            let zone = &zones[index * ZONE_ENTRY_LEN..(index + 1) * ZONE_ENTRY_LEN];
            let (min_key, max_key) = decode_zone(zone)?;
            entry.min_key = min_key;
            entry.max_key = max_key;
            validate_entry(&entry, zone_offset as u64, header.codec)?;
            if let Some(previous) = entries.last() {
                let previous: &BucketEntry = previous;
                if entry.bucket_id <= previous.bucket_id {
                    return Err(segment_error("directory bucket ids are not increasing"));
                }
                let previous_end = previous.offset + u64::from(previous.len);
                if entry.offset < previous_end {
                    return Err(segment_error("directory body ranges overlap"));
                }
            }
            entries.push(entry);
        }

        if let (Some(first), Some(last)) = (entries.first(), entries.last()) {
            if first.bucket_id != header.first_bucket || last.bucket_id != header.last_bucket {
                return Err(segment_error("header bucket range mismatch"));
            }
        } else if header.first_bucket != 0 || header.last_bucket != 0 {
            return Err(segment_error("empty segment has a non-empty bucket range"));
        }
        let rows: u64 = entries.iter().map(|entry| u64::from(entry.rows)).sum();
        if rows != header.row_count {
            return Err(segment_error("header row count mismatch"));
        }

        Ok(Self {
            path: path.to_path_buf(),
            mmap,
            header,
            entries,
            body_end: zone_offset,
            body_crc32,
            verified_buckets: std::sync::Mutex::new(std::collections::HashSet::new()),
            decoded_cache: std::sync::Mutex::new((
                std::collections::HashMap::new(),
                std::collections::VecDeque::new(),
            )),
        })
    }

    pub fn header(&self) -> &SegmentHeader {
        &self.header
    }

    pub fn entries(&self) -> &[BucketEntry] {
        &self.entries
    }

    /// Alias for [`SegmentReader::entries`].
    pub fn directory(&self) -> &[BucketEntry] {
        &self.entries
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn iter_entries(&self) -> impl Iterator<Item = &BucketEntry> {
        self.entries.iter()
    }

    /// Iterate over `(bucket_id, Result<body>)`.
    pub fn iter(&self) -> impl Iterator<Item = Result<(u64, Vec<u8>)>> + '_ {
        self.entries
            .iter()
            .map(|entry| self.read_entry(entry).map(|body| (entry.bucket_id, body)))
    }

    pub fn last_bucket(&self) -> Option<u64> {
        self.entries.last().map(|entry| entry.bucket_id)
    }

    /// Read one bucket by id. The returned bytes are exactly `encoded_body`.
    pub fn read_bucket(&self, bucket_id: u64) -> Result<Option<Vec<u8>>> {
        Ok(self.read_bucket_cow(bucket_id)?.map(Cow::into_owned))
    }

    /// Reads a bucket as a borrowed slice when the segment codec is `None`.
    /// This is what keeps a segment scan close to an LMDB scan: raw bodies are
    /// already compressed at the column-block level, so copying them into a
    /// second buffer only adds memory bandwidth.
    pub fn read_bucket_cow(&self, bucket_id: u64) -> Result<Option<Cow<'_, [u8]>>> {
        let Ok(index) = self
            .entries
            .binary_search_by_key(&bucket_id, |entry| entry.bucket_id)
        else {
            return Ok(None);
        };
        self.read_entry_cow(&self.entries[index]).map(Some)
    }

    /// Reads a bucket as a shared `Arc` so callers can reuse a decompressed
    /// body across scans without copying it out of the cache.
    pub fn read_bucket_arc(&self, bucket_id: u64) -> Result<Option<std::sync::Arc<[u8]>>> {
        let key = (self.path.clone(), self.mmap.len() as u64, bucket_id);
        if let Ok(cache) = decoded_segment_cache().lock() {
            if let Some(bytes) = cache.0.get(&key) {
                return Ok(Some(std::sync::Arc::clone(bytes)));
            }
        }
        let Some(bytes) = self.read_bucket(bucket_id)? else {
            return Ok(None);
        };
        let arc = std::sync::Arc::<[u8]>::from(bytes);
        if let Ok(mut cache) = decoded_segment_cache().lock() {
            if cache
                .0
                .insert(key.clone(), std::sync::Arc::clone(&arc))
                .is_none()
            {
                cache.1.push_back(key);
            }
            while cache.1.len() > 256 {
                if let Some(old) = cache.1.pop_front() {
                    cache.0.remove(&old);
                }
            }
        }
        Ok(Some(arc))
    }

    /// Alias for [`SegmentReader::read_bucket`].
    pub fn get(&self, bucket_id: u64) -> Result<Option<Vec<u8>>> {
        self.read_bucket(bucket_id)
    }

    /// Validate every bucket CRC and the footer-wide body CRC.
    pub fn verify(&self) -> Result<usize> {
        let mut hasher = Hasher::new();
        for entry in &self.entries {
            let body = self.read_entry(entry)?;
            hasher.update(&body);
        }
        if hasher.finalize() != self.body_crc32 {
            return Err(segment_error("segment body crc mismatch"));
        }
        Ok(self.entries.len())
    }

    fn read_entry(&self, entry: &BucketEntry) -> Result<Vec<u8>> {
        Ok(self.read_entry_cow(entry)?.into_owned())
    }

    fn read_entry_cow(&self, entry: &BucketEntry) -> Result<Cow<'_, [u8]>> {
        let start = usize::try_from(entry.offset)
            .map_err(|_| segment_error("bucket offset does not fit in usize"))?;
        let end = start
            .checked_add(entry.len as usize)
            .ok_or_else(|| segment_error("bucket body offset overflow"))?;
        if end > self.body_end {
            return Err(segment_error("bucket body outside body region"));
        }
        let container = &self.mmap[start..end];
        // Segment files are immutable while mapped. Verify each bucket once,
        // then trust the mmap-backed bytes: recomputing CRC32 over every scan
        // made multi-update/delete planning several times slower than LMDB.
        let already_verified = self
            .verified_buckets
            .lock()
            .map(|set| set.contains(&entry.bucket_id))
            .unwrap_or(false);
        if self.header.codec == Codec::None {
            if !already_verified {
                if crc(container) != entry.crc32 {
                    return Err(segment_error("bucket body crc mismatch"));
                }
                if let Ok(mut set) = self.verified_buckets.lock() {
                    set.insert(entry.bucket_id);
                }
            }
            return Ok(Cow::Borrowed(container));
        }
        let cached = self
            .decoded_cache
            .lock()
            .ok()
            .and_then(|cache| cache.0.get(&entry.bucket_id).map(std::sync::Arc::clone));
        if let Some(bytes) = cached {
            return Ok(Cow::Owned(bytes.as_ref().to_vec()));
        }
        let decoded = decode_body(self.header.codec, container)?;
        if !already_verified {
            if crc(&decoded) != entry.crc32 {
                return Err(segment_error("bucket body crc mismatch"));
            }
            if let Ok(mut set) = self.verified_buckets.lock() {
                set.insert(entry.bucket_id);
            }
        }
        if let Ok(mut cache) = self.decoded_cache.lock() {
            let key = entry.bucket_id;
            if cache
                .0
                .insert(key, std::sync::Arc::from(decoded.clone()))
                .is_none()
            {
                cache.1.push_back(key);
            }
            while cache.1.len() > 128 {
                if let Some(old) = cache.1.pop_front() {
                    cache.0.remove(&old);
                }
            }
        }
        Ok(Cow::Owned(decoded))
    }
}

fn validate_entry(entry: &BucketEntry, body_end: u64, codec: Codec) -> Result<()> {
    if codec != Codec::None && entry.len < 4 {
        return Err(segment_error(
            "bucket body is shorter than its container header",
        ));
    }
    if entry.offset < HEADER_LEN as u64 {
        return Err(segment_error("bucket body overlaps header"));
    }
    let end = entry
        .offset
        .checked_add(u64::from(entry.len))
        .ok_or_else(|| segment_error("bucket body range overflow"))?;
    if end > body_end {
        return Err(segment_error("bucket body overlaps zone map"));
    }
    Ok(())
}

/// Read and validate only the fixed header.
pub fn read_header(path: &Path) -> Result<SegmentHeader> {
    let mut file = File::open(path)?;
    let mut buf = [0u8; HEADER_LEN];
    file.read_exact(&mut buf)?;
    decode_header(&buf)
}

fn sync_parent(path: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        // Windows cannot open a directory as a File; `sync_all` on the segment
        // file already flushed its data, and directory fsync is a Unix notion.
        let _ = path;
        return Ok(());
    }
    #[cfg(not(windows))]
    {
        let Some(parent) = path.parent() else {
            return Ok(());
        };
        let parent = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        File::open(parent)?.sync_all()?;
        Ok(())
    }
}
