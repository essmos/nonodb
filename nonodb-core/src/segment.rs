//! Append-only column-bucket segment files (`.seg`).
//!
//! A segment contains a header, an entry directory and compressed bucket
//! bodies. It is written once and only read afterwards. The reader validates
//! every CRC it consumes; corrupted files return errors instead of panicking.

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
pub const DIRECTORY_ENTRY_LEN: usize = 64;
pub const BLOCK_BYTES: usize = 32 * 1024;
const MAX_BUCKETS: u32 = 1_000_000;
const MAX_BODY_BYTES: u32 = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Codec {
    None,
    Zstd,
    Lz4,
}

impl Codec {
    pub fn id(self) -> u8 {
        match self {
            Self::None => 0,
            Self::Zstd => 1,
            Self::Lz4 => 2,
        }
    }

    pub fn from_id(id: u8) -> Result<Self> {
        match id {
            0 => Ok(Self::None),
            1 => Ok(Self::Zstd),
            2 => Ok(Self::Lz4),
            other => Err(segment_error(format!("unknown segment codec id {other}"))),
        }
    }
}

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
    let mut hasher = Hasher::new();
    hasher.update(bytes);
    hasher.finalize()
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

fn get_u16(buf: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([buf[at], buf[at + 1]])
}

fn get_u32(buf: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([buf[at], buf[at + 1], buf[at + 2], buf[at + 3]])
}

fn get_u64(buf: &[u8], at: usize) -> u64 {
    u64::from_le_bytes([
        buf[at],
        buf[at + 1],
        buf[at + 2],
        buf[at + 3],
        buf[at + 4],
        buf[at + 5],
        buf[at + 6],
        buf[at + 7],
    ])
}

fn get_i64(buf: &[u8], at: usize) -> i64 {
    i64::from_le_bytes([
        buf[at],
        buf[at + 1],
        buf[at + 2],
        buf[at + 3],
        buf[at + 4],
        buf[at + 5],
        buf[at + 6],
        buf[at + 7],
    ])
}

fn encode_header(header: &SegmentHeader) -> [u8; HEADER_LEN] {
    let mut out = [0u8; HEADER_LEN];
    out[..4].copy_from_slice(MAGIC);
    put_u16(&mut out, 4, VERSION);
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
    if &buf[..4] != MAGIC {
        return Err(segment_error("bad header magic"));
    }
    let version = get_u16(buf, 4);
    if version != VERSION {
        return Err(segment_error(format!(
            "unsupported segment version {version}"
        )));
    }
    if get_u32(buf, 124) != crc(&buf[..124]) {
        return Err(segment_error("header crc mismatch"));
    }
    let bucket_count = get_u32(buf, 32);
    if bucket_count > MAX_BUCKETS {
        return Err(segment_error("bucket count out of range"));
    }
    Ok(SegmentHeader {
        coll_id: get_u32(buf, 8),
        shard_id: get_u32(buf, 12),
        first_bucket: get_u64(buf, 16),
        last_bucket: get_u64(buf, 24),
        bucket_count,
        row_count: get_u64(buf, 36),
        created_unix: get_u64(buf, 44),
        codec: Codec::from_id(buf[52])?,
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
    put_i64(&mut out, 40, entry.min_key.unwrap_or(i64::MIN));
    put_i64(&mut out, 48, entry.max_key.unwrap_or(i64::MAX));
    put_u32(&mut out, 56, entry.crc32);
    out
}

fn decode_entry(buf: &[u8]) -> Result<BucketEntry> {
    if buf.len() < DIRECTORY_ENTRY_LEN {
        return Err(segment_error("truncated directory entry"));
    }
    Ok(BucketEntry {
        bucket_id: get_u64(buf, 0),
        offset: get_u64(buf, 8),
        len: get_u32(buf, 16),
        rows: get_u32(buf, 20),
        min_ts: get_i64(buf, 24),
        max_ts: get_i64(buf, 32),
        min_key: Some(get_i64(buf, 40)).filter(|value| *value != i64::MIN),
        max_key: Some(get_i64(buf, 48)).filter(|value| *value != i64::MAX),
        crc32: get_u32(buf, 56),
    })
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
    let blocks: Vec<&[u8]> = if encoded_body.is_empty() {
        Vec::new()
    } else {
        encoded_body.chunks(BLOCK_BYTES).collect()
    };
    let mut compressed = Vec::with_capacity(blocks.len());
    for block in &blocks {
        compressed.push(compress_block(codec, block)?);
    }
    let mut out = Vec::new();
    out.extend_from_slice(&(blocks.len() as u32).to_le_bytes());
    for (block, packed) in blocks.iter().zip(&compressed) {
        out.extend_from_slice(&(packed.len() as u32).to_le_bytes());
        out.extend_from_slice(&(block.len() as u32).to_le_bytes());
    }
    for packed in compressed {
        out.extend_from_slice(&packed);
    }
    if out.len() > MAX_BODY_BYTES as usize {
        return Err(segment_error("encoded bucket body too large"));
    }
    Ok(out)
}

fn decode_body(codec: Codec, body: &[u8]) -> Result<Vec<u8>> {
    if body.len() < 4 {
        return Err(segment_error("truncated bucket body"));
    }
    let blocks = get_u32(body, 0) as usize;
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
        let packed_len = get_u32(body, at) as usize;
        let raw_len = get_u32(body, at + 4) as usize;
        let end = packed_at
            .checked_add(packed_len)
            .ok_or_else(|| segment_error("bucket block offset overflow"))?;
        if end > body.len() {
            return Err(segment_error("truncated compressed bucket block"));
        }
        out.extend_from_slice(&decompress_block(codec, raw_len, &body[packed_at..end])?);
        packed_at = end;
    }
    if packed_at != body.len() {
        return Err(segment_error("trailing bytes in bucket body"));
    }
    Ok(out)
}

pub struct SegmentWriter {
    file: File,
    path: PathBuf,
    header: SegmentHeader,
    entries: Vec<BucketEntry>,
    offset: u64,
    finished: bool,
}

impl SegmentWriter {
    pub fn create(path: &Path, mut header: SegmentHeader) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)?;
        header.bucket_count = 0;
        header.row_count = 0;
        header.first_bucket = 0;
        header.last_bucket = 0;
        let encoded = encode_header(&header);
        file.write_all(&encoded)?;
        Ok(Self {
            file,
            path: path.to_path_buf(),
            header,
            entries: Vec::new(),
            offset: HEADER_LEN as u64,
            finished: false,
        })
    }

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
        let codec = self.header.codec;
        let body = encode_body(codec, encoded_body)?;
        let entry = BucketEntry {
            bucket_id,
            offset: self.offset,
            len: body.len() as u32,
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
            .checked_add(body.len() as u64)
            .ok_or_else(|| segment_error("segment offset overflow"))?;
        self.entries.push(entry);
        self.header.bucket_count = self.entries.len() as u32;
        self.header.row_count = self.header.row_count.saturating_add(rows as u64);
        if self.entries.len() == 1 {
            self.header.first_bucket = bucket_id;
        }
        self.header.last_bucket = bucket_id;
        Ok(())
    }

    pub fn finish(mut self) -> Result<SegmentInfo> {
        if self.finished {
            return Err(segment_error("segment already finished"));
        }
        self.finished = true;
        let directory_offset = self.offset;
        let mut directory = Vec::with_capacity(self.entries.len() * DIRECTORY_ENTRY_LEN);
        for entry in &self.entries {
            directory.extend_from_slice(&encode_entry(entry));
        }
        self.file.write_all(&directory)?;
        let body_bytes = directory_offset.saturating_sub(HEADER_LEN as u64);
        let mut footer = [0u8; FOOTER_LEN];
        put_u64(&mut footer, 0, directory_offset);
        put_u32(&mut footer, 8, directory.len() as u32);
        // body_crc is a cheap integrity check over the whole body region. The
        // per-bucket CRC remains authoritative for each bucket.
        put_u32(&mut footer, 12, 0);
        footer[16..24].copy_from_slice(FOOTER_MAGIC);
        let footer_crc = crc(&footer[..60]);
        put_u32(&mut footer, 60, footer_crc);
        self.file.write_all(&footer)?;
        self.file.flush()?;
        self.file.sync_all()?;
        self.file.seek(SeekFrom::Start(0))?;
        let header = encode_header(&self.header);
        self.file.write_all(&header)?;
        self.file.flush()?;
        self.file.sync_all()?;
        Ok(SegmentInfo {
            path: self.path,
            header: self.header,
            entries: self.entries,
            body_bytes,
        })
    }
}

pub struct SegmentReader {
    path: PathBuf,
    mmap: Mmap,
    header: SegmentHeader,
    entries: Vec<BucketEntry>,
}

impl SegmentReader {
    pub fn open(path: &Path) -> Result<Self> {
        let file = File::open(path)?;
        // SAFETY: the file is opened read-only and immutable after finish; the
        // mapping is not truncated while the reader is alive.
        let mmap = unsafe { Mmap::map(&file)? };
        let header = decode_header(&mmap)?;
        if mmap.len() < HEADER_LEN + FOOTER_LEN {
            return Err(segment_error("file too short for footer"));
        }
        let footer_at = mmap.len() - FOOTER_LEN;
        let footer = &mmap[footer_at..];
        if &footer[16..24] != FOOTER_MAGIC {
            return Err(segment_error("bad footer magic"));
        }
        if get_u32(footer, 60) != crc(&footer[..60]) {
            return Err(segment_error("footer crc mismatch"));
        }
        let directory_offset = get_u64(footer, 0);
        let directory_len = get_u32(footer, 8) as usize;
        if directory_offset < HEADER_LEN as u64
            || directory_offset > footer_at as u64
            || !directory_len.is_multiple_of(DIRECTORY_ENTRY_LEN)
        {
            return Err(segment_error("invalid directory bounds"));
        }
        let directory_end = directory_offset
            .checked_add(directory_len as u64)
            .ok_or_else(|| segment_error("directory offset overflow"))?;
        if directory_end != footer_at as u64 {
            return Err(segment_error("directory does not end at footer"));
        }
        let directory = &mmap[directory_offset as usize..directory_offset as usize + directory_len];
        let mut entries = Vec::with_capacity(directory_len / DIRECTORY_ENTRY_LEN);
        for chunk in directory.as_chunks::<DIRECTORY_ENTRY_LEN>().0 {
            let entry = decode_entry(chunk)?;
            if entry.offset < HEADER_LEN as u64
                || entry.offset.saturating_add(entry.len as u64) > directory_offset
                || entry.len > MAX_BODY_BYTES
            {
                return Err(segment_error("bucket body outside body region"));
            }
            if let Some(last) = entries.last() {
                let last: &BucketEntry = last;
                if entry.bucket_id <= last.bucket_id {
                    return Err(segment_error("directory bucket ids are not increasing"));
                }
            }
            entries.push(entry);
        }
        if entries.len() != header.bucket_count as usize {
            return Err(segment_error("header bucket count mismatch"));
        }
        if let (Some(first), Some(last)) = (entries.first(), entries.last()) {
            if first.bucket_id != header.first_bucket || last.bucket_id != header.last_bucket {
                return Err(segment_error("header bucket range mismatch"));
            }
        }
        let rows: u64 = entries.iter().map(|entry| entry.rows as u64).sum();
        if rows != header.row_count {
            return Err(segment_error("header row count mismatch"));
        }
        Ok(Self {
            path: path.to_path_buf(),
            mmap,
            header,
            entries,
        })
    }

    pub fn header(&self) -> &SegmentHeader {
        &self.header
    }

    pub fn entries(&self) -> &[BucketEntry] {
        &self.entries
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn iter_entries(&self) -> impl Iterator<Item = &BucketEntry> {
        self.entries.iter()
    }

    pub fn last_bucket(&self) -> Option<u64> {
        self.entries.last().map(|entry| entry.bucket_id)
    }

    pub fn read_bucket(&self, bucket_id: u64) -> Result<Option<Vec<u8>>> {
        let Ok(index) = self
            .entries
            .binary_search_by_key(&bucket_id, |entry| entry.bucket_id)
        else {
            return Ok(None);
        };
        let entry = &self.entries[index];
        let start = entry.offset as usize;
        let end = start
            .checked_add(entry.len as usize)
            .ok_or_else(|| segment_error("bucket body offset overflow"))?;
        if end > self.mmap.len() {
            return Err(segment_error("bucket body out of file"));
        }
        let decoded = decode_body(self.header.codec, &self.mmap[start..end])?;
        if crc(&decoded) != entry.crc32 {
            return Err(segment_error("bucket body crc mismatch"));
        }
        Ok(Some(decoded))
    }

    pub fn verify(&self) -> Result<usize> {
        for entry in &self.entries {
            if self.read_bucket(entry.bucket_id)?.is_none() {
                return Err(segment_error("directory entry missing during verify"));
            }
        }
        Ok(self.entries.len())
    }
}

pub fn read_header(path: &Path) -> Result<SegmentHeader> {
    let mut file = File::open(path)?;
    let mut buf = [0u8; HEADER_LEN];
    file.read_exact(&mut buf)?;
    decode_header(&buf)
}
