use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use nonodb_core::segment::{
    read_header, Codec, SegmentHeader, SegmentReader, SegmentWriter, BLOCK_BYTES,
    DIRECTORY_ENTRY_LEN, FOOTER_LEN, HEADER_LEN,
};
use proptest::prelude::*;

fn header(codec: Codec) -> SegmentHeader {
    SegmentHeader {
        coll_id: 7,
        shard_id: 3,
        first_bucket: 0,
        last_bucket: 0,
        bucket_count: 0,
        row_count: 0,
        created_unix: 1_700_000_000,
        codec,
    }
}

fn build(path: &Path, codec: Codec, bodies: &[(u64, u32, &[u8])]) {
    let mut writer = SegmentWriter::create(path, header(codec)).unwrap();
    for (id, rows, body) in bodies {
        writer.append(*id, *rows, body, 0, 0, None, None).unwrap();
    }
    writer.finish().unwrap();
}

fn sample_bodies() -> Vec<(u64, u32, Vec<u8>)> {
    (0..7)
        .map(|index| {
            let len = index * 5_000 + index * 37;
            let body = (0..len)
                .map(|offset| ((offset * 31 + index * 13) % 251) as u8)
                .collect::<Vec<_>>();
            (100 + index as u64 * 3, index as u32 + 1, body)
        })
        .collect()
}

fn read_u64(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}

fn read_u32(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())
}

fn mutate_file(path: &Path, at: usize, xor: u8) {
    let mut bytes = fs::read(path).unwrap();
    bytes[at] ^= xor;
    fs::write(path, bytes).unwrap();
}

#[test]
fn multiple_buckets_roundtrip_for_all_codecs() {
    for codec in [Codec::None, Codec::Zstd, Codec::Lz4] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.seg");
        let bodies = sample_bodies();
        let refs = bodies
            .iter()
            .map(|(id, rows, body)| (*id, *rows, body.as_slice()))
            .collect::<Vec<_>>();
        build(&path, codec, &refs);

        let reader = SegmentReader::open(&path).unwrap();
        assert_eq!(reader.header().codec, codec);
        assert_eq!(reader.entries().len(), bodies.len());
        assert_eq!(reader.header().bucket_count, bodies.len() as u32);
        assert_eq!(reader.header().first_bucket, bodies[0].0);
        assert_eq!(reader.header().last_bucket, bodies.last().unwrap().0);
        assert_eq!(reader.last_bucket(), Some(bodies.last().unwrap().0));
        assert!(reader.read_bucket(999).unwrap().is_none());

        for (id, rows, body) in &bodies {
            let entry = reader
                .entries()
                .iter()
                .find(|entry| entry.bucket_id == *id)
                .unwrap();
            assert_eq!(entry.rows, *rows);
            assert_eq!(reader.read_bucket(*id).unwrap().unwrap(), *body);
            assert_eq!(reader.get(*id).unwrap().unwrap(), *body);
        }

        let iterated = reader.iter().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(iterated.len(), bodies.len());
        for ((id, body), expected) in iterated.iter().zip(&bodies) {
            assert_eq!(*id, expected.0);
            assert_eq!(body, &expected.2);
        }
        assert_eq!(reader.iter_entries().count(), bodies.len());
        assert_eq!(reader.verify().unwrap(), bodies.len());

        let info = SegmentWriter::create(&dir.path().join("b.seg"), header(codec))
            .unwrap()
            .finish()
            .unwrap();
        assert_eq!(info.body_bytes, 0);
        assert_eq!(read_header(&path).unwrap(), *reader.header());
    }
}

#[test]
fn directory_entries_are_48_bytes_and_zone_maps_roundtrip() {
    assert_eq!(DIRECTORY_ENTRY_LEN, 48);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.seg");
    let mut writer = SegmentWriter::create(&path, header(Codec::Zstd)).unwrap();
    writer
        .append(10, 4, b"payload", -5, 99, Some(-10), Some(20))
        .unwrap();
    writer.append(20, 0, b"", 0, 0, None, None).unwrap();
    let info = writer.finish().unwrap();
    assert_eq!(info.entries[0].min_ts, -5);
    assert_eq!(info.entries[0].max_ts, 99);
    assert_eq!(info.entries[0].min_key, Some(-10));
    assert_eq!(info.entries[0].max_key, Some(20));

    let reader = SegmentReader::open(&path).unwrap();
    assert_eq!(reader.entries()[0].min_ts, -5);
    assert_eq!(reader.entries()[0].max_ts, 99);
    assert_eq!(reader.entries()[0].min_key, Some(-10));
    assert_eq!(reader.entries()[0].max_key, Some(20));
    assert_eq!(reader.entries()[1].min_key, None);
    assert_eq!(reader.entries()[1].max_key, None);

    let bytes = fs::read(&path).unwrap();
    let footer = &bytes[bytes.len() - FOOTER_LEN..];
    let directory_offset = read_u64(footer, 0) as usize;
    let directory_len = read_u32(footer, 8) as usize;
    assert_eq!(directory_len, reader.entries().len() * DIRECTORY_ENTRY_LEN);
    assert_eq!(directory_offset + directory_len, bytes.len() - FOOTER_LEN);
}

#[test]
fn empty_body_and_empty_segment() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("empty.seg");
    let info = SegmentWriter::create(&path, header(Codec::None))
        .unwrap()
        .finish()
        .unwrap();
    assert!(info.entries.is_empty());
    let reader = SegmentReader::open(&path).unwrap();
    assert_eq!(reader.header().bucket_count, 0);
    assert!(reader.entries().is_empty());
    assert_eq!(reader.last_bucket(), None);
    assert_eq!(reader.verify().unwrap(), 0);

    let path2 = dir.path().join("empty-bucket.seg");
    build(&path2, Codec::Lz4, &[(1, 0, b"")]);
    let reader = SegmentReader::open(&path2).unwrap();
    assert_eq!(reader.read_bucket(1).unwrap().unwrap(), b"");
}

#[test]
fn bodies_spanning_multiple_blocks_roundtrip() {
    for codec in [Codec::None, Codec::Zstd, Codec::Lz4] {
        let body = (0..BLOCK_BYTES * 3 + 123)
            .map(|offset| ((offset * 7) % 256) as u8)
            .collect::<Vec<_>>();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blocks.seg");
        build(&path, codec, &[(5, 1, &body)]);
        let reader = SegmentReader::open(&path).unwrap();
        assert_eq!(reader.read_bucket(5).unwrap().unwrap(), body);
    }
}

#[test]
fn duplicate_and_non_increasing_bucket_ids_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ids.seg");
    let mut writer = SegmentWriter::create(&path, header(Codec::None)).unwrap();
    writer.append(5, 1, b"five", 0, 0, None, None).unwrap();
    assert!(writer
        .append(5, 1, b"five again", 0, 0, None, None)
        .is_err());
    assert!(writer.append(4, 1, b"four", 0, 0, None, None).is_err());
    writer.append(6, 1, b"six", 0, 0, None, None).unwrap();
    writer.finish().unwrap();

    let reader = SegmentReader::open(&path).unwrap();
    assert_eq!(reader.read_bucket(5).unwrap().unwrap(), b"five");
    assert_eq!(reader.read_bucket(6).unwrap().unwrap(), b"six");
}

#[test]
fn append_and_finish_after_finish_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("finished.seg");
    let mut writer = SegmentWriter::create(&path, header(Codec::None)).unwrap();
    writer.append(1, 1, b"one", 0, 0, None, None).unwrap();
    writer.finish_ref().unwrap();
    assert!(writer.append(2, 1, b"two", 0, 0, None, None).is_err());
    assert!(writer.finish_ref().is_err());
}

#[test]
fn bit_flip_in_body_is_detected_by_read_bucket() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.seg");
    let body = vec![0x55; 40_000];
    build(&path, Codec::Zstd, &[(1, 1, &body)]);
    let offset = {
        let reader = SegmentReader::open(&path).unwrap();
        let entry = reader.entries()[0];
        entry.offset as usize + entry.len as usize - 1
    };
    mutate_file(&path, offset, 0x40);
    let reader = SegmentReader::open(&path).unwrap();
    assert!(reader.read_bucket(1).is_err());
    assert!(reader.verify().is_err());
}

#[test]
fn bit_flip_in_header_is_detected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.seg");
    build(&path, Codec::Lz4, &[(1, 1, b"payload")]);
    mutate_file(&path, 20, 0x01);
    assert!(SegmentReader::open(&path).is_err());
}

#[test]
fn bit_flip_in_directory_is_detected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.seg");
    build(
        &path,
        Codec::None,
        &[(1, 1, b"one"), (2, 1, b"two"), (3, 1, b"three")],
    );
    let bytes = fs::read(&path).unwrap();
    let footer = &bytes[bytes.len() - FOOTER_LEN..];
    let directory_offset = read_u64(footer, 0) as usize;
    // Corrupt the offset field of the first directory entry.
    mutate_file(&path, directory_offset + 8, 0x80);
    assert!(SegmentReader::open(&path).is_err());
}

#[test]
fn bit_flip_in_footer_is_detected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.seg");
    build(&path, Codec::None, &[(1, 1, b"payload")]);
    let len = fs::metadata(&path).unwrap().len() as usize;
    mutate_file(&path, len - 1, 0x01);
    assert!(SegmentReader::open(&path).is_err());
    mutate_file(&path, len - 1, 0x01);
    mutate_file(&path, len - FOOTER_LEN + 16, 0x01);
    assert!(SegmentReader::open(&path).is_err());
}

#[test]
fn truncated_file_and_bad_magic_are_detected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.seg");
    build(&path, Codec::Zstd, &[(1, 1, b"payload")]);
    let bytes = fs::read(&path).unwrap();

    let truncated = dir.path().join("truncated.seg");
    fs::write(&truncated, &bytes[..bytes.len() - 1]).unwrap();
    assert!(SegmentReader::open(&truncated).is_err());

    let tiny = dir.path().join("tiny.seg");
    fs::write(&tiny, &bytes[..HEADER_LEN + 3]).unwrap();
    assert!(SegmentReader::open(&tiny).is_err());

    let bad_header = dir.path().join("bad-header.seg");
    let mut mutated = bytes.clone();
    mutated[0] = b'X';
    fs::write(&bad_header, &mutated).unwrap();
    assert!(SegmentReader::open(&bad_header).is_err());

    let bad_footer = dir.path().join("bad-footer.seg");
    let mut mutated = bytes;
    let footer_magic = mutated.len() - FOOTER_LEN + 16;
    mutated[footer_magic] = b'X';
    fs::write(&bad_footer, &mutated).unwrap();
    assert!(SegmentReader::open(&bad_footer).is_err());
}

#[test]
fn crc_mismatch_in_directory_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.seg");
    build(&path, Codec::None, &[(1, 1, b"payload")]);
    let bytes = fs::read(&path).unwrap();
    let footer = &bytes[bytes.len() - FOOTER_LEN..];
    let directory_offset = read_u64(footer, 0) as usize;
    // Flip the per-bucket CRC stored at byte 40 of the 48-byte entry.
    mutate_file(&path, directory_offset + 40, 0x01);
    let reader = SegmentReader::open(&path).unwrap();
    assert!(reader.read_bucket(1).is_err());
    assert!(reader.verify().is_err());
}

fn valid_segment_bytes() -> &'static [u8] {
    static CACHE: OnceLock<Vec<u8>> = OnceLock::new();
    CACHE.get_or_init(|| {
        let dir = tempfile::tempdir().unwrap();
        let path: PathBuf = dir.path().join("valid.seg");
        let bodies = sample_bodies();
        let refs = bodies
            .iter()
            .map(|(id, rows, body)| (*id, *rows, body.as_slice()))
            .collect::<Vec<_>>();
        build(&path, Codec::Zstd, &refs);
        fs::read(path).unwrap()
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn proptest_random_body_roundtrip(
        codec_id in 0u8..3,
        body in prop::collection::vec(any::<u8>(), 0..90_000),
    ) {
        let codec = Codec::from_id(codec_id).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("prop.seg");
        let mut writer = SegmentWriter::create(&path, header(codec)).unwrap();
        writer.append(9, 1, &body, 1, 2, Some(3), Some(4)).unwrap();
        writer.finish().unwrap();

        let reader = SegmentReader::open(&path).unwrap();
        prop_assert_eq!(reader.read_bucket(9).unwrap().unwrap(), body);
        prop_assert_eq!(reader.entries()[0].min_key, Some(3));
        reader.verify().unwrap();
    }

    #[test]
    fn proptest_parser_byte_mutations_do_not_panic(
        mutations in prop::collection::vec((any::<usize>(), any::<u8>()), 1..8),
        truncate_at in prop::option::of(0usize..400),
        random in prop::collection::vec(any::<u8>(), 0..512),
    ) {
        let mut bytes = valid_segment_bytes().to_vec();
        for (index, value) in mutations {
            if !bytes.is_empty() {
                let index = index % bytes.len();
                bytes[index] = value;
            }
        }
        if let Some(limit) = truncate_at {
            let limit = limit.min(bytes.len());
            bytes.truncate(limit);
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mutated.seg");
        fs::write(&path, &bytes).unwrap();
        let _ = SegmentReader::open(&path);
        let _ = read_header(&path);

        let path = dir.path().join("random.seg");
        fs::write(&path, &random).unwrap();
        let _ = SegmentReader::open(&path);
        let _ = read_header(&path);
    }
}
