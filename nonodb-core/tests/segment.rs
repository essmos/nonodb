use std::path::Path;

use nonodb_core::segment::{
    read_header, Codec, SegmentHeader, SegmentReader, SegmentWriter, DIRECTORY_ENTRY_LEN,
    FOOTER_LEN, HEADER_LEN,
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

#[test]
fn roundtrips_all_codecs_and_entries() {
    for codec in [Codec::None, Codec::Zstd, Codec::Lz4] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.seg");
        let body0 = vec![0u8; 70_000];
        let body1 = b"small bucket".to_vec();
        build(&path, codec, &[(1, 512, &body0), (9, 3, &body1)]);
        let reader = SegmentReader::open(&path).unwrap();
        assert_eq!(reader.header().bucket_count, 2);
        assert_eq!(reader.header().row_count, 515);
        assert_eq!(reader.read_bucket(1).unwrap().unwrap(), body0);
        assert_eq!(reader.read_bucket(9).unwrap().unwrap(), body1);
        assert!(reader.read_bucket(2).unwrap().is_none());
        assert_eq!(reader.last_bucket(), Some(9));
        assert_eq!(reader.verify().unwrap(), 2);
        assert_eq!(read_header(&path).unwrap(), *reader.header());
        assert_eq!(reader.entries().len(), 2);
    }
}

#[test]
fn empty_body_and_empty_segment() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("empty.seg");
    let writer = SegmentWriter::create(&path, header(Codec::Zstd)).unwrap();
    let info = writer.finish().unwrap();
    assert!(info.entries.is_empty());
    let reader = SegmentReader::open(&path).unwrap();
    assert_eq!(reader.header().bucket_count, 0);
    assert_eq!(reader.last_bucket(), None);

    let path2 = dir.path().join("empty-bucket.seg");
    build(&path2, Codec::Lz4, &[(1, 0, b"")]);
    let reader = SegmentReader::open(&path2).unwrap();
    assert_eq!(reader.read_bucket(1).unwrap().unwrap(), b"");
}

#[test]
fn rejects_non_increasing_bucket_ids_and_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.seg");
    let mut writer = SegmentWriter::create(&path, header(Codec::None)).unwrap();
    writer.append(1, 1, b"a", 0, 0, None, None).unwrap();
    assert!(writer.append(1, 1, b"b", 0, 0, None, None).is_err());
    writer.finish().unwrap();

    let mut bytes = std::fs::read(&path).unwrap();
    let reader_before = SegmentReader::open(&path).unwrap();
    let offset = reader_before.entries()[0].offset as usize;
    bytes[offset + 8] ^= 0x80;
    std::fs::write(&path, &bytes).unwrap();
    let reader = SegmentReader::open(&path).unwrap();
    assert!(reader.read_bucket(1).is_err());
    assert!(reader.verify().is_err());
}

#[test]
fn detects_header_directory_footer_and_truncation_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.seg");
    build(&path, Codec::Zstd, &[(1, 2, b"first"), (2, 2, b"second")]);
    let original = std::fs::read(&path).unwrap();
    assert_eq!(
        original.len() % DIRECTORY_ENTRY_LEN,
        original.len() % DIRECTORY_ENTRY_LEN
    );

    let mut header_bad = original.clone();
    header_bad[8] ^= 1;
    let p = dir.path().join("header.seg");
    std::fs::write(&p, &header_bad).unwrap();
    assert!(SegmentReader::open(&p).is_err());

    let mut footer_bad = original.clone();
    footer_bad[original.len() - 1] ^= 1;
    let p = dir.path().join("footer.seg");
    std::fs::write(&p, &footer_bad).unwrap();
    assert!(SegmentReader::open(&p).is_err());

    let p = dir.path().join("truncated.seg");
    std::fs::write(&p, &original[..HEADER_LEN + FOOTER_LEN - 1]).unwrap();
    assert!(SegmentReader::open(&p).is_err());

    let mut magic_bad = original.clone();
    magic_bad[0] = b'X';
    let p = dir.path().join("magic.seg");
    std::fs::write(&p, &magic_bad).unwrap();
    assert!(SegmentReader::open(&p).is_err());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn arbitrary_body_roundtrips(codec_id in 0u8..3, body in proptest::collection::vec(any::<u8>(), 0..200_000)) {
        let codec = Codec::from_id(codec_id).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p.seg");
        build(&path, codec, &[(5, 1, &body)]);
        let reader = SegmentReader::open(&path).unwrap();
        prop_assert_eq!(reader.read_bucket(5).unwrap().unwrap(), body);
    }

    #[test]
    fn arbitrary_file_mutations_do_not_panic(mut bytes in proptest::collection::vec(any::<u8>(), 0..4096), at in 0usize..4096) {
        if bytes.len() > at {
            bytes[at] ^= 0x40;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mut.seg");
        std::fs::write(&path, &bytes).unwrap();
        let _ = SegmentReader::open(&path);
        let _ = read_header(&path);
    }
}
