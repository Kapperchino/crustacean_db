use bytes::Bytes;
use crustacean_redwood_pager::header::{CommitHeader, Edition, IDENTIFIER};
use crustacean_runtime::fault::Fault;

const WRITTEN_BY_UPSTREAM: &[u8] = include_bytes!("fixtures/commit_header.bin");
const IDENTIFIER_AT: usize = 4;

fn upstream() -> CommitHeader {
    current(WRITTEN_BY_UPSTREAM)
}

fn current(bytes: &[u8]) -> CommitHeader {
    match CommitHeader::decode(bytes) {
        Ok(Edition::Current(header)) => *header,
        other => panic!("{other:?} is not a current header"),
    }
}

fn number(bytes: &[u8], at: usize) -> usize {
    u32::from_le_bytes(*bytes[at..].first_chunk().unwrap()) as usize
}

fn main_table(bytes: &[u8]) -> usize {
    let root = number(bytes, 0);
    root + 4 + number(bytes, root + 4)
}

fn main_slots(bytes: &[u8]) -> usize {
    let main = main_table(bytes);
    main.wrapping_sub(number(bytes, main) as i32 as usize)
}

fn encoded(header: &CommitHeader) -> Vec<u8> {
    let mut room = vec![0x55; WRITTEN_BY_UPSTREAM.len()];
    header.encode(&mut room);
    room
}

#[test]
fn an_upstream_header_is_rewritten_byte_for_byte() {
    let header = upstream();
    assert_eq!(header.format, 10);
    assert_eq!(header.record.len(), 136);
    assert!(header.committed > header.oldest);
    assert_eq!(encoded(&header), WRITTEN_BY_UPSTREAM);
}

#[test]
fn a_header_keeps_records_of_any_length() {
    (0..200).for_each(|length| {
        let header = CommitHeader {
            record: Bytes::from_iter((0..length).map(|byte| byte as u8 | 1)),
            ..upstream()
        };
        assert_eq!(current(&encoded(&header)), header);
    });
}

#[test]
fn a_foreign_document_is_refused() {
    let mut bytes = WRITTEN_BY_UPSTREAM.to_vec();
    bytes[IDENTIFIER_AT] ^= 1;
    assert_eq!(
        CommitHeader::decode(&bytes),
        Ok(Edition::Unidentified(IDENTIFIER ^ 1))
    );
}

#[test]
fn a_newer_format_is_recognised_without_its_queues() {
    let newer = CommitHeader {
        format: 11,
        ..upstream()
    };
    let mut bytes = encoded(&newer);
    let slots = main_slots(&bytes);
    bytes[slots + 2 * 14..][..2].fill(0);
    assert_eq!(CommitHeader::decode(&bytes), Ok(Edition::Foreign(11)));
    let mut bytes = WRITTEN_BY_UPSTREAM.to_vec();
    bytes[slots + 2 * 14..][..2].fill(0);
    assert_eq!(CommitHeader::decode(&bytes), Err(Fault::INTERNAL));
}

#[test]
fn a_damaged_document_never_panics() {
    let used = main_slots(WRITTEN_BY_UPSTREAM) + 64;
    (0..used).for_each(|at| {
        [0x00, 0x01, 0x7f, 0x80, 0xff].into_iter().for_each(|byte| {
            let mut bytes = WRITTEN_BY_UPSTREAM.to_vec();
            bytes[at] = byte;
            CommitHeader::decode(&bytes).ok();
        });
    });
    (0..used).for_each(|length| {
        CommitHeader::decode(&WRITTEN_BY_UPSTREAM[..length]).ok();
    });
}
