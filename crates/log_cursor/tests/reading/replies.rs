use crate::cluster::{Paper, Record};
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_cursor::{
    message::Page,
    position::{LogVersion, Position},
    reader::{Known, Reader, Reply, Spill},
};

const BEGIN: Version = Version(5);
const END: Version = Version(20);
const LENGTH_AT: usize = 12;

fn printed(version: Version) -> Vec<u8> {
    let record = Record {
        version: LogVersion { version, sub: 1 },
        tags: vec![Tag {
            locality: Locality(0),
            id: 7,
        }],
        body: vec![3; 10],
    };
    Paper::printed(&[record]).bytes().to_vec()
}

fn header(version: Version) -> Vec<u8> {
    [(-1_i32).to_le_bytes().as_slice(), &version.0.to_le_bytes()].concat()
}

fn with_length(length: i32) -> Vec<u8> {
    let mut contents = printed(BEGIN);
    contents[LENGTH_AT..LENGTH_AT + 4].copy_from_slice(&length.to_le_bytes());
    contents
}

fn received(contents: &[u8]) -> Reader<Paper> {
    let mut reader = Reader::new(BEGIN, END);
    reader.accept(Reply {
        page: Paper::compose(contents),
        begin: None,
        end: Version(30),
        popped: None,
        known: Known::default(),
        spill: Spill::Partial,
    });
    reader
}

#[test]
fn a_bare_header_at_or_beyond_the_end_finishes_the_reply() {
    [END, Version(25)].into_iter().for_each(|version| {
        let end = Position::Clear(LogVersion::start_of(END));
        assert_eq!(received(&header(version)).position(), end);
        let mut reader = received(&[printed(BEGIN), header(version)].concat());
        assert!(reader.position().has_message());
        reader.advance();
        assert_eq!(reader.position(), end);
    });
}

#[test]
fn nothing_after_a_header_at_the_end_is_parsed() {
    let garbage = [header(END), vec![0xff; 3]].concat();
    let end = Position::Clear(LogVersion::start_of(END));
    assert_eq!(received(&garbage).position(), end);
}

#[test]
#[should_panic(expected = "a log message header lies within its reply")]
fn a_bare_header_before_the_end_is_refused() {
    received(&header(BEGIN));
}

#[test]
#[should_panic(expected = "a log message lies within its reply")]
fn a_message_cut_short_is_refused() {
    let contents = printed(BEGIN);
    received(&contents[..contents.len() - 1]);
}

#[test]
#[should_panic(expected = "a log message header lies within its reply")]
fn a_message_header_cut_short_is_refused() {
    received(&printed(BEGIN)[..LENGTH_AT + 6]);
}

#[test]
#[should_panic(expected = "a log message lies within its reply")]
fn a_length_beyond_the_reply_is_refused() {
    received(&with_length(i32::MAX));
}

#[test]
#[should_panic(expected = "a log message lies within its reply")]
fn a_length_below_the_header_is_refused() {
    received(&with_length(3));
}

#[test]
#[should_panic(expected = "a log message lies within its reply")]
fn a_negative_length_is_refused() {
    received(&with_length(-2));
}
