use bytes::Bytes;
use crustacean_backup::{
    database::Row,
    file::{
        logs::hashed,
        restoring::{filter::Filter, writing::Share},
    },
};
use crustacean_core::{error::ErrorCode, key::KeyRange};

const BLOCK: i64 = 1_000_000;
const PROTOCOL: u64 = 0x0fdb_00b0_7300_0000;
const SET: u32 = 0;
const CLEAR: u32 = 1;
const ENCRYPTED: u32 = 23;

struct Mutation {
    kind: u32,
    first: &'static str,
    second: &'static str,
}

fn value(protocol: u64, mutations: &[Mutation]) -> Vec<u8> {
    let body: Vec<u8> = mutations
        .iter()
        .flat_map(|mutation| {
            let lengths = [mutation.first.len(), mutation.second.len()];
            [
                &mutation.kind.to_le_bytes()[..],
                &(lengths[0] as u32).to_le_bytes(),
                &(lengths[1] as u32).to_le_bytes(),
                mutation.first.as_bytes(),
                mutation.second.as_bytes(),
            ]
            .concat()
        })
        .collect();
    [
        &protocol.to_le_bytes()[..],
        &(body.len() as u32).to_le_bytes(),
        &body,
    ]
    .concat()
}

fn row(version: i64, chunk: i32, value: &[u8]) -> Row {
    let hash = [hashed((version / BLOCK) as u32)];
    let key = [&hash[..], &version.to_be_bytes(), &chunk.to_be_bytes()].concat();
    Row {
        key: key.into(),
        value: Bytes::copy_from_slice(value),
    }
}

fn filter(ranges: &[[&'static str; 2]]) -> Filter {
    let ranges: Vec<KeyRange> = ranges
        .iter()
        .map(|[begin, end]| KeyRange::new((*begin).into(), (*end).into()).unwrap())
        .collect();
    Filter::from(ranges.as_slice())
}

fn is_kept(mutations: &[Mutation]) -> bool {
    let rows = vec![row(7, 0, &value(PROTOCOL, mutations))];
    let kept = filter(&[["b", "d"], ["d", "f"]]).wanted(rows, BLOCK);
    !kept.unwrap().is_empty()
}

#[test]
fn only_mutations_that_touch_a_range_are_kept() {
    let cases = [
        (SET, "a", "1", false),
        (SET, "b", "1", true),
        (SET, "e", "1", true),
        (SET, "f", "1", false),
        (CLEAR, "a", "b", false),
        (CLEAR, "a", "c", true),
        (CLEAR, "d", "d", true),
        (CLEAR, "f", "g", false),
        (ENCRYPTED, "x", "y", true),
    ];
    cases.into_iter().for_each(|(kind, first, second, kept)| {
        let mutation = Mutation {
            kind,
            first,
            second,
        };
        assert_eq!(is_kept(&[mutation]), kept, "{kind} {first} {second}");
    });
}

#[test]
fn versions_are_joined_from_their_chunks() {
    let unwanted = value(
        PROTOCOL,
        &[Mutation {
            kind: SET,
            first: "a",
            second: "1",
        }],
    );
    let (head, tail) = unwanted.split_at(9);
    let filter = filter(&[["b", "c"]]);
    let whole = vec![row(7, 0, head), row(7, 1, tail)];
    let partial = vec![row(7, 0, head)];
    let gap = vec![row(7, 0, head), row(7, 2, tail)];
    assert!(filter.wanted(whole, BLOCK).unwrap().is_empty());
    assert_eq!(
        filter.wanted(partial, BLOCK).map_err(|fault| fault.code),
        Err(ErrorCode(2362))
    );
    assert_eq!(filter.wanted(gap, BLOCK).unwrap().len(), 2);
}

#[test]
fn old_protocols_are_refused() {
    let rows = vec![row(7, 0, &value(0x0fdb_00a2_0009_0001, &[]))];
    let wanted = filter(&[["b", "c"]]).wanted(rows, BLOCK);
    assert_eq!(wanted.map_err(|fault| fault.code), Err(ErrorCode(2100)));
}

#[test]
fn a_share_ends_after_the_row_that_reaches_the_limit() {
    let share = Share {
        start: 3,
        bytes: 10,
    };
    let ended = share.end([4, 4, 4, 4].into_iter());
    assert_eq!((ended.start, ended.bytes), (6, 12));
}
