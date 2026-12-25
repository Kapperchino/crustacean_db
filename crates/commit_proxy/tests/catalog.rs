#[allow(dead_code)]
mod town;

use crustacean_commit_proxy::{
    catalog::{Location, Search},
    system::DATABASE_END,
};
use fastrand::Rng;
use town::{Card, Office, holders, set, staffed};

const BOUNDARIES: [&[u8]; 5] = [b"", b"c", b"f", b"m", b"t"];
const KEYS: [&[u8]; 14] = [
    b"",
    b"a",
    b"c",
    b"c\0",
    b"d",
    b"f",
    b"g",
    b"m",
    b"n",
    b"t",
    b"u",
    b"\xff",
    b"\xff\xff",
    b"\xff\xff\xff",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Shard {
    begin: &'static [u8],
    end: &'static [u8],
}

fn shards() -> Vec<Shard> {
    let ends = BOUNDARIES[1..].iter().chain([&DATABASE_END]);
    let shard = |(begin, end): (&&'static [u8], &&'static [u8])| Shard { begin, end };
    BOUNDARIES.iter().zip(ends).map(shard).collect()
}

fn divided() -> Office {
    let mut office = staffed();
    let team = holders(&[1], &[]);
    for begin in &BOUNDARIES[1..] {
        let key = [b"\xff/keyServers/", *begin].concat();
        office.commit(&[set(&key, &team)]);
    }
    office
}

fn upwards(begin: &[u8], end: &[u8], limit: usize) -> Vec<Shard> {
    shards()
        .into_iter()
        .skip_while(|shard| shard.end <= begin)
        .take_while(|shard| shard.begin < end)
        .take(limit)
        .collect()
}

fn downwards(begin: &[u8], end: &[u8], limit: usize) -> Vec<Shard> {
    let first = |shard: &Shard| shard.begin.is_empty();
    shards()
        .into_iter()
        .rev()
        .skip_while(|shard| shard.begin >= end && !first(shard))
        .take_while(|shard| begin < shard.end)
        .take(limit)
        .collect()
}

fn found(locations: &[Location<Card>], expected: &[Shard]) {
    let found: Vec<_> = locations.iter().map(|found| &found.begin[..]).collect();
    let begins: Vec<_> = expected.iter().map(|shard| shard.begin).collect();
    assert_eq!(found, begins);
    let found: Vec<_> = locations.iter().map(|found| &found.end[..]).collect();
    let ends: Vec<_> = expected.iter().map(|shard| shard.end).collect();
    assert_eq!(found, ends);
}

#[test]
fn shards_are_located_between_any_two_keys() {
    let office = divided();
    let mut rng = Rng::with_seed(1);
    for begin in KEYS {
        for end in KEYS.into_iter().filter(|end| !end.is_empty()) {
            for limit in [0, 1, rng.usize(2..6)] {
                let up = Search::Upwards { begin, end, limit };
                found(&office.catalog.locate(up), &upwards(begin, end, limit));
                let down = Search::Downwards { begin, end, limit };
                found(&office.catalog.locate(down), &downwards(begin, end, limit));
            }
        }
    }
}

#[test]
fn a_backwards_search_stays_within_one_shard() {
    let office = divided();
    let count = |begin, end| {
        let limit = 10;
        let up = office.catalog.locate(Search::Upwards { begin, end, limit });
        let down = office
            .catalog
            .locate(Search::Downwards { begin, end, limit });
        [up.len(), down.len()]
    };
    assert_eq!(count(b"e", b"d"), [1, 1]);
    assert_eq!(count(b"g", b"d"), [0, 0]);
    assert_eq!(count(b"d", b"c"), [0, 0]);
}

#[test]
fn a_key_is_located_from_either_side() {
    let office = divided();
    let begin = |search| office.catalog.locate(search)[0].begin.clone();
    assert_eq!(begin(Search::Containing(b"c"))[..], b"c"[..]);
    assert_eq!(begin(Search::Before(b"c"))[..], b""[..]);
    assert_eq!(begin(Search::Before(b"d"))[..], b"c"[..]);
}
