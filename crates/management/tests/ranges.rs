mod town;

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect};
use crustacean_core::key::KeyRange;
use crustacean_management::ranges::{Boundary, Change, Edit, Settings, change, every};
use futures::executor::block_on;
use town::Town;

const NOTHING: Settings = Settings {
    replication: None,
    team: None,
};

fn copies(replication: i32) -> Settings {
    Settings {
        replication: Some(replication),
        ..NOTHING
    }
}

fn team(team: i32) -> Settings {
    Settings {
        team: Some(team),
        ..NOTHING
    }
}

fn boundary((key, settings): &(&'static str, Settings)) -> Boundary {
    Boundary {
        key: Bytes::from_static(key.as_bytes()),
        settings: *settings,
    }
}

fn range(begin: &'static str, end: &'static str) -> KeyRange {
    KeyRange::new(begin.into(), end.into()).expect("an ordered range")
}

fn edits(change: Change, known: &[(&'static str, Settings)]) -> Vec<Edit> {
    let known: Vec<Boundary> = known.iter().map(boundary).collect();
    change.edits(&range("b", "d"), &known)
}

fn set(key: &'static str, settings: Settings) -> Edit {
    Edit::Set(boundary(&(key, settings)))
}

fn erase(key: &'static str) -> Edit {
    Edit::Erase(key.into())
}

#[test]
fn a_first_range_gets_both_boundaries() {
    let wanted = [set("b", copies(3)), set("d", NOTHING)];
    assert_eq!(edits(Change::Update(copies(3)), &[]), wanted);
    assert_eq!(edits(Change::Replace(NOTHING), &[]), [set("b", NOTHING)]);
}

#[test]
fn equal_neighbours_are_joined() {
    let known = [
        ("a", copies(3)),
        ("b", team(1)),
        ("c", team(2)),
        ("d", copies(3)),
    ];
    let wanted = [erase("b"), erase("c"), erase("d")];
    assert_eq!(edits(Change::Replace(copies(3)), &known), wanted);
}

#[test]
fn an_update_keeps_what_it_does_not_name() {
    let known = [("a", team(1)), ("c", team(2)), ("e", NOTHING)];
    let both = |team| Settings {
        replication: Some(3),
        team: Some(team),
    };
    let wanted = [set("b", both(1)), set("c", both(2)), set("d", team(2))];
    assert_eq!(edits(Change::Update(copies(3)), &known), wanted);
}

#[test]
fn a_split_without_a_later_boundary_stores_the_bare_change() {
    let wanted = [set("b", copies(3)), set("d", team(1))];
    assert_eq!(edits(Change::Update(copies(3)), &[("a", team(1))]), wanted);
}

#[test]
fn changes_are_stored_and_read_back() {
    let town = Town::with(&[]);
    let transaction = town.begin(Dialect::ReadsItsWrites);
    let update = |begin, end, settings| {
        let range = range(begin, end);
        let change = change(&town, &transaction, &range, Change::Update(settings));
        block_on(change).expect("a changed map");
    };
    update("b", "f", copies(3));
    update("c", "d", team(7));
    let found = block_on(every(&town, &transaction)).expect("every boundary");
    let last = Boundary {
        key: Bytes::from_static(b"\xff\xff"),
        settings: NOTHING,
    };
    let wanted = [
        ("", NOTHING),
        ("b", copies(3)),
        ("c", team(7)),
        ("d", copies(3)),
        ("f", NOTHING),
    ];
    let wanted: Vec<_> = wanted.iter().map(boundary).chain([last]).collect();
    assert_eq!(found, wanted);
}
