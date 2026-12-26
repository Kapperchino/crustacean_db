use std::collections::HashSet;

use crustacean_special_keys::registry::{Book, Registration, registrations};

fn known(api_version: i32) -> Vec<Registration> {
    registrations(api_version).collect()
}

fn keys(book: Book) -> (Vec<u8>, Vec<u8>) {
    known(710)
        .into_iter()
        .find(|entry| entry.book == book)
        .map(|entry| (entry.keys.begin().to_vec(), entry.keys.end().to_vec()))
        .unwrap()
}

#[test]
fn the_api_version_decides_what_is_registered() {
    let counts = [620, 630, 699, 700, 719, 720, 730].map(|version| known(version).len());
    assert_eq!(counts, [0, 11, 11, 33, 33, 32, 32]);
    let has_profiling = |version| {
        known(version)
            .iter()
            .any(|entry| entry.book == Book::Profiling)
    };
    assert!(has_profiling(719) && !has_profiling(720));
}

#[test]
fn ranges_are_those_of_upstream() {
    let range = |begin: &[u8], end: &[u8]| (begin.to_vec(), end.to_vec());
    assert_eq!(
        keys(Book::ExcludedServers),
        range(
            b"\xff\xff/management/excluded/",
            b"\xff\xff/management/excluded0"
        )
    );
    assert_eq!(
        keys(Book::Lock),
        range(
            b"\xff\xff/management/db_locked",
            b"\xff\xff/management/db_locked\0"
        )
    );
    assert_eq!(
        keys(Book::Tracing),
        range(b"\xff\xff/tracing/", b"\xff\xff/tracing0")
    );
    assert_eq!(
        keys(Book::ConflictingKeys),
        range(
            b"\xff\xff/transaction/conflicting_keys/",
            b"\xff\xff/transaction/conflicting_keys/\xff\xff"
        )
    );
    assert_eq!(
        keys(Book::Status),
        range(b"\xff\xff/status/json", b"\xff\xff/status/json\0")
    );
}

#[test]
fn registered_ranges_are_apart() {
    let mut entries = known(710);
    entries.sort_by(|a, b| a.keys.begin().cmp(b.keys.begin()));
    assert!(entries.iter().all(|entry| !entry.keys.is_empty()));
    assert!(
        entries
            .windows(2)
            .all(|pair| pair[0].keys.end() < pair[1].keys.begin())
    );
    let books: HashSet<i32> = entries.iter().map(|entry| entry.book as i32).collect();
    assert_eq!(books.len(), entries.len());
}
