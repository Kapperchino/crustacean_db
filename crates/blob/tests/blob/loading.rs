use std::cell::RefCell;

use crustacean_blob::{
    boundary::Window,
    chunker::ChunkBytes,
    container::Wrapping,
    loading::{Loader, Portion, Stored, load_all},
    snapshot::{Arrangement, Row, write},
};
use crustacean_core::{error::ErrorCode, interval::Interval, version::Version};

use crate::granule::Doubling;

struct Shelf {
    files: Vec<Vec<u8>>,
    journal: RefCell<Vec<String>>,
}

impl Shelf {
    fn note(&self, deed: &str, load: i64) {
        self.journal.borrow_mut().push(format!("{deed} {load}"));
    }
}

impl Loader for Shelf {
    fn start(&self, stored: &Stored<'_>) -> i64 {
        let load = i64::from(stored.name[0] - b'0');
        self.note("start", load);
        load
    }

    fn contents(&self, load: i64, length: usize) -> Option<&[u8]> {
        self.note("get", load);
        self.files
            .get(load as usize)
            .map(|file| &file[..length])
            .filter(|file| !file.is_empty())
    }

    fn release(&self, load: i64) {
        self.note("free", load);
    }
}

const KEYS: [&[u8]; 3] = [b"a", b"b", b"c"];
const NAMES: [&[u8]; 3] = [b"0", b"1", b"2"];

fn snapshot_of(key: &[u8]) -> Vec<u8> {
    let rows = [Row { key, value: b"v" }];
    let wrapping = Wrapping {
        filter: None,
        zstd: &Doubling,
        cipher: None,
    };
    write(rows, Arrangement::Sorted, ChunkBytes(100), wrapping)
        .expect("a snapshot is written")
        .parts()
        .concat()
}

fn stored(name: &'static [u8], length: usize) -> Stored<'static> {
    Stored {
        name,
        offset: 0,
        length: length as i64,
        whole_length: length as i64,
        version: Version(5),
        cipher: None,
    }
}

fn portions(shelf: &Shelf) -> Vec<Portion<'static>> {
    shelf
        .files
        .iter()
        .zip(NAMES)
        .map(|(file, name)| Portion {
            included: Version(9),
            range: Interval::new(b"", b"\xff").expect("the range is ordered"),
            snapshot: Some(stored(name, file.len())),
            deltas: Vec::new(),
            recent: Vec::new(),
        })
        .collect()
}

fn load(shelf: &Shelf, parallelism: usize) -> Result<Vec<Vec<u8>>, ErrorCode> {
    let mut keys = Vec::new();
    let window = Window {
        since: Version(0),
        until: Version(9),
    };
    load_all(
        &portions(shelf),
        window,
        parallelism,
        shelf,
        &Doubling,
        |_, materialized| {
            let rows = materialized.merged.rows.iter();
            keys.extend(rows.map(|row| row.key.to_vec()));
        },
    )
    .map(|()| keys)
}

fn shelf(files: Vec<Vec<u8>>) -> Shelf {
    Shelf {
        files,
        journal: RefCell::default(),
    }
}

#[test]
fn one_granule_at_a_time_is_loaded_and_released_in_turn() {
    let shelf = shelf(KEYS.map(snapshot_of).to_vec());
    assert_eq!(load(&shelf, 1), Ok(KEYS.map(<[u8]>::to_vec).to_vec()));
    let expected = [
        "start 0", "get 0", "free 0", "start 1", "get 1", "free 1", "start 2", "get 2", "free 2",
    ];
    assert_eq!(*shelf.journal.borrow(), expected);
}

#[test]
fn parallel_loads_stay_ahead_by_the_wanted_count() {
    let shelf = shelf(KEYS.map(snapshot_of).to_vec());
    assert!(load(&shelf, 2).is_ok());
    let expected = [
        "start 0", "start 1", "get 0", "free 0", "start 2", "get 1", "free 1", "get 2", "free 2",
    ];
    assert_eq!(*shelf.journal.borrow(), expected);
}

#[test]
fn a_file_that_cannot_be_loaded_is_an_error_and_everything_is_released() {
    let shelf = shelf(vec![snapshot_of(b"a"), Vec::new(), snapshot_of(b"c")]);
    assert_eq!(
        load(&shelf, 3),
        Err(ErrorCode::BLOB_GRANULE_FILE_LOAD_ERROR)
    );
    let journal = shelf.journal.borrow();
    let count = |deed: &str| {
        journal
            .iter()
            .filter(|entry| entry.starts_with(deed))
            .count()
    };
    assert_eq!(count("start"), 3);
    assert_eq!(count("free"), 3);
}
