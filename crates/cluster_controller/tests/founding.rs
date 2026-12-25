use std::{cell::RefCell, collections::BTreeMap};

use bytes::Bytes;
use crustacean_backup::uid::Uid;
use crustacean_cluster_controller::{
    founding::{Mandate, Realm, Scribe, found},
    muster::Reach,
};
use crustacean_core::{key::KeyRange, tag::Locality, version::Version};
use crustacean_runtime::fault::Fault;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Line {
    Set(Vec<u8>, Vec<u8>),
    Clear(KeyRange),
    Seeds,
    Changes,
}

struct Page {
    stored: BTreeMap<&'static [u8], &'static [u8]>,
    lines: RefCell<Vec<Line>>,
    reach: Reach,
}

impl Page {
    fn holding(stored: &[(&'static [u8], &'static [u8])]) -> Self {
        Self {
            stored: stored.iter().copied().collect(),
            lines: RefCell::default(),
            reach: Reach::OneRegion,
        }
    }

    fn write(&self, line: Line) {
        self.lines.borrow_mut().push(line);
    }

    fn keys(&self) -> Vec<String> {
        let lines = self.lines.borrow();
        let key = |line: &Line| match line {
            Line::Set(key, _) => String::from_utf8_lossy(&key[1..]).into_owned(),
            Line::Clear(range) => {
                format!("clear {}", String::from_utf8_lossy(&range.begin()[1..]))
            }
            Line::Seeds => "seeds".to_owned(),
            Line::Changes => "changes".to_owned(),
        };
        lines.iter().map(key).collect()
    }

    fn value(&self, key: &[u8]) -> Option<Vec<u8>> {
        let lines = self.lines.borrow();
        lines.iter().find_map(|line| match line {
            Line::Set(known, value) if known == key => Some(value.clone()),
            _ => None,
        })
    }
}

impl Scribe for Page {
    fn stored(&self, key: &[u8]) -> Option<Bytes> {
        self.stored.get(key).copied().map(Bytes::from_static)
    }

    fn set(&self, key: &[u8], value: &[u8]) {
        self.write(Line::Set(key.to_vec(), value.to_vec()));
    }

    fn clear(&self, range: &KeyRange) {
        self.write(Line::Clear(range.clone()));
    }

    fn seed(&self) {
        self.write(Line::Seeds);
    }

    fn adopt_changes(&self) {
        self.write(Line::Changes);
    }

    fn check_snapshot(&self, _flag: Option<&Bytes>) {}

    fn pause_backups(&self) -> Bytes {
        Bytes::from_static(b"\xffpaused")
    }

    fn unique_id(&self) -> Uid {
        Uid([1, 2])
    }

    fn realm(&self) -> Realm {
        Realm {
            locality: Locality(3),
            coordinators: Bytes::from_static(b"new"),
            logs: Bytes::from_static(b"logs"),
            home: None,
            reach: self.reach,
            primary: vec![Some(Bytes::from_static(b"dc"))],
            remote: vec![None],
        }
    }

    fn finish(&self) -> Result<(), Fault> {
        Ok(())
    }
}

const CLUSTER: [&str; 6] = [
    "/globals/primaryLocality",
    "/backupDataFormat",
    "/coordinators",
    "/logs",
    "/primaryDatacenter",
    "clear \u{2}/tLogDatacenters/",
];

fn keys(page: &Page, epoch_end: i64, mandate: Mandate) -> Vec<String> {
    assert_eq!(found(page, Version(epoch_end), mandate), Ok(()));
    page.keys()
}

fn followed_by_the_cluster(first: &[&str], datacenters: &[&str]) -> Vec<String> {
    let lines = first.iter().chain(&CLUSTER).chain(datacenters);
    lines.map(|line| (*line).to_owned()).collect()
}

const DATA_CENTER: &str = "\u{2}/tLogDatacenters/\u{1}\u{2}\0\0\0dc";

#[test]
fn the_end_of_the_epoch_comes_before_the_changes() {
    let page = Page::holding(&[]);
    let written = keys(&page, 9, Mandate::Ordinary);
    let first = ["/globals/lastEpochEnd", "changes"];
    assert_eq!(written, followed_by_the_cluster(&first, &[DATA_CENTER]));
    let end = page.value(b"\xff/globals/lastEpochEnd");
    assert_eq!(end, Some(9_i64.to_le_bytes().to_vec()));
}

#[test]
fn a_new_database_is_seeded() {
    let page = Page {
        reach: Reach::ManyRegions,
        ..Page::holding(&[])
    };
    let written = keys(&page, 0, Mandate::Ordinary);
    let datacenters = [DATA_CENTER, "\u{2}/tLogDatacenters/\0"];
    assert_eq!(
        written,
        followed_by_the_cluster(&["seeds", "changes"], &datacenters)
    );
}

#[test]
fn a_forced_recovery_kills_other_storage_and_takes_the_lock() {
    let page = Page::holding(&[(b"\xff/writeRecovery", b"1")]);
    let safe = Locality(-1);
    let written = keys(&page, 9, Mandate::Forced { safe });
    let first = [
        "/snapshotEndVersion",
        "paused",
        "clear /writeRecovery",
        "/globals/killStorage",
        "/globals/lastEpochEnd",
        "/globals/rebootWhenDurable",
        "/moveKeysLock/Owner",
        "changes",
    ];
    assert_eq!(written, followed_by_the_cluster(&first, &[DATA_CENTER]));
    assert_eq!(page.value(b"\xff/globals/killStorage"), Some(vec![0xFF]));
}

#[test]
fn only_other_coordinators_are_remembered() {
    let previous = |stored| {
        let page = Page::holding(&[(b"\xff/coordinators", stored)]);
        keys(&page, 9, Mandate::Ordinary);
        page.value(b"\xff/previousCoordinators")
    };
    assert_eq!(previous(b"new"), None);
    assert_eq!(previous(b"old"), Some(b"old".to_vec()));
}
