mod bench;

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    file::{
        cleaning::{Cleaning, CleaningKnobs, Intent},
        logs::{DESTINATIONS, LATEST_VERSIONS, log_prefix},
        records::BackupRecords,
    },
    uid::Uid,
};

use bench::{Bench, Dice, store::Store};

const FORGOTTEN: Uid = Uid([1, 2]);
const DESTINATION: &[u8] = b"destination";

fn key(parts: &[&[u8]]) -> Bytes {
    parts.concat().into()
}

struct Kitchen {
    bench: Bench,
    store: Store,
}

impl Kitchen {
    fn dirty(seed: u64, version: i64) -> Self {
        let bench = Bench::new(&Dice::seeded(seed));
        let store = Store::new(&bench);
        let history = key(&[LATEST_VERSIONS, DESTINATION, &FORGOTTEN.bytes()]);
        let log = key(&[&log_prefix(DESTINATION), b"\x07", b"\0\0\0\0\0\0\0\x05"]);
        store.fill(&BTreeMap::from([
            (key(&[DESTINATIONS, b"ranges"]), key(&[DESTINATION])),
            (history, key(&[&version.to_le_bytes()])),
            (BackupRecords::of(FORGOTTEN).state().key, key(&[b"3"])),
            (log, key(&[b"mutations"])),
        ]));
        Self { bench, store }
    }

    fn clean(&self, intent: Intent, least_seconds: f64) -> Vec<String> {
        let told = Rc::new(RefCell::new(Vec::new()));
        let (host, store, heard) = (self.bench.clone(), self.store.clone(), told.clone());
        let cleaning = Actor::launch(async move {
            let cleaning = Cleaning {
                host: &host,
                database: &store,
                knobs: CleaningKnobs {
                    least_seconds,
                    versions_per_second: 1,
                    versions_per_hash: 1_000_000,
                    rows: 1_000,
                },
                intent,
                tell: &|text| heard.borrow_mut().push(text.trim().to_string()),
            };
            cleaning.run().await
        });
        self.bench.finish(&cleaning).expect("a cleaned database");
        told.take()
    }

    fn logs(&self) -> usize {
        let prefix = log_prefix(DESTINATION);
        let rows = self.store.rows();
        rows.keys().filter(|key| key.starts_with(&prefix)).count()
    }
}

#[test]
fn inspection_erases_nothing() {
    let kitchen = Kitchen::dirty(1, -7_200);
    let told = kitchen.clean(Intent::Inspect, 60.0);
    assert!(
        told.iter()
            .any(|text| text.starts_with("Found a Backup that is"))
    );
    assert!(
        told.iter()
            .any(|text| text.starts_with("Passing `--delete-data' would delete"))
    );
    assert_eq!(kitchen.logs(), 1);
}

#[test]
fn a_forgotten_log_is_erased() {
    for seed in 0..20 {
        let kitchen = Kitchen::dirty(seed, -7_200);
        let told = kitchen.clean(Intent::Erase, 60.0);
        let verdict = told.last().expect("a verdict");
        assert!(
            verdict.starts_with("Successfully removed") || verdict.contains("possibly removed"),
            "{verdict}"
        );
        let destination = key(&[DESTINATIONS, b"ranges"]);
        assert_eq!(kitchen.store.row(&destination), None);
    }
}

#[test]
fn a_recent_log_is_kept() {
    let kitchen = Kitchen::dirty(3, -1);
    let told = kitchen.clean(Intent::Erase, 1e12);
    assert!(told.last().expect("a verdict").contains("not at least"));
    assert_eq!(kitchen.logs(), 1);
}

#[test]
fn an_undisturbed_removal_is_announced() {
    let mut kitchen = Kitchen::dirty(1, -7_200);
    kitchen.store = kitchen.store.calm();
    let told = kitchen.clean(Intent::Erase, 60.0);
    let verdict = told.last().expect("a verdict");
    assert!(verdict.starts_with("Successfully removed"), "{verdict}");
}
