use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Isolation, Privilege, Row, Rows, Selection, Transaction},
    uid::Uid,
};
use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::{error::ErrorCode, key::KeyRange, selector::KeySelector, version::Version};
use crustacean_grv_proxy::{
    client_settings::SettingsVersion,
    settings_office::{SettingsDesk, Timing, serve_settings},
};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const MIGRATED: &[u8] = b"\xff\x02/fdbClientInfo/migrated/";
const LEGACY_LIMIT: &[u8] = b"\xff\x02/fdbClientInfo/client_txn_size_limit/";
const LIMIT: &[u8] = b"\xff\xff/global_config/config/fdb_client_info/client_txn_size_limit";
const VERSION: &[u8] = b"\xff/globalConfig/v";
const SETTING: &[u8] = b"\xff/globalConfig/k/a";

#[derive(Clone, Default)]
struct Store {
    rows: Rc<RefCell<BTreeMap<Bytes, Bytes>>>,
    refused_commits: Rc<Cell<u32>>,
    recovered: Rc<Cell<u32>>,
}

impl Store {
    fn put(&self, key: &'static [u8], value: &[u8]) {
        let value = Bytes::copy_from_slice(value);
        self.rows
            .borrow_mut()
            .insert(Bytes::from_static(key), value);
    }

    fn holds(&self, key: &[u8]) -> bool {
        self.rows.borrow().contains_key(key)
    }
}

impl Database for Store {
    type Transaction = Self;

    fn begin(&self, _: Dialect) -> Self {
        self.clone()
    }
    fn discard_unbound(&self, _: Dialect) {}
}

impl Transaction for Store {
    fn claim(&self, _: Privilege) -> Result<(), Fault> {
        Ok(())
    }
    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        ready(Ok(self.rows.borrow().get(key).cloned())).boxed_local()
    }
    fn property(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.get(key)
    }
    fn glance(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.get(key)
    }
    fn scan(&self, range: &KeyRange, _: usize) -> Operation<Rows> {
        let rows = self.rows.borrow();
        let within = rows
            .range(range.begin().clone()..range.end().clone())
            .map(|(key, value)| Row {
                key: key.clone(),
                value: value.clone(),
            });
        ready(Ok(Rows::Complete(within.collect()))).boxed_local()
    }
    fn select(&self, _: &Selection) -> Operation<Rows> {
        pending().boxed_local()
    }
    fn resolve(&self, _: &KeySelector, _: Isolation) -> Operation<Bytes> {
        pending().boxed_local()
    }
    fn read_version(&self) -> Operation<Version> {
        pending().boxed_local()
    }
    fn watch(&self, _: &[u8]) -> Operation<()> {
        pending().boxed_local()
    }
    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.rows
            .borrow_mut()
            .insert(Bytes::copy_from_slice(key), Bytes::copy_from_slice(value));
        Ok(())
    }
    fn add(&self, _: &[u8], _: i64) -> Result<(), Fault> {
        Ok(())
    }
    fn stamp(&self, _: &[u8], _: &[u8]) -> Result<(), Fault> {
        Ok(())
    }
    fn clear(&self, _: &KeyRange) -> Result<(), Fault> {
        Ok(())
    }
    fn guard_reads(&self, _: &KeyRange) -> Result<(), Fault> {
        Ok(())
    }
    fn guard_writes(&self, _: &KeyRange) -> Result<(), Fault> {
        Ok(())
    }
    fn commit(&self) -> Operation<()> {
        let refusals = self.refused_commits.get();
        self.refused_commits.set(refusals.saturating_sub(1));
        ready(match refusals {
            0 => Ok(()),
            _ => {
                self.rows.borrow_mut().remove(MIGRATED);
                Err(Fault::genuine(ErrorCode::NOT_COMMITTED))
            }
        })
        .boxed_local()
    }
    fn committed_version(&self) -> Version {
        Version(0)
    }
    fn recover(&self, _: Fault) -> Operation<()> {
        self.recovered.set(self.recovered.get() + 1);
        ready(Ok(())).boxed_local()
    }
    fn reset(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn renew(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn follow(&self, _: Uid) -> Result<(), Fault> {
        Ok(())
    }
}

struct Desk {
    host: Bench,
    store: Store,
    requests: Rc<RefCell<VecDeque<i64>>>,
    notes: Rc<RefCell<Vec<String>>>,
}

impl SettingsDesk for Desk {
    type Host = Bench;
    type Database = Store;

    fn host(&self) -> &Bench {
        &self.host
    }
    fn database(&self) -> &Store {
        &self.store
    }
    fn timing(&self) -> Timing {
        Timing {
            longest_migration: 5.0,
            longest_refresh: 10.0,
            refresh_interval: 1.0,
            most_rows: 1000,
        }
    }
    fn request(&self) -> Operation<SettingsVersion> {
        match self.requests.borrow_mut().pop_front() {
            None => pending().boxed_local(),
            Some(known) => ready(Ok(SettingsVersion(known))).boxed_local(),
        }
    }
    fn keep(&self, settings: &[Row]) {
        self.notes
            .borrow_mut()
            .push(format!("keep {}", settings.len()));
    }
    fn serve(&self, version: SettingsVersion) {
        self.notes.borrow_mut().push(format!("serve {}", version.0));
    }
    fn refuse(&self, fault: Fault) {
        self.notes
            .borrow_mut()
            .push(format!("refuse {}", fault.code.0));
    }
}

#[test]
fn settings_are_migrated_once_and_refreshed_every_second() {
    let host = Bench::new(Dice::seeded(1));
    let store = Store::default();
    store.put(LEGACY_LIMIT, &7_i64.to_le_bytes());
    store.put(VERSION, &3_i64.to_be_bytes());
    store.refused_commits.set(2);
    let (requests, notes) = (Rc::new(RefCell::default()), Rc::new(RefCell::default()));
    let mut service = serve_settings(Desk {
        host: host.clone(),
        store: store.clone(),
        requests: Rc::clone(&requests),
        notes: Rc::clone(&notes),
    })
    .boxed_local();
    let mut advance = |seconds: f64| {
        host.run_for(seconds);
        assert_eq!((&mut service).now_or_never(), None);
        notes.take() as Vec<String>
    };

    assert_eq!(advance(0.0), ["keep 0"]);
    assert_eq!(store.recovered.get(), 2);
    assert!(store.holds(MIGRATED) && store.holds(LIMIT));
    let complaints = host
        .events()
        .iter()
        .filter(|event| event.kind == c"GlobalConfigRetryableMigrationError")
        .count();
    assert_eq!(complaints, 2);

    store.put(SETTING, b"x");
    store.put(VERSION, &9_i64.to_be_bytes());
    requests.borrow_mut().extend([4, 10]);
    assert_eq!(advance(0.5), Vec::<String>::new());
    assert_eq!(advance(0.6), ["keep 1", "serve 9", "refuse 1009"]);
}
