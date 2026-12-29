#![allow(dead_code)]

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Isolation, Privilege, Row, Rows, Selection, Transaction},
    uid::Uid,
};
use crustacean_cluster_controller::records::{Connection, Records};
use crustacean_core::{error::ErrorCode, key::KeyRange, selector::KeySelector, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{
    FutureExt,
    future::{pending, ready},
};

use crate::bench::Bench;

pub const PROTOCOL: u64 = 0x0FDB_00B0_7300_0000;
pub const VERSION: Version = Version(4321);

type Contents = BTreeMap<Bytes, Bytes>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Deed {
    Begin(Dialect),
    Discard,
    Claim(Privilege),
    Watch(Bytes),
    Commit,
    Reset,
    GuardReads(KeyRange),
    GuardWrites(KeyRange),
    Forget(Bytes),
    End,
}

#[derive(Clone, Copy, Default)]
enum Commits {
    #[default]
    Landing,
    Hanging,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Watches {
    #[default]
    Counted,
    Endless,
}

struct Farewell {
    shelves: Rc<Shelves>,
    deed: Deed,
}

impl Drop for Farewell {
    fn drop(&mut self) {
        if self.shelves.watches.get() == Watches::Endless {
            self.shelves.deeds.borrow_mut().push(self.deed.clone());
        }
    }
}

#[derive(Default)]
struct Shelves {
    rows: RefCell<Contents>,
    deeds: RefCell<Vec<Deed>>,
    conflicts: Cell<usize>,
    changes: Cell<usize>,
    commits: Cell<Commits>,
    watches: Cell<Watches>,
    ids: Cell<u64>,
}

#[derive(Clone)]
pub struct Archive {
    pub bench: Bench,
    shelves: Rc<Shelves>,
}

#[derive(Clone)]
pub struct Draft {
    shelves: Rc<Shelves>,
    written: Rc<RefCell<Contents>>,
    _farewell: Rc<Farewell>,
}

impl Archive {
    pub fn new(bench: Bench) -> Self {
        Self {
            bench,
            shelves: Rc::default(),
        }
    }

    pub fn conflicting(self, conflicts: usize) -> Self {
        self.shelves.conflicts.set(conflicts);
        self
    }

    pub fn hanging(self) -> Self {
        self.shelves.commits.set(Commits::Hanging);
        self
    }

    pub fn unchanging(self) -> Self {
        self.shelves.watches.set(Watches::Endless);
        self
    }

    fn farewell(&self, deed: Deed) -> Farewell {
        Farewell {
            shelves: self.shelves.clone(),
            deed,
        }
    }

    pub fn changing(self, changes: usize) -> Self {
        self.shelves.changes.set(changes);
        self
    }

    pub fn with(self, key: &[u8], value: &[u8]) -> Self {
        let row = (Bytes::copy_from_slice(key), Bytes::copy_from_slice(value));
        self.shelves.rows.borrow_mut().extend([row]);
        self
    }

    pub fn row(&self, key: &[u8]) -> Option<Bytes> {
        self.shelves.rows.borrow().get(key).cloned()
    }

    pub fn keys(&self) -> Vec<Bytes> {
        self.shelves.rows.borrow().keys().cloned().collect()
    }

    pub fn deeds(&self) -> Vec<Deed> {
        self.shelves.deeds.take()
    }
}

impl Records for Archive {
    type Host = Bench;
    type Database = Self;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn database(&self, _connection: Connection) -> Self {
        self.clone()
    }

    fn unique_id(&self) -> Uid {
        self.shelves.ids.set(self.shelves.ids.get() + 1);
        Uid([7, self.shelves.ids.get()])
    }

    fn protocol(&self) -> u64 {
        PROTOCOL
    }

    fn row_limit(&self) -> usize {
        4
    }
}

impl Database for Archive {
    type Transaction = Draft;

    fn begin(&self, dialect: Dialect) -> Draft {
        let draft = Draft {
            shelves: self.shelves.clone(),
            written: Rc::new(RefCell::new(self.shelves.rows.borrow().clone())),
            _farewell: Rc::new(self.farewell(Deed::End)),
        };
        draft.note(Deed::Begin(dialect));
        draft
    }

    fn discard_unbound(&self, _: Dialect) {
        self.shelves.deeds.borrow_mut().push(Deed::Discard);
    }
}

fn spent(counter: &Cell<usize>) -> bool {
    let left = counter.get();
    counter.set(left.saturating_sub(1));
    left == 0
}

impl Draft {
    fn note(&self, deed: Deed) {
        self.shelves.deeds.borrow_mut().push(deed);
    }

    fn land(&self) -> Result<(), Fault> {
        match spent(&self.shelves.conflicts) {
            true => {
                let written = self.written.borrow().clone();
                self.shelves.rows.replace(written);
                Ok(())
            }
            false => Err(Fault::genuine(ErrorCode::NOT_COMMITTED)),
        }
    }

    fn start_over(&self) {
        let stored = self.shelves.rows.borrow().clone();
        self.written.replace(stored);
    }
}

fn soon<T: 'static>(outcome: Result<T, Fault>) -> Operation<T> {
    ready(outcome).boxed_local()
}

impl Transaction for Draft {
    fn claim(&self, privilege: Privilege) -> Result<(), Fault> {
        self.note(Deed::Claim(privilege));
        Ok(())
    }

    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        soon(Ok(self.written.borrow().get(key).cloned()))
    }

    fn property(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.get(key)
    }

    fn glance(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.get(key)
    }

    fn scan(&self, range: &KeyRange, rows: usize) -> Operation<Rows> {
        let written = self.written.borrow();
        let found = written.iter().filter(|(key, _)| range.contains(key));
        let found: Vec<Row> = found
            .take(rows)
            .map(|(key, value)| Row {
                key: key.clone(),
                value: value.clone(),
            })
            .collect();
        soon(Ok(Rows::Complete(found)))
    }

    fn select(&self, _selection: &Selection) -> Operation<Rows> {
        soon(Err(Fault::INTERNAL))
    }

    fn resolve(&self, _selector: &KeySelector, _isolation: Isolation) -> Operation<Bytes> {
        soon(Err(Fault::INTERNAL))
    }

    fn committed_version(&self) -> Version {
        VERSION
    }

    fn read_version(&self) -> Operation<Version> {
        soon(Ok(VERSION))
    }

    fn watch(&self, key: &[u8]) -> Operation<()> {
        let key = Bytes::copy_from_slice(key);
        self.note(Deed::Watch(key.clone()));
        let farewell = Farewell {
            shelves: self.shelves.clone(),
            deed: Deed::Forget(key),
        };
        match (self.shelves.watches.get(), spent(&self.shelves.changes)) {
            (Watches::Endless, _) => async move {
                let _farewell = farewell;
                pending().await
            }
            .boxed_local(),
            (Watches::Counted, true) => soon(Err(Fault::CANCELLED)),
            (Watches::Counted, false) => soon(Ok(())),
        }
    }

    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        let row = (Bytes::copy_from_slice(key), Bytes::copy_from_slice(value));
        self.written.borrow_mut().extend([row]);
        Ok(())
    }

    fn add(&self, _key: &[u8], _amount: i64) -> Result<(), Fault> {
        Err(Fault::INTERNAL)
    }

    fn stamp(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.set(key, value)
    }

    fn clear(&self, range: &KeyRange) -> Result<(), Fault> {
        self.written
            .borrow_mut()
            .retain(|key, _| !range.contains(key));
        Ok(())
    }

    fn guard_reads(&self, range: &KeyRange) -> Result<(), Fault> {
        self.note(Deed::GuardReads(range.clone()));
        Ok(())
    }

    fn guard_writes(&self, range: &KeyRange) -> Result<(), Fault> {
        self.note(Deed::GuardWrites(range.clone()));
        Ok(())
    }

    fn commit(&self) -> Operation<()> {
        self.note(Deed::Commit);
        match self.shelves.commits.get() {
            Commits::Landing => soon(self.land()),
            Commits::Hanging => pending().boxed_local(),
        }
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        soon(match fault.code {
            ErrorCode::NOT_COMMITTED => {
                self.start_over();
                Ok(())
            }
            _ => Err(fault),
        })
    }

    fn reset(&self) -> Result<(), Fault> {
        self.note(Deed::Reset);
        self.start_over();
        Ok(())
    }

    fn renew(&self) -> Result<(), Fault> {
        self.reset()
    }
}
