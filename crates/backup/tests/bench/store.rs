use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Row, Rows, Transaction};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::Operation,
    promise::{Promise, Promised},
};
use futures::FutureExt;

use super::Bench;

const CONFLICT: Fault = Fault::genuine(ErrorCode::NOT_COMMITTED);
const UNKNOWN: Fault = Fault::genuine(ErrorCode::COMMIT_UNKNOWN_RESULT);
const KEY_LIMIT: usize = 10_000;
const SYSTEM: &[u8] = b"\xff";

#[derive(Clone)]
struct Watch {
    key: Bytes,
    seen: Option<Bytes>,
    changed: Promise<()>,
}

#[derive(Default)]
struct Contents {
    rows: BTreeMap<Bytes, Bytes>,
    modified: BTreeMap<Bytes, i64>,
    version: i64,
    watches: Vec<Watch>,
}

impl Contents {
    fn write(&mut self, write: &Write) {
        self.version += 1;
        let version = self.version;
        match write {
            Write::Set(key, value) => {
                self.rows.insert(key.clone(), value.clone());
                self.modified.insert(key.clone(), version);
            }
            Write::Add(key, amount) => {
                let sum = self.number(key) + amount;
                self.write(&Write::Set(key.clone(), sum.to_le_bytes().to_vec().into()));
            }
            Write::Clear(range) => {
                let cleared: Vec<Bytes> = self
                    .rows
                    .keys()
                    .filter(|key| range.contains(key))
                    .cloned()
                    .collect();
                cleared.into_iter().for_each(|key| {
                    self.rows.remove(&key);
                    self.modified.insert(key, version);
                });
            }
        }
    }

    fn number(&self, key: &Bytes) -> i64 {
        self.rows.get(key).map_or(0, |value| {
            i64::from_le_bytes(
                value
                    .as_ref()
                    .try_into()
                    .expect("a counter has eight bytes"),
            )
        })
    }

    fn changed_watches(&mut self) -> Vec<Watch> {
        let (waiting, changed) = std::mem::take(&mut self.watches)
            .into_iter()
            .partition(|watch| self.rows.get(&watch.key) == watch.seen.as_ref());
        self.watches = waiting;
        changed
    }
}

#[derive(Clone)]
enum Write {
    Set(Bytes, Bytes),
    Add(Bytes, i64),
    Clear(KeyRange),
}

#[derive(Clone)]
pub struct Store {
    bench: Bench,
    contents: Rc<RefCell<Contents>>,
    unbound: Rc<Cell<usize>>,
}

impl Store {
    pub fn unbound(&self) -> usize {
        self.unbound.get()
    }

    pub fn new(bench: &Bench) -> Self {
        Self {
            bench: bench.clone(),
            contents: Rc::default(),
            unbound: Rc::default(),
        }
    }

    pub fn row(&self, key: &Bytes) -> Option<Bytes> {
        self.contents.borrow().rows.get(key).cloned()
    }

    pub fn number(&self, key: &Bytes) -> i64 {
        self.contents.borrow().number(key)
    }

    pub fn set(&self, key: &'static [u8], value: Bytes) {
        self.apply(&[Write::Set(Bytes::from_static(key), value)]);
    }

    pub fn clear(&self, key: &'static [u8]) {
        let range = KeyRange::single(Bytes::from_static(key));
        self.apply(&[Write::Clear(range)]);
    }

    pub fn rows(&self) -> BTreeMap<Bytes, Bytes> {
        self.contents.borrow().rows.clone()
    }

    pub fn fill(&self, rows: &BTreeMap<Bytes, Bytes>) {
        let writes: Vec<Write> = rows
            .iter()
            .map(|(key, value)| Write::Set(key.clone(), value.clone()))
            .collect();
        self.apply(&writes);
    }

    fn apply(&self, writes: &[Write]) {
        let changed = {
            let mut contents = self.contents.borrow_mut();
            writes.iter().for_each(|write| contents.write(write));
            contents.changed_watches()
        };
        changed
            .into_iter()
            .for_each(|watch| watch.changed.settle(Ok(())));
    }
}

impl Database for Store {
    type Transaction = Attempt;

    fn begin(&self, _dialect: Dialect) -> Attempt {
        Attempt {
            store: self.clone(),
            state: Rc::default(),
        }
    }

    fn discard_unbound(&self) {
        self.unbound.set(self.unbound.get() + 1);
    }
}

#[derive(Default)]
struct Progress {
    claimed: Vec<Privilege>,
    snapshot: Option<i64>,
    guarded: Vec<KeyRange>,
    reads: BTreeMap<Bytes, Option<Bytes>>,
    writes: Vec<Write>,
    watches: Vec<Watch>,
}

#[derive(Clone)]
pub struct Attempt {
    store: Store,
    state: Rc<RefCell<Progress>>,
}

impl Attempt {
    fn demand_access(&self, range: &KeyRange) {
        let claimed = &self.state.borrow().claimed;
        assert!(claimed.contains(&Privilege::LockAware));
        assert!(range.end() <= SYSTEM || claimed.contains(&Privilege::SystemKeys));
    }

    fn write(&self, range: &KeyRange, write: Write) -> Result<(), Fault> {
        self.demand_access(range);
        match range.begin().len() > KEY_LIMIT {
            true => Err(Fault::genuine(ErrorCode::KEY_TOO_LARGE)),
            false => {
                self.state.borrow_mut().writes.push(write);
                Ok(())
            }
        }
    }

    fn guard(&self, range: KeyRange) {
        self.demand_access(&range);
        let version = self.store.contents.borrow().version;
        let mut state = self.state.borrow_mut();
        state.snapshot = state.snapshot.or(Some(version));
        state.guarded.push(range);
    }

    fn conflicts(&self) -> bool {
        let state = self.state.borrow();
        let snapshot = state.snapshot.unwrap_or(i64::MAX);
        let contents = self.store.contents.borrow();
        contents
            .modified
            .iter()
            .filter(|(_, version)| **version > snapshot)
            .any(|(key, _)| state.guarded.iter().any(|range| range.contains(key)))
    }

    fn land(&self) -> Result<(), Fault> {
        match (self.conflicts(), self.store.bench.dice.below(12)) {
            (true, _) | (_, 0) => Err(CONFLICT),
            (_, 1) => {
                self.store.apply(&self.state.borrow().writes.clone());
                Err(UNKNOWN)
            }
            _ => {
                self.store.apply(&self.state.borrow().writes.clone());
                let watches = std::mem::take(&mut self.state.borrow_mut().watches);
                self.store.contents.borrow_mut().watches.extend(watches);
                self.store.apply(&[]);
                Ok(())
            }
        }
    }
}

impl Transaction for Attempt {
    fn claim(&self, privilege: Privilege) -> Result<(), Fault> {
        self.state.borrow_mut().claimed.push(privilege);
        Ok(())
    }

    fn property(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.get(key)
    }

    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        let key = Bytes::copy_from_slice(key);
        self.guard(KeyRange::single(key.clone()));
        let value = self.store.row(&key);
        self.state.borrow_mut().reads.insert(key, value.clone());
        let pause = self.store.bench.soon();
        async move { pause.await.map(|()| value) }.boxed_local()
    }

    fn scan(&self, range: &KeyRange, rows: usize) -> Operation<Rows> {
        self.guard(range.clone());
        let found: Vec<Row> = self
            .store
            .contents
            .borrow()
            .rows
            .iter()
            .filter(|(key, _)| range.contains(key))
            .take(rows)
            .map(|(key, value)| Row {
                key: key.clone(),
                value: value.clone(),
            })
            .collect();
        let pause = self.store.bench.soon();
        async move { pause.await.map(|()| Rows::Complete(found)) }.boxed_local()
    }

    fn read_version(&self) -> Operation<Version> {
        let version = Version(self.store.contents.borrow().version);
        Promised::settled(Ok(version)).boxed_local()
    }

    fn watch(&self, key: &[u8]) -> Operation<()> {
        let key = Bytes::copy_from_slice(key);
        let own = self
            .state
            .borrow()
            .writes
            .iter()
            .rev()
            .find_map(|write| match write {
                Write::Set(written, value) if *written == key => Some(value.clone()),
                _ => None,
            });
        let read = self.state.borrow().reads.get(&key).cloned();
        let watch = Watch {
            seen: own.or_else(|| read.unwrap_or_else(|| self.store.row(&key))),
            key,
            changed: Promise::default(),
        };
        let changed = watch.changed.promised();
        self.state.borrow_mut().watches.push(watch);
        changed.boxed_local()
    }

    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        let key = Bytes::copy_from_slice(key);
        let write = Write::Set(key.clone(), Bytes::copy_from_slice(value));
        self.write(&KeyRange::single(key), write)
    }

    fn add(&self, key: &[u8], amount: i64) -> Result<(), Fault> {
        let key = Bytes::copy_from_slice(key);
        self.write(&KeyRange::single(key.clone()), Write::Add(key, amount))
    }

    fn clear(&self, range: &KeyRange) -> Result<(), Fault> {
        self.write(range, Write::Clear(range.clone()))
    }

    fn guard_reads(&self, range: &KeyRange) -> Result<(), Fault> {
        self.guard(range.clone());
        Ok(())
    }

    fn guard_writes(&self, _range: &KeyRange) -> Result<(), Fault> {
        Ok(())
    }

    fn commit(&self) -> Operation<()> {
        let (attempt, pause) = (self.clone(), self.store.bench.soon());
        async move {
            pause.await?;
            attempt.land()
        }
        .boxed_local()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        let pause = self.store.bench.soon();
        let is_retryable =
            BTreeSet::from([CONFLICT.code.0, UNKNOWN.code.0]).contains(&fault.code.0);
        self.state.take();
        async move {
            pause.await?;
            is_retryable.then_some(()).ok_or(fault)
        }
        .boxed_local()
    }

    fn reset(&self) -> Result<(), Fault> {
        self.state.take();
        Ok(())
    }
}
