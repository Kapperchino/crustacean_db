#![allow(dead_code)]

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ops::Range,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Isolation, Privilege, Row, Rows, Selection, Transaction};
use crustacean_core::{
    error::ErrorCode, key::KeyRange, protocol::Direction, selector::KeySelector, version::Version,
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_tenancy::{
    deed::{Candour, Deed, Deferred},
    kind::REGISTRATION,
    registration::{Registration, RegistrationEntry},
    stored::storable,
};
use crustacean_wire::uid::Uid;
use futures::{
    FutureExt,
    future::{LocalBoxFuture, ready},
};

pub const fn id(number: u64) -> Uid {
    Uid {
        first: number,
        second: number,
    }
}

pub fn text(content: &'static str) -> Bytes {
    Bytes::from_static(content.as_bytes())
}

pub fn done<T: 'static>(outcome: Result<T, Fault>) -> Operation<T> {
    ready(outcome).boxed_local()
}

#[derive(Default)]
struct State {
    refusals: Cell<u32>,
    mischief: Cell<u32>,
    candour: RefCell<Vec<Candour>>,
    version: Cell<i64>,
    events: RefCell<Vec<String>>,
}

#[derive(Clone, Default)]
pub struct Fate(Rc<State>);

impl Fate {
    pub fn refuse_commits(&self, count: u32) {
        self.0.refusals.set(count);
    }

    pub fn misbehave(&self, times: u32) {
        self.0.mischief.set(times);
    }

    pub fn candour(&self) -> Vec<Candour> {
        self.0.candour.take()
    }

    pub fn advance(&self, versions: i64) {
        self.0.version.set(self.0.version.get() + versions);
    }

    pub fn events(&self) -> Vec<String> {
        self.0.events.take()
    }
}

#[derive(Clone, Default)]
pub struct Shelf(Rc<RefCell<BTreeMap<Bytes, Bytes>>>);

impl Shelf {
    pub fn put(&self, key: &[u8], value: Bytes) {
        self.0
            .borrow_mut()
            .insert(Bytes::copy_from_slice(key), value);
    }

    pub fn remove(&self, key: &[u8]) {
        self.0.borrow_mut().remove(key);
    }

    pub fn row(&self, key: &[u8]) -> Option<Bytes> {
        self.0.borrow().get(key).cloned()
    }

    pub fn keys(&self) -> Vec<Bytes> {
        self.0.borrow().keys().cloned().collect()
    }

    pub fn register(&self, registration: Registration) {
        self.put(
            REGISTRATION,
            storable(&RegistrationEntry::from(registration)),
        );
    }

    pub fn draft(&self, fate: &Fate) -> Draft {
        Draft {
            fate: fate.clone(),
            shelf: self.clone(),
            view: Rc::new(RefCell::new(self.0.borrow().clone())),
        }
    }
}

#[derive(Clone)]
pub struct Draft {
    fate: Fate,
    shelf: Shelf,
    view: Rc<RefCell<BTreeMap<Bytes, Bytes>>>,
}

impl Draft {
    fn start_over(&self) {
        self.view.replace(self.shelf.0.borrow().clone());
    }

    fn finish(&self) -> Operation<()> {
        let state = &self.fate.0;
        let refusals = state.refusals.get();
        state.refusals.set(refusals.saturating_sub(1));
        done(match refusals {
            0 => {
                self.shelf.0.replace(self.view.borrow().clone());
                Ok(())
            }
            _ => Err(Fault::genuine(ErrorCode::NOT_COMMITTED)),
        })
    }

    fn rows(&self, range: &KeyRange) -> Vec<Row> {
        let view = self.view.borrow();
        view.range(range.begin().clone()..range.end().clone())
            .map(|(key, value)| Row {
                key: key.clone(),
                value: value.clone(),
            })
            .collect()
    }
}

impl Transaction for Draft {
    fn claim(&self, _privilege: Privilege) -> Result<(), Fault> {
        Ok(())
    }
    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        done(Ok(self.view.borrow().get(key).cloned()))
    }
    fn property(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.get(key)
    }
    fn glance(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.get(key)
    }
    fn scan(&self, range: &KeyRange, rows: usize) -> Operation<Rows> {
        let found = self.rows(range).into_iter().take(rows);
        done(Ok(Rows::Complete(found.collect())))
    }
    fn select(&self, selection: &Selection) -> Operation<Rows> {
        let range = KeyRange::new(selection.begin.key.clone(), selection.end.key.clone());
        let mut found = self.rows(&range.unwrap());
        match selection.direction {
            Direction::Forward => {}
            Direction::Reverse => found.reverse(),
        }
        let rows = selection.rows.map_or(usize::MAX, |rows| rows as usize);
        found.truncate(rows);
        done(Ok(Rows::Complete(found)))
    }
    fn resolve(&self, _selector: &KeySelector, _isolation: Isolation) -> Operation<Bytes> {
        unreachable!()
    }
    fn read_version(&self) -> Operation<Version> {
        done(Ok(Version(self.fate.0.version.get())))
    }
    fn watch(&self, _key: &[u8]) -> Operation<()> {
        unreachable!()
    }
    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.view
            .borrow_mut()
            .insert(Bytes::copy_from_slice(key), Bytes::copy_from_slice(value));
        Ok(())
    }
    fn add(&self, key: &[u8], amount: i64) -> Result<(), Fault> {
        let held = self.view.borrow().get(key).cloned();
        let held = held.map_or(0, |held| i64::from_le_bytes(held[..].try_into().unwrap()));
        self.set(key, &(held + amount).to_le_bytes())
    }
    fn stamp(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.set(key, value)
    }
    fn clear(&self, range: &KeyRange) -> Result<(), Fault> {
        self.view.borrow_mut().retain(|key, _| !range.contains(key));
        Ok(())
    }
    fn guard_reads(&self, _range: &KeyRange) -> Result<(), Fault> {
        Ok(())
    }
    fn guard_writes(&self, _range: &KeyRange) -> Result<(), Fault> {
        Ok(())
    }
    fn commit(&self) -> Operation<()> {
        self.finish()
    }
    fn committed_version(&self) -> Version {
        Version(self.fate.0.version.get())
    }
    fn recover(&self, fault: Fault) -> Operation<()> {
        self.start_over();
        done(match fault.code {
            ErrorCode::NOT_COMMITTED => Ok(()),
            _ => Err(fault),
        })
    }
    fn reset(&self) -> Result<(), Fault> {
        self.start_over();
        Ok(())
    }
    fn renew(&self) -> Result<(), Fault> {
        self.reset()
    }
}

impl Deed for Draft {
    fn defer(&self, key: &[u8]) -> Deferred<Option<Bytes>> {
        let found = self.get(key);
        Box::new(move || found)
    }

    fn erase(&self, key: &[u8]) -> Result<(), Fault> {
        self.view.borrow_mut().remove(key);
        Ok(())
    }

    fn commit_with(&self, candour: Candour) -> Operation<()> {
        self.fate.0.candour.borrow_mut().push(candour);
        self.finish()
    }
}

impl Host for Fate {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        0.0
    }
    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        done(Ok(()))
    }
    fn pause_about(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        done(Ok(()))
    }
    fn hand_over(&self, _priority: Priority) -> Operation<()> {
        done(Ok(()))
    }
    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        let left = self.0.mischief.get();
        self.0.mischief.set(left.saturating_sub(1));
        left > 0
    }
    fn uniform(&self) -> f64 {
        0.5
    }
    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn report(&self, event: Event) {
        let kind = event.kind.to_str().unwrap().to_owned();
        self.0.events.borrow_mut().push(kind);
    }
}
