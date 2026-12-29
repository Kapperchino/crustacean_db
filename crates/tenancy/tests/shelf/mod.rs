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
    future::{LocalBoxFuture, pending, ready},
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
    doubts: Cell<u32>,
    mischief: Cell<u32>,
    candour: RefCell<Vec<Candour>>,
    version: Cell<i64>,
    events: RefCell<Vec<String>>,
    pauses: RefCell<Vec<f64>>,
}

#[derive(Clone, Default)]
pub struct Fate(Rc<State>);

impl Fate {
    pub fn refuse_commits(&self, count: u32) {
        self.0.refusals.set(count);
    }

    pub fn doubt_commits(&self, count: u32) {
        self.0.doubts.set(count);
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

    pub fn pauses(&self) -> Vec<f64> {
        self.0.pauses.take()
    }

    pub fn events(&self) -> Vec<String> {
        self.0.events.take()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Voice {
    #[default]
    Answering,
    Silent,
}

impl Voice {
    fn say<T: 'static>(self, answer: Operation<T>) -> Operation<T> {
        match self {
            Self::Answering => answer,
            Self::Silent => pending().boxed_local(),
        }
    }
}

#[derive(Clone, Default)]
pub struct Shelf {
    rows: Rc<RefCell<BTreeMap<Bytes, Bytes>>>,
    voice: Rc<Cell<Voice>>,
}

impl Shelf {
    pub fn silence(&self) {
        self.voice.set(Voice::Silent);
    }

    pub fn put(&self, key: &[u8], value: Bytes) {
        self.rows
            .borrow_mut()
            .insert(Bytes::copy_from_slice(key), value);
    }

    pub fn remove(&self, key: &[u8]) {
        self.rows.borrow_mut().remove(key);
    }

    pub fn row(&self, key: &[u8]) -> Option<Bytes> {
        self.rows.borrow().get(key).cloned()
    }

    pub fn keys(&self) -> Vec<Bytes> {
        self.rows.borrow().keys().cloned().collect()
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
            view: Rc::new(RefCell::new(self.rows.borrow().clone())),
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
        self.view.replace(self.shelf.rows.borrow().clone());
    }

    fn finish(&self) -> Operation<()> {
        let state = &self.fate.0;
        let (refusals, doubts) = (state.refusals.get(), state.doubts.get());
        match (self.shelf.voice.get(), refusals) {
            (Voice::Silent, _) => pending().boxed_local(),
            (Voice::Answering, 0) => {
                self.shelf.rows.replace(self.view.borrow().clone());
                state.doubts.set(doubts.saturating_sub(1));
                done(match doubts {
                    0 => Ok(()),
                    _ => Err(Fault::genuine(ErrorCode::COMMIT_UNKNOWN_RESULT)),
                })
            }
            (Voice::Answering, _) => {
                state.refusals.set(refusals - 1);
                done(Err(Fault::genuine(ErrorCode::NOT_COMMITTED)))
            }
        }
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
        let found = self.view.borrow().get(key).cloned();
        self.shelf.voice.get().say(done(Ok(found)))
    }
    fn property(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.get(key)
    }
    fn glance(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.get(key)
    }
    fn scan(&self, range: &KeyRange, rows: usize) -> Operation<Rows> {
        let mut found = self.rows(range);
        let is_limited = found.len() >= rows;
        found.truncate(rows);
        let found = match is_limited {
            true => Rows::Limited(found),
            false => Rows::Complete(found),
        };
        self.shelf.voice.get().say(done(Ok(found)))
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
        pending().boxed_local()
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
            ErrorCode::NOT_COMMITTED | ErrorCode::COMMIT_UNKNOWN_RESULT => Ok(()),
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
    fn span(&self, begin: Bytes, end: Bytes) -> Result<KeyRange, Fault> {
        KeyRange::new(begin, end).map_err(|code| {
            self.fate.report(Event::info(c"InvertedRange"));
            Fault::genuine(code)
        })
    }

    fn defer(&self, key: &[u8]) -> Deferred<Option<Bytes>> {
        let found = self.get(key);
        Box::new(move || found)
    }

    fn defer_rows(&self, range: &KeyRange, rows: usize) -> Deferred<Rows> {
        let found = self.scan(range, rows);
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
    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        self.0.pauses.borrow_mut().push(seconds);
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
