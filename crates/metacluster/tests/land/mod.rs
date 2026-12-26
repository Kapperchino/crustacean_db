#![allow(dead_code)]

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ops::Range,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Isolation, Privilege, Row, Rows, Selection, Transaction};
use crustacean_core::{error::ErrorCode, key::KeyRange, selector::KeySelector, version::Version};
use crustacean_metacluster::{
    cluster::{ClusterEntry, ClusterState, ClusterUsage},
    metadata::{REGISTRATION, cluster_connection, cluster_entry, storable},
    office::{Candour, Deed, Deferred, Link, Office, Side, Standing},
    registration::{Registration, RegistrationEntry},
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Hosted, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_wire::uid::Uid;
use futures::{
    FutureExt,
    future::{LocalBoxFuture, ready},
};

pub const METACLUSTER: Uid = id(7);
pub const EAST: Uid = id(8);

pub const fn id(number: u64) -> Uid {
    Uid {
        first: number,
        second: number,
    }
}

pub fn text(content: &'static str) -> Bytes {
    Bytes::from_static(content.as_bytes())
}

fn done<T: 'static>(outcome: Result<T, Fault>) -> Operation<T> {
    ready(outcome).boxed_local()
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

    pub fn register(&self, registration: Registration) {
        self.put(
            REGISTRATION,
            storable(&RegistrationEntry::from(registration)),
        );
    }
}

#[derive(Clone)]
enum Write {
    Set(Bytes, Bytes),
    Clear(KeyRange),
}

#[derive(Clone)]
pub struct Draft {
    land: Land,
    shelf: Shelf,
    writes: Rc<RefCell<Vec<Write>>>,
}

impl Draft {
    fn write(&self, write: Write) -> Result<(), Fault> {
        self.writes.borrow_mut().push(write);
        Ok(())
    }

    fn finish(&self) -> Operation<()> {
        let refusals = self.land.0.refusals.get();
        self.land.0.refusals.set(refusals.saturating_sub(1));
        let writes = self.writes.take();
        done(match refusals {
            0 => {
                let mut rows = self.shelf.0.borrow_mut();
                writes.into_iter().for_each(|write| match write {
                    Write::Set(key, value) => {
                        rows.insert(key, value);
                    }
                    Write::Clear(range) => rows.retain(|key, _| !range.contains(key)),
                });
                Ok(())
            }
            _ => Err(Fault::genuine(ErrorCode::NOT_COMMITTED)),
        })
    }
}

impl Transaction for Draft {
    fn claim(&self, _privilege: Privilege) -> Result<(), Fault> {
        Ok(())
    }
    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        done(Ok(self.shelf.row(key)))
    }
    fn property(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.get(key)
    }
    fn glance(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.get(key)
    }
    fn scan(&self, range: &KeyRange, rows: usize) -> Operation<Rows> {
        let shelf = self.shelf.0.borrow();
        let found = shelf
            .range(range.begin().clone()..range.end().clone())
            .take(rows)
            .map(|(key, value)| Row {
                key: key.clone(),
                value: value.clone(),
            });
        done(Ok(Rows::Complete(found.collect())))
    }
    fn select(&self, _selection: &Selection) -> Operation<Rows> {
        unreachable!()
    }
    fn resolve(&self, _selector: &KeySelector, _isolation: Isolation) -> Operation<Bytes> {
        unreachable!()
    }
    fn read_version(&self) -> Operation<Version> {
        unreachable!()
    }
    fn watch(&self, _key: &[u8]) -> Operation<()> {
        unreachable!()
    }
    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.write(Write::Set(
            Bytes::copy_from_slice(key),
            Bytes::copy_from_slice(value),
        ))
    }
    fn add(&self, _key: &[u8], _amount: i64) -> Result<(), Fault> {
        unreachable!()
    }
    fn stamp(&self, _key: &[u8], _value: &[u8]) -> Result<(), Fault> {
        unreachable!()
    }
    fn clear(&self, range: &KeyRange) -> Result<(), Fault> {
        self.write(Write::Clear(range.clone()))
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
        unreachable!()
    }
    fn recover(&self, fault: Fault) -> Operation<()> {
        self.writes.take();
        done(match fault.code {
            ErrorCode::NOT_COMMITTED => Ok(()),
            _ => Err(fault),
        })
    }
    fn reset(&self) -> Result<(), Fault> {
        self.writes.take();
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

    fn commit_with(&self, candour: Candour) -> Operation<()> {
        self.land.0.candour.borrow_mut().push(candour);
        self.finish()
    }
}

#[derive(Default)]
struct State {
    management: Shelf,
    data: Shelf,
    standing: RefCell<Standing>,
    refusals: Cell<u32>,
    opened: Cell<u32>,
    mischief: Cell<u32>,
    candour: RefCell<Vec<Candour>>,
}

#[derive(Clone, Default)]
pub struct Fate(Rc<State>);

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
    fn report(&self, _event: Event) {}
}

#[derive(Clone, Default)]
pub struct Land(Rc<State>, Fate);

impl Land {
    pub fn founded() -> Self {
        let state = Rc::new(State::default());
        let land = Self(state.clone(), Fate(state));
        let metacluster = Registration::of_management(text("meta"), METACLUSTER);
        land.management().register(metacluster.clone());
        land.management()
            .put(&cluster_connection(b"east"), text("east:id@1.1.1.1:1"));
        land.store_cluster(EAST, ClusterState::Ready);
        land.data()
            .register(metacluster.into_data_cluster(text("east"), EAST).unwrap());
        land
    }

    pub fn management(&self) -> &Shelf {
        &self.0.management
    }

    pub fn data(&self) -> &Shelf {
        &self.0.data
    }

    pub fn store_cluster(&self, id: Uid, state: ClusterState) {
        let entry = ClusterEntry {
            id,
            capacity: ClusterUsage { tenant_groups: 5 },
            allocated: ClusterUsage { tenant_groups: 1 },
            state: state as i32,
        };
        self.management()
            .put(&cluster_entry(b"east"), storable(&entry));
    }

    pub fn aim(&self, name: &'static str) {
        self.0.standing.borrow_mut().cluster_name = Some(text(name));
    }

    pub fn tolerate(&self, state: ClusterState) {
        self.0.standing.borrow_mut().tolerated.push(state);
    }

    pub fn refuse_commits(&self, count: u32) {
        self.0.refusals.set(count);
    }

    pub fn misbehave(&self, times: u32) {
        self.0.mischief.set(times);
    }

    pub fn opened(&self) -> u32 {
        self.0.opened.get()
    }

    pub fn candour(&self) -> Vec<Candour> {
        self.0.candour.take()
    }
}

impl Office for Land {
    type Transaction = Draft;

    fn begin(&self, side: Side) -> Draft {
        Draft {
            land: self.clone(),
            shelf: match side {
                Side::Management => self.management().clone(),
                Side::Data => self.data().clone(),
            },
            writes: Rc::default(),
        }
    }

    fn standing(&self) -> Result<Standing, Fault> {
        Ok(self.0.standing.borrow().clone())
    }

    fn keep(&self, standing: &Standing) {
        self.0.standing.replace(standing.clone());
    }

    fn open(&self) -> Operation<()> {
        self.0.opened.set(self.0.opened.get() + 1);
        self.0.standing.borrow_mut().link = Link::Open;
        done(Ok(()))
    }
}

impl Hosted for Land {
    type Host = Fate;

    fn host(&self) -> &Fate {
        &self.1
    }
}
