#![allow(dead_code)]

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ops::Range,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Isolation, Privilege, Row, Rows, Selection, Transaction},
    uid::Uid,
    wire::Reader,
};
use crustacean_core::{
    address::{Address, Contact, Ip, Origin},
    error::ErrorCode,
    key::KeyRange,
    protocol::Direction,
    selector::KeySelector,
    version::Version,
};
use crustacean_management::{
    change::{Blueprint, Engine, Migration, Region, Revision, Spread},
    compatibility::Tenancy,
    idempotency::{Estimating, Notary, Stamp},
    mode::{Clerk as Registrar, PREFIX, ProxyLimits, Settings},
    office::{Limits, Office},
    quorum::{Connection, Council, Portrait, Recognition, Reliability, Tolerance},
    ranges::{self, Planner},
    replication::{Layout, Surveyor},
    staff::{Class, Staff, Worker},
    survey::Usual,
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending, ready},
};

const PATIENCE: f64 = 60.0;

#[derive(Default)]
struct State {
    rows: RefCell<BTreeMap<Bytes, Bytes>>,
    refusals: Cell<u32>,
    begun: Cell<u32>,
    ids: Cell<u64>,
    version: Cell<i64>,
    pauses: Cell<u32>,
    messages: RefCell<Vec<String>>,
    events: RefCell<Vec<Event>>,
    forgotten: RefCell<Vec<Bytes>>,
    claims: RefCell<Vec<Privilege>>,
    guarded: RefCell<Vec<KeyRange>>,
    unreliable: Cell<u32>,
    commits: Cell<Commits>,
    recognition: Cell<Option<Recognition>>,
    proposed: RefCell<Vec<Bytes>>,
}

#[derive(Clone, Copy, Default)]
pub enum Commits {
    #[default]
    Answered,
    Silent,
}

#[derive(Clone, Default)]
pub struct Town(Rc<State>);

impl Town {
    pub fn with(rows: &[(&[u8], &[u8])]) -> Self {
        let town = Self::default();
        rows.iter().for_each(|(key, value)| town.put(key, value));
        town.0.version.set(1_000_000);
        town
    }
    pub fn put(&self, key: &[u8], value: &[u8]) {
        let (key, value) = (Bytes::copy_from_slice(key), Bytes::copy_from_slice(value));
        self.0.rows.borrow_mut().insert(key, value);
    }
    pub fn mistrust(&self, last: u32) {
        self.0.unreliable.set(last);
    }
    pub fn recognize(&self, recognition: Recognition) {
        self.0.recognition.set(Some(recognition));
    }
    pub fn refuse_commits(&self, count: u32) {
        self.0.refusals.set(count);
    }
    pub fn row(&self, key: &[u8]) -> Option<Bytes> {
        self.0.rows.borrow().get(key).cloned()
    }
    pub fn keys(&self) -> Vec<String> {
        let rows = self.0.rows.borrow();
        rows.keys()
            .map(|key| key.escape_ascii().to_string())
            .collect()
    }
    pub fn messages(&self) -> Vec<String> {
        self.0.messages.take()
    }
    pub fn silence_commits(&self) {
        self.0.commits.set(Commits::Silent);
    }
    pub fn events(&self) -> Vec<String> {
        let events = self.0.events.take();
        events
            .iter()
            .map(|event| event.kind.to_string_lossy().into_owned())
            .collect()
    }
    pub fn forgotten(&self) -> Vec<Bytes> {
        self.0.forgotten.take()
    }
    pub fn claims(&self) -> Vec<Privilege> {
        self.0.claims.take()
    }
    pub fn guarded(&self) -> Vec<KeyRange> {
        self.0.guarded.take()
    }
    pub fn begun(&self) -> u32 {
        self.0.begun.get()
    }
    pub fn pauses(&self) -> u32 {
        self.0.pauses.get()
    }
}

fn done<T: 'static>(value: Result<T, Fault>) -> Operation<T> {
    ready(value).boxed_local()
}

impl Host for Town {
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
        match seconds < PATIENCE {
            true => {
                self.0.pauses.set(self.0.pauses.get() + 1);
                self.0
                    .rows
                    .borrow_mut()
                    .retain(|key, _| !key.starts_with(b"\xff/serverList/"));
                done(Ok(()))
            }
            false => pending().boxed_local(),
        }
    }
    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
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
        false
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
        self.0.events.borrow_mut().push(event);
    }
}

pub fn address(last: u32, port: u16) -> Address {
    Address {
        flags: 0,
        ip: Ip::Four(0x0102_0300 + last),
        port,
        origin: Origin::Literal,
    }
}

impl Office for Town {
    type Transaction = Draft;

    fn limits(&self) -> Limits {
        Limits {
            rows: 100,
            versions_per_second: 1e6,
        }
    }
    fn unique_id(&self) -> Uid {
        self.0.ids.set(self.0.ids.get() + 1);
        Uid([self.0.ids.get(), 0])
    }
    fn follow(&self, _transaction: &Draft, _id: Uid) {}
    fn announce(&self, message: &str) {
        self.0.messages.borrow_mut().push(message.to_owned());
    }
    fn forget_feed(&self, id: &[u8]) {
        self.0
            .forgotten
            .borrow_mut()
            .push(Bytes::copy_from_slice(id));
    }
    fn contact(&self, listing: &[u8]) -> Result<Contact, Fault> {
        Ok(Contact {
            primary: address(u32::from(listing[0]), 4500),
            secondary: listing.get(1).map(|last| address(u32::from(*last), 4501)),
        })
    }
    fn logs(&self, listing: &[u8]) -> Result<Vec<Address>, Fault> {
        Ok(listing
            .iter()
            .map(|last| address(u32::from(*last), 4500))
            .collect())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Clerk {
    pub last: u8,
    pub class: Class,
}

impl Worker for Clerk {
    fn address(&self) -> Address {
        address(u32::from(self.last), 4500)
    }
    fn process(&self) -> Option<Bytes> {
        Some(vec![b'p', self.last].into())
    }
    fn attribute(&self, name: &[u8]) -> Option<Bytes> {
        match name {
            b"dcid" => Some(vec![b'0' + self.last % 2].into()),
            b"zoneid" => Some(vec![b'a' + self.last / 10].into()),
            _ => None,
        }
    }
    fn class(&self) -> Class {
        self.class
    }
    fn appoint(self, class: Class) -> Self {
        Self { class, ..self }
    }
    fn suits_storage(&self) -> bool {
        self.class.kind != Class::DRAFTED.kind
    }
}

impl Staff for Town {
    type Worker = Clerk;

    fn worker(&self, listing: &[u8]) -> Result<Clerk, Fault> {
        Ok(Clerk {
            last: listing[0],
            class: Class {
                kind: i16::from(listing[1]),
                source: Class::COMMAND_LINE,
            },
        })
    }
}

impl Surveyor for Town {
    fn layout(&self, configuration: &[(Bytes, Bytes)]) -> Result<Layout, Fault> {
        Ok(Layout {
            datacenters: vec![b"a"[..].into(), b"b"[..].into()],
            usable_regions: configuration.len() as i32,
            team_size: 3,
        })
    }
    fn revision(
        &self,
        configuration: &[(Bytes, Bytes)],
        changes: &Settings,
    ) -> Result<Option<Revision>, Fault> {
        let old: Settings = configuration.iter().cloned().collect();
        let new = old.clone().into_iter().chain(changes.clone()).collect();
        let (old, new) = (blueprint(&old), blueprint(&new));
        Ok((new.replicas > 0).then_some(Revision { old, new }))
    }
    fn usual(&self) -> Usual {
        Usual {
            resolvers: 1,
            commit_proxies: 3,
            grv_proxies: 1,
            logs: 3,
        }
    }
    fn attribute(&self, listing: &[u8], name: &[u8]) -> Result<Option<Bytes>, Fault> {
        Ok((name == b"dcid").then(|| vec![b'0' + listing[0] % 2].into()))
    }
    fn restarted_wiggle(&self, stored: &[u8]) -> Result<Bytes, Fault> {
        Ok([b"restarted ", stored].concat().into())
    }
}

impl Registrar for Town {
    fn lock(&self) -> Bytes {
        Uid([7, 7]).to_string().into()
    }
    fn proxy_limits(&self) -> ProxyLimits {
        ProxyLimits {
            usual_grv: 1,
            usual_commit: 3,
            most_grv: 4,
            commit_per_grv: 3,
        }
    }
    fn exclusion(&self, _address: &[u8]) -> Option<Bytes> {
        None
    }
    fn regions(&self, text: &[u8]) -> Result<Bytes, Fault> {
        Ok(Bytes::copy_from_slice(text))
    }
    fn filters_localities(&self, _text: &[u8]) -> bool {
        true
    }
    fn announce(&self, message: &[u8]) {
        Office::announce(self, &String::from_utf8_lossy(message));
    }
    fn report(&self, event: Event) {
        Host::report(self, event);
    }
}

fn setting<'a>(settings: &'a Settings, name: &str) -> &'a str {
    let stored = settings.get(&[PREFIX, name.as_bytes()].concat()[..]);
    stored.map_or("", |stored| std::str::from_utf8(stored).unwrap())
}

fn blueprint(settings: &Settings) -> Blueprint {
    let number = |name: &str| setting(settings, name).parse().unwrap_or(1);
    let regions = setting(settings, "regions").split_terminator(',');
    Blueprint {
        regions: regions
            .map(|region| {
                let (datacenter, priority) = region.split_once(':').unwrap();
                Region {
                    datacenter: Bytes::copy_from_slice(datacenter.as_bytes()),
                    priority: priority.parse().unwrap(),
                    satellite_logs: 0,
                    satellites: Vec::new(),
                }
            })
            .collect(),
        usable_regions: number("usable_regions"),
        replicas: number("storage_replicas"),
        log_spread: match setting(settings, "log_replication_policy").contains("dcid") {
            true => Spread::AcrossDatacenters,
            false => Spread::Local,
        },
        engine: Engine(number("storage_engine")),
        migration: Migration(number("storage_migration_type")),
        wiggle_speed: number("perpetual_storage_wiggle"),
        tenancy: Tenancy::from_code(number("tenant_mode")),
    }
}

impl Database for Town {
    type Transaction = Draft;

    fn begin(&self, _dialect: Dialect) -> Draft {
        self.0.begun.set(self.0.begun.get() + 1);
        Draft {
            town: self.clone(),
            writes: Rc::default(),
        }
    }
    fn discard_unbound(&self, _: Dialect) {}
}

#[derive(Clone)]
enum Write {
    Set(Bytes, Bytes),
    Clear(KeyRange),
}

#[derive(Clone)]
pub struct Draft {
    town: Town,
    writes: Rc<RefCell<Vec<Write>>>,
}

impl Draft {
    fn write(&self, write: Write) -> Result<(), Fault> {
        self.writes.borrow_mut().push(write);
        Ok(())
    }
}

impl Estimating for Draft {
    fn estimated_bytes(&self, range: &KeyRange) -> Operation<i64> {
        let rows = self.town.0.rows.borrow();
        let rows = rows.range(range.begin().clone()..range.end().clone());
        done(Ok(rows
            .map(|(key, value)| (key.len() + value.len()) as i64)
            .sum()))
    }
}

impl Notary for Town {
    fn expired(&self, stored: &[u8]) -> Result<Stamp, Fault> {
        let mut reader = Reader::new(stored);
        let mut number = || reader.array().map(i64::from_le_bytes);
        Ok(Stamp {
            version: Version(number()?),
            time: number()?,
        })
    }
    fn record(&self, expired: Stamp) -> Result<Bytes, Fault> {
        let numbers = [expired.version.0, expired.time];
        Ok(numbers.map(i64::to_le_bytes).concat().into())
    }
}

impl Planner for Town {
    fn settings(&self, stored: &[u8]) -> Result<ranges::Settings, Fault> {
        let mut reader = Reader::new(stored);
        let mut number = || {
            let number = reader.array().map(i64::from_le_bytes)?;
            Ok(i32::try_from(number).ok())
        };
        Ok(ranges::Settings {
            replication: number()?,
            team: number()?,
        })
    }
    fn settings_record(&self, settings: ranges::Settings) -> Result<Bytes, Fault> {
        let numbers = [settings.replication, settings.team];
        let numbers = numbers.map(|number| number.map_or(i64::MAX, i64::from));
        Ok(numbers.map(i64::to_le_bytes).concat().into())
    }
}

impl Transaction for Draft {
    fn claim(&self, privilege: Privilege) -> Result<(), Fault> {
        self.town.0.claims.borrow_mut().push(privilege);
        Ok(())
    }
    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        done(Ok(self.town.row(key)))
    }
    fn property(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.get(key)
    }
    fn glance(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.get(key)
    }
    fn scan(&self, range: &KeyRange, _rows: usize) -> Operation<Rows> {
        let rows = self.town.0.rows.borrow();
        let rows = rows
            .range(range.begin().clone()..range.end().clone())
            .map(|(key, value)| Row {
                key: key.clone(),
                value: value.clone(),
            });
        done(Ok(Rows::Complete(rows.collect())))
    }
    fn select(&self, selection: &Selection) -> Operation<Rows> {
        let rows = self.town.0.rows.borrow();
        let chosen = rows.range(selection.begin.key.clone()..selection.end.key.clone());
        let chosen = chosen.map(|(key, value)| Row {
            key: key.clone(),
            value: value.clone(),
        });
        let most = selection.rows.map_or(usize::MAX, |rows| rows as usize);
        done(Ok(Rows::Limited(match selection.direction {
            Direction::Forward => chosen.take(most).collect(),
            Direction::Reverse => chosen.rev().take(most).collect(),
        })))
    }
    fn resolve(&self, _selector: &KeySelector, _isolation: Isolation) -> Operation<Bytes> {
        unreachable!()
    }
    fn read_version(&self) -> Operation<Version> {
        done(Ok(Version(self.town.0.version.get())))
    }
    fn watch(&self, key: &[u8]) -> Operation<()> {
        let value = match key.starts_with(b"\xff/primary") {
            true => &b"dc"[..],
            false => b"protocol\x03\0\0\0",
        };
        self.town.put(key, value);
        done(Ok(()))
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
    fn stamp(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.set(key, &value[..value.len() - 4])
    }
    fn clear(&self, range: &KeyRange) -> Result<(), Fault> {
        self.write(Write::Clear(range.clone()))
    }
    fn guard_reads(&self, range: &KeyRange) -> Result<(), Fault> {
        self.town.0.guarded.borrow_mut().push(range.clone());
        Ok(())
    }
    fn guard_writes(&self, range: &KeyRange) -> Result<(), Fault> {
        self.guard_reads(range)
    }
    fn commit(&self) -> Operation<()> {
        let refusals = self.town.0.refusals.get();
        self.town.0.refusals.set(refusals.saturating_sub(1));
        self.town.0.version.set(self.town.0.version.get() + 500_000);
        let answer = done(match refusals {
            0 => {
                let mut rows = self.town.0.rows.borrow_mut();
                self.writes
                    .take()
                    .into_iter()
                    .for_each(|write| match write {
                        Write::Set(key, value) => {
                            rows.insert(key, value);
                        }
                        Write::Clear(range) => rows.retain(|key, _| !range.contains(key)),
                    });
                Ok(())
            }
            _ => Err(Fault::genuine(ErrorCode::NOT_COMMITTED)),
        });
        match self.town.0.commits.get() {
            Commits::Answered => answer,
            Commits::Silent => std::future::pending().boxed_local(),
        }
    }
    fn committed_version(&self) -> Version {
        Version(self.town.0.version.get())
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Union {
    pub name: Bytes,
    pub places: Vec<Address>,
}

impl Union {
    pub fn parse(text: &[u8]) -> Self {
        let at = text.iter().position(|byte| *byte == b'@').unwrap();
        Self {
            name: Bytes::copy_from_slice(&text[..at]),
            places: text[at + 1..]
                .iter()
                .map(|last| address(u32::from(*last), 4500))
                .collect(),
        }
    }
}

impl Connection for Union {
    fn text(&self) -> Bytes {
        let places = self.places.iter().map(|place| match place.ip {
            Ip::Four(bits) => bits as u8,
            Ip::Six(_) => 0,
        });
        let name = self.name.iter().copied();
        name.chain([b'@']).chain(places).collect()
    }
    fn name(&self) -> Bytes {
        self.name.clone()
    }
    fn size(&self) -> usize {
        self.places.len()
    }
    fn has_same_places(&self, other: &Self) -> bool {
        self.places == other.places
    }
    fn sorted(mut self) -> Self {
        self.places.sort();
        self
    }
    fn resolve(&self) -> Operation<Vec<Address>> {
        done(Ok(self.places.clone()))
    }
}

impl Council for Town {
    type Connection = Union;

    fn tolerance(&self) -> Tolerance {
        Tolerance {
            retries: 3,
            pause: 2.0,
            acceptable: 1.5,
        }
    }
    fn connection(&self, text: &[u8]) -> Result<Union, Fault> {
        Ok(Union::parse(text))
    }
    fn at(&self, places: &[Address], name: &[u8]) -> Union {
        Union {
            name: Bytes::copy_from_slice(name),
            places: places.to_vec(),
        }
    }
    fn renamed(&self, connection: &Union, name: &[u8]) -> Union {
        self.at(&connection.places, name)
    }
    fn recorded_name(&self, _transaction: &Draft) -> Option<Bytes> {
        Some(Bytes::from_static(b"db"))
    }
    fn portrait(&self, _worker: &Clerk) -> Portrait {
        Portrait {
            class: Bytes::new(),
            locality: Bytes::new(),
        }
    }
    fn reliability(&self, place: &Address) -> Reliability {
        match *place == address(self.0.unreliable.get(), 4500) {
            true => Reliability::Unreliable,
            false => Reliability::Reliable,
        }
    }
    fn poll(&self, connection: &Union) -> Operation<Vec<Recognition>> {
        match self.0.recognition.get() {
            Some(recognition) => done(Ok(vec![recognition; connection.size()])),
            None => pending().boxed_local(),
        }
    }
    fn is_mutable(&self, _connection: &Union) -> Operation<bool> {
        done(Ok(true))
    }
    fn demand_untried(&self, stored: &[u8]) -> Result<(), Fault> {
        let proposed = self.0.proposed.borrow();
        let tried = proposed.iter().rev().skip(1).any(|text| text == stored);
        (!tried).then_some(()).ok_or(Fault::INTERNAL)
    }
    fn remember(&self, connection: &Union) {
        self.0.proposed.borrow_mut().push(connection.text());
    }
    fn forget(&self) {
        self.0.proposed.take();
    }
    fn protect(&self, _coordinators: &[Address]) -> Result<(), Fault> {
        Ok(())
    }
    fn protect_reliable(&self, coordinators: &[Address]) -> Option<usize> {
        let reliable = coordinators
            .iter()
            .filter(|place| self.reliability(place) == Reliability::Reliable);
        Some(reliable.count())
    }
    fn confirm_configuration(&self, _transaction: &Draft) -> Operation<()> {
        done(Ok(()))
    }
}
