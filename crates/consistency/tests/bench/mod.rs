#![allow(dead_code)]

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ops::Range,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_consistency::{
    cluster::{
        Assignment, Cluster, Contact, CustomRange, Directory, Duty, Holding, Journal,
        LargeTeamPolicy, Limits, Load, PageSize, Process, ProxyReply, Query, Retrying, Server,
        ServerId, Standing, Transaction, TwinMode, Unused,
    },
    inspection::{Activity, Inspection, Strictness},
    locate::PREFIX,
    measure::{Sample, Selection, SizeBounds, SplitRules},
    page::{Extent, Page, Row},
    record::ScanRecord,
};
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    selector::{Anchor, KeySelector},
    version::Version,
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::{Promise, Promised},
    question::Question,
    tasks::TaskId,
    trigger::Trigger,
};
use futures::{FutureExt, future::LocalBoxFuture};

struct Timer {
    at: f64,
    promise: Promise<()>,
}

pub struct Moment {
    now: Cell<f64>,
    pub uniform: Cell<f64>,
    timers: RefCell<Vec<Timer>>,
    events: RefCell<Vec<Event>>,
}

#[derive(Clone)]
pub struct Clock(pub Rc<Moment>);

impl Default for Clock {
    fn default() -> Self {
        Self(Rc::new(Moment {
            now: Cell::new(0.0),
            uniform: Cell::new(0.9),
            timers: RefCell::default(),
            events: RefCell::default(),
        }))
    }
}

impl Clock {
    pub fn advance(&self, seconds: f64) {
        let end = self.0.now.get() + seconds;
        while let Some(timer) = self.due(end) {
            self.0.now.set(timer.at);
            timer.promise.settle(Ok(()));
        }
        self.0.now.set(end);
    }

    pub fn count(&self, kind: &str) -> usize {
        let events = self.0.events.borrow();
        events
            .iter()
            .filter(|event| event.kind.to_bytes() == kind.as_bytes())
            .count()
    }

    pub fn latest(&self, prefix: &str, count: usize) -> Vec<String> {
        let events = self.0.events.borrow();
        let kinds = events
            .iter()
            .rev()
            .map(|event| event.kind.to_string_lossy());
        let mut latest: Vec<String> = kinds
            .filter(|kind| kind.starts_with(prefix))
            .take(count)
            .map(|kind| kind.into_owned())
            .collect();
        latest.reverse();
        latest
    }

    pub fn errors(&self) -> usize {
        let events = self.0.events.borrow();
        events
            .iter()
            .filter(|event| event.severity == Severity::Error)
            .count()
    }

    fn due(&self, end: f64) -> Option<Timer> {
        let mut timers = self.0.timers.borrow_mut();
        let first = timers
            .iter()
            .enumerate()
            .filter(|(_, timer)| timer.at <= end)
            .min_by(|(_, one), (_, other)| one.at.total_cmp(&other.at))
            .map(|(index, _)| index);
        first.map(|index| timers.remove(index))
    }
}

impl Host for Clock {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::detach(task);
    }

    fn now(&self) -> f64 {
        self.0.now.get()
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        let promise = Promise::default();
        let promised = promise.promised();
        let at = self.now() + seconds;
        self.0.timers.borrow_mut().push(Timer { at, promise });
        promised.boxed_local()
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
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
        self.0.uniform.get()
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

pub const LOST: Fault = Fault::genuine(ErrorCode(1000));
pub const MAYBE_DELIVERED: Fault = Fault::genuine(ErrorCode(1030));

pub fn bytes(text: &str) -> Bytes {
    Bytes::copy_from_slice(text.as_bytes())
}

pub fn row(key: &str, value: &str) -> Row {
    Row {
        key: bytes(key),
        value: bytes(value),
    }
}

pub fn rows(pairs: &[(&str, &str)]) -> Vec<Row> {
    pairs.iter().map(|(key, value)| row(key, value)).collect()
}

pub fn ready<T: 'static>(outcome: Result<T, Fault>) -> Operation<T> {
    async move { outcome }.boxed_local()
}

#[derive(Clone, Debug)]
pub struct Node {
    pub id: u64,
    pub duty: Duty,
    pub standing: Standing,
    pub health: Result<(), Fault>,
    pub overestimate: i64,
    pub rows: BTreeMap<Bytes, Bytes>,
    pub tie: Rc<()>,
}

impl Node {
    pub fn new(id: u64, contents: &[(&str, &str)]) -> Self {
        Self {
            id,
            duty: Duty::Storing,
            standing: Standing {
                process: Process::Running,
                data_center: bytes("here"),
            },
            health: Ok(()),
            overestimate: 0,
            rows: contents
                .iter()
                .map(|(key, value)| (bytes(key), bytes(value)))
                .collect(),
            tie: Rc::default(),
        }
    }

    pub fn failing(self, fault: Fault) -> Self {
        Self {
            health: Err(fault),
            ..self
        }
    }

    pub fn testing(self) -> Self {
        Self {
            duty: Duty::Testing,
            ..self
        }
    }

    pub fn failed_in(self, data_center: &str) -> Self {
        Self {
            standing: Standing {
                process: Process::Failed,
                data_center: bytes(data_center),
            },
            ..self
        }
    }

    fn page(&self, query: &Query) -> Result<Page, Fault> {
        self.health?;
        let begin = match query.begin.anchor {
            Anchor::BeforeKey => query.begin.key.clone(),
            Anchor::AfterKey => successor(&query.begin.key),
        };
        let limit = query.size.rows as usize;
        let mut found: Vec<Row> = self
            .rows
            .range(begin..query.end.clone())
            .take(limit + 1)
            .map(|(key, value)| Row {
                key: key.clone(),
                value: value.clone(),
            })
            .collect();
        let extent = match found.len() > limit {
            true => Extent::Partial,
            false => Extent::Complete,
        };
        found.truncate(limit);
        Ok(Page {
            weight: found.iter().map(weight).sum(),
            rows: found,
            extent,
        })
    }

    fn load(&self, range: &KeyRange) -> Result<Load, Fault> {
        self.health?;
        let held = self.rows.range(range.begin().clone()..range.end().clone());
        let bytes = held.map(|(key, value)| (key.len() + value.len()) as i64);
        Ok(Load {
            bytes: bytes.sum::<i64>() + self.overestimate,
            ..Load::default()
        })
    }
}

fn weight(row: &Row) -> i64 {
    (row.key.len() + row.value.len()) as i64
}

impl Server for Node {
    fn id(&self) -> ServerId {
        ServerId([self.id, self.id])
    }

    fn duty(&self) -> Duty {
        self.duty
    }

    fn standing(&self) -> Standing {
        self.standing.clone()
    }

    fn contact(&self) -> Contact {
        Contact {
            address: bytes("[::1]:1"),
            token: self.id(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Occasion {
    Assignment,
    Gathering,
    Saving,
}

pub struct State {
    pub nodes: RefCell<BTreeMap<u64, Node>>,
    pub twins: RefCell<BTreeMap<u64, u64>>,
    pub shards: RefCell<Vec<Row>>,
    pub customs: RefCell<Vec<CustomRange>>,
    pub holdings: RefCell<Vec<Result<Vec<Holding<Node>>, Fault>>>,
    pub record: RefCell<Option<ScanRecord>>,
    pub records: RefCell<Vec<ScanRecord>>,
    pub unsaved: RefCell<Option<ScanRecord>>,
    pub changed: Trigger,
    pub recovered: RefCell<Vec<Fault>>,
    pub faults: RefCell<Vec<Fault>>,
    pub outages: RefCell<Vec<Fault>>,
    pub unopened: RefCell<Vec<Fault>>,
    pub unwritten: RefCell<Vec<Fault>>,
    pub broken: Cell<bool>,
    pub ties: RefCell<Vec<(Occasion, usize)>>,
    pub queries: RefCell<Vec<Query>>,
    pub limits: Cell<Limits>,
    pub twin_mode: Cell<TwinMode>,
    pub bounds: Cell<SizeBounds>,
    pub points: Cell<usize>,
    pub clock: Clock,
}

#[derive(Clone)]
pub struct Town(pub Rc<State>);

impl Town {
    pub fn new(clock: &Clock, nodes: Vec<Node>, shards: Vec<Row>) -> Self {
        let size = PageSize {
            rows: 2,
            bytes: 1000,
        };
        Self(Rc::new(State {
            nodes: RefCell::new(nodes.into_iter().map(|node| (node.id, node)).collect()),
            twins: RefCell::default(),
            shards: RefCell::new(shards),
            customs: RefCell::default(),
            holdings: RefCell::default(),
            record: RefCell::default(),
            records: RefCell::default(),
            unsaved: RefCell::default(),
            changed: Trigger::default(),
            recovered: RefCell::default(),
            faults: RefCell::default(),
            outages: RefCell::default(),
            unopened: RefCell::default(),
            unwritten: RefCell::default(),
            broken: Cell::default(),
            ties: RefCell::default(),
            queries: RefCell::default(),
            limits: Cell::new(Limits {
                locations: size,
                page: size,
                split: SplitRules {
                    longest_key: 100,
                    unfairness: 1.0,
                },
                split_write_rate: 1,
                large_teams: LargeTeamPolicy::Forbidden,
                usual_interval: 60,
            }),
            twin_mode: Cell::new(TwinMode::Disabled),
            bounds: Cell::new(SizeBounds {
                min: 0,
                max: 1000,
                tolerance: 10,
            }),
            points: Cell::new(3),
            clock: clock.clone(),
        }))
    }

    pub fn store(&self, record: ScanRecord) {
        self.0.record.replace(Some(record.clone()));
        self.0.records.borrow_mut().push(record);
        self.0.changed.fire();
    }

    fn node(&self, id: ServerId) -> Option<Node> {
        self.0.nodes.borrow().get(&id.0[0]).cloned()
    }

    fn count_ties(&self, occasion: Occasion) {
        if let Some(node) = self.0.nodes.borrow().values().next() {
            let held = Rc::strong_count(&node.tie) - 1;
            self.0.ties.borrow_mut().push((occasion, held));
        }
    }

    fn trip(&self) -> Result<(), Fault> {
        next_of(&self.0.faults)
    }
}

fn next_of(faults: &RefCell<Vec<Fault>>) -> Result<(), Fault> {
    faults.borrow_mut().pop().map_or(Ok(()), Err)
}

impl Retrying for Town {
    fn recover(&self, fault: Fault) -> Operation<()> {
        self.0.recovered.borrow_mut().push(fault);
        ready(match fault == LOST || fault.code == ErrorCode(1006) {
            true => Ok(()),
            false => Err(fault),
        })
    }
}

impl Transaction for Town {
    type Server = Node;

    fn read_version(&self) -> Operation<Version> {
        assert!(!self.0.broken.take(), "the town is whole");
        ready(self.trip().map(|()| Version(7)))
    }

    fn database_size(&self) -> Operation<i64> {
        ready(Ok(1000))
    }

    fn assignment(&self, location: &Bytes) -> Operation<Assignment> {
        self.count_ties(Occasion::Assignment);
        let ids = |text: &[u8]| -> Vec<ServerId> {
            text.iter()
                .map(|digit| u64::from(digit - b'0'))
                .map(|id| ServerId([id, id]))
                .collect()
        };
        let mut halves = location.split(|byte| *byte == b'>');
        ready(Ok(Assignment {
            sources: halves.next().map(ids).unwrap_or_default(),
            destinations: halves.next().map(ids).unwrap_or_default(),
        }))
    }

    fn servers(&self, ids: &[ServerId]) -> Operation<Vec<Option<Node>>> {
        self.count_ties(Occasion::Gathering);
        ready(Ok(ids.iter().map(|id| self.node(*id)).collect()))
    }
}

impl Journal for Town {
    fn begin(&self) -> Result<(), Fault> {
        self.0.unsaved.take();
        next_of(&self.0.unopened)
    }

    fn read(&self) -> Operation<Option<ScanRecord>> {
        ready(Ok(self.0.record.borrow().clone()))
    }

    fn write(&self, record: &ScanRecord) -> Result<(), Fault> {
        self.0.unsaved.replace(Some(record.clone()));
        next_of(&self.0.unwritten)
    }

    fn watch(&self) -> Operation<()> {
        self.0.changed.next().boxed_local()
    }

    fn commit(&self) -> Operation<()> {
        self.count_ties(Occasion::Saving);
        let unsaved = self.0.unsaved.take();
        unsaved.into_iter().for_each(|record| self.store(record));
        ready(Ok(()))
    }
}

impl Directory for Town {
    type Server = Node;
    type Proxies = ();

    fn proxies(&self) -> Operation<()> {
        ready(Ok(()))
    }

    fn holdings(
        &self,
        _proxies: &(),
        range: &KeyRange,
        _limit: i32,
    ) -> Operation<Vec<ProxyReply<Node>>> {
        let nodes: Vec<Node> = self.0.nodes.borrow().values().cloned().collect();
        let usual = Holding {
            range: range.clone(),
            servers: nodes,
        };
        let scripted = self.0.holdings.take();
        let replies = match scripted.is_empty() {
            true => vec![Ok(vec![usual])],
            false => scripted,
        };
        ready(Ok(replies
            .into_iter()
            .map(|holdings| ProxyReply {
                proxy: ServerId([9, 9]),
                holdings,
            })
            .collect()))
    }

    fn change(&self) -> Operation<()> {
        Promised::never().boxed_local()
    }
}

impl Cluster for Town {
    type Server = Node;
    type Transaction = Self;
    type Journal = Self;
    type Directory = Self;

    fn limits(&self) -> Limits {
        self.0.limits.get()
    }

    fn epoch_seconds(&self) -> f64 {
        self.0.clock.now()
    }

    fn smoothed(&self, seconds: f64) -> f64 {
        seconds
    }

    fn skip_draws_of(&self, _unused: Unused) {}

    fn twin_mode(&self) -> TwinMode {
        self.0.twin_mode.get()
    }

    fn transaction(&self) -> Self {
        self.clone()
    }

    fn journal(&self) -> Self {
        self.clone()
    }

    fn directory(&self) -> Self {
        self.clone()
    }

    fn storage_servers(&self) -> Operation<usize> {
        let nodes = self.0.nodes.borrow();
        let storing = nodes.values().filter(|node| node.duty == Duty::Storing);
        ready(Ok(storing.count()))
    }

    fn custom_ranges(&self) -> Operation<Vec<CustomRange>> {
        ready(Ok(self.0.customs.borrow().clone()))
    }

    fn twin_of(&self, id: ServerId) -> Option<Node> {
        let twin = self.0.twins.borrow().get(&id.0[0]).copied()?;
        self.node(ServerId([twin, twin]))
    }

    fn pages(&self, servers: &[Node], query: &Query) -> Question<Vec<Result<Page, Fault>>> {
        let located = query.begin.key.starts_with(PREFIX);
        let shards = Node {
            rows: self
                .0
                .shards
                .borrow()
                .iter()
                .map(|row| (prefixed(&row.key), row.value.clone()))
                .collect(),
            ..Node::new(0, &[])
        };
        let outage = self.0.outages.borrow_mut().pop();
        let answer = |server: &Node| match (outage, located) {
            (Some(fault), _) => Err(fault),
            (None, true) => shards.page(query),
            (None, false) => server.page(query),
        };
        let pages = servers.iter().map(answer).collect();
        self.0.queries.borrow_mut().push(query.clone());
        ready(Ok(pages)).into()
    }

    fn loads(&self, servers: &[Node], range: &KeyRange) -> Question<Vec<Result<Load, Fault>>> {
        ready(Ok(servers
            .iter()
            .map(|server| server.load(range))
            .collect()))
        .into()
    }

    fn split_points(&self, _range: &KeyRange, _limit: Load, _estimated: Load) -> Operation<usize> {
        ready(Ok(self.0.points.get()))
    }

    fn size_bounds(&self, _range: &KeyRange, _database_size: f64) -> SizeBounds {
        self.0.bounds.get()
    }

    fn sample(&self, row: &Row) -> Sample {
        Sample {
            size: weight(row),
            probability: 1.0,
            weight: weight(row),
            selection: Selection::Chosen,
        }
    }

    fn shuffled(&self, _seed: i64, count: usize) -> Vec<usize> {
        (0..count).rev().collect()
    }
}

pub fn prefixed(key: &[u8]) -> Bytes {
    [PREFIX, key].concat().into()
}

pub fn from_start(key: &Bytes) -> KeySelector {
    KeySelector::first_at_or_after(key.clone())
}

pub struct Bench {
    pub clock: Clock,
    pub town: Town,
    pub inspection: Inspection<Clock, Town>,
    pub flaws: Rc<Cell<usize>>,
}

impl Bench {
    pub fn new(activity: Activity, nodes: Vec<Node>, shards: Vec<Row>) -> Self {
        let clock = Clock::default();
        let town = Town::new(&clock, nodes, shards);
        let flaws = Rc::new(Cell::new(0));
        let count = flaws.clone();
        Self {
            inspection: Inspection {
                host: clock.clone(),
                cluster: town.clone(),
                activity,
                strictness: Strictness::Errors,
                flaw: Rc::new(move || count.set(count.get() + 1)),
            },
            clock,
            town,
            flaws,
        }
    }
}
