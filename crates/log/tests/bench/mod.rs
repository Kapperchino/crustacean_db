#![allow(dead_code)]

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    ffi::CStr,
    ops::Range,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, tag::Tag, version::Version};
use crustacean_log::{
    commit::{Committer, Moment, Novelty},
    edition::Edition,
    facility::{Facility, Pace},
    generation::{Generation, Settings, SpillType},
    identity::LogId,
    packet::Packet,
    peek::{Caller, Reply},
    queue::Queue,
    shared::{Shared, Tracing, Tuning, Versioning},
    station::{Meter, Milestone, Redirection, Station},
    storage::{Deadline, Storage},
};
use crustacean_runtime::{
    event::{Event, Reporter, Value},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::{Promise, Promised},
    tasks::TaskId,
};
use crustacean_storage::{
    excerpt::Extent,
    location::Location,
    queue::Recovery,
    table::{Limits, Row},
};
use futures::{
    FutureExt, TryFutureExt,
    future::{LocalBoxFuture, ready},
};

pub const ENTRY_BYTES: i64 = 25;
pub const SPILL_THRESHOLD: i64 = 600;
pub const SPILL_INTERVAL: f64 = 0.5;
const POPPED: u8 = 0xEE;
pub const ID: LogId = LogId([7, 9]);

fn done() -> Operation<()> {
    Promised::settled(Ok(())).boxed_local()
}

struct Alarm {
    due: f64,
    promise: Promise<()>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Printed {
    pub reporter: Reporter,
    pub fault: Option<ErrorCode>,
    pub details: Vec<String>,
}

impl From<&Event> for Printed {
    fn from(event: &Event) -> Self {
        let details = event.details.iter().map(|detail| {
            let name = detail.name.to_string_lossy();
            match &detail.value {
                Value::Number(number) => format!("{name}={number}"),
                Value::Real(real) => format!("{name}={real}"),
                Value::Text(text) => format!("{name}={}", String::from_utf8_lossy(text)),
            }
        });
        Self {
            reporter: event.reporter,
            fault: event.fault.map(|fault| fault.code),
            details: details.collect(),
        }
    }
}

#[derive(Clone)]
pub struct Bench {
    setting: Setting,
    clock: Rc<Cell<f64>>,
    alarms: Rc<RefCell<Vec<Alarm>>>,
    pub reports: Rc<RefCell<Vec<Event>>>,
}

impl Bench {
    fn new(setting: Setting) -> Self {
        Self {
            setting,
            clock: Rc::default(),
            alarms: Rc::default(),
            reports: Rc::default(),
        }
    }

    pub fn last(&self, kind: &CStr) -> Option<Printed> {
        let reports = self.reports.borrow();
        reports
            .iter()
            .rfind(|report| report.kind == kind)
            .map(Printed::from)
    }

    pub fn count(&self, kind: &CStr) -> usize {
        let reports = self.reports.borrow();
        reports.iter().filter(|report| report.kind == kind).count()
    }

    pub fn advance(&self, to: f64) {
        self.clock.set(to);
        let due: Vec<Alarm> = self
            .alarms
            .borrow_mut()
            .extract_if(.., |alarm| alarm.due <= to)
            .collect();
        due.into_iter()
            .for_each(|alarm| alarm.promise.settle(Ok(())));
    }
}

impl Host for Bench {
    fn setting(&self) -> Setting {
        self.setting
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::detach(task);
    }

    fn now(&self) -> f64 {
        self.clock.get()
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        match seconds > 0.0 {
            false => done(),
            true => {
                let promise = Promise::default();
                let elapsed = promise.promised();
                let due = self.clock.get() + seconds;
                self.alarms.borrow_mut().push(Alarm { due, promise });
                elapsed.boxed_local()
            }
        }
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
        0.0
    }

    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }

    fn report(&self, event: Event) {
        self.reports.borrow_mut().push(event);
    }
}

#[derive(Default)]
pub struct Gate(RefCell<Option<Promise<()>>>);

impl Gate {
    pub fn shut(&self) {
        self.0.replace(Some(Promise::default()));
    }

    pub fn open(&self) {
        let shut = self.0.take().expect("the gate is shut");
        shut.settle(Ok(()));
    }

    fn pass<T: 'static>(&self, value: T) -> Operation<T> {
        let opened = match self.0.borrow().as_ref() {
            Some(gate) => gate.promised(),
            None => Promised::settled(Ok(())),
        };
        opened.map_ok(|()| value).boxed_local()
    }
}

#[derive(Default)]
pub struct Shelf(pub RefCell<BTreeMap<Bytes, Bytes>>, pub Gate);

impl Storage for Shelf {
    fn set(&self, key: &[u8], value: &[u8]) {
        self.0
            .borrow_mut()
            .insert(Bytes::copy_from_slice(key), Bytes::copy_from_slice(value));
    }

    fn clear(&self, range: &KeyRange) {
        self.0
            .borrow_mut()
            .retain(|key, _| key < range.begin() || key >= range.end());
    }

    fn commit(&self) -> Operation<()> {
        done()
    }

    fn commit_within(&self, _deadline: Deadline) -> Operation<()> {
        done()
    }

    fn read(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        let value = self.0.borrow().get(key).cloned();
        Promised::settled(Ok(value)).boxed_local()
    }

    fn scan(&self, range: &KeyRange, limits: Limits) -> Operation<Vec<Row>> {
        let rows: Vec<Row> = self
            .0
            .borrow()
            .iter()
            .filter(|(key, _)| *key >= range.begin() && *key < range.end())
            .take(limits.rows)
            .map(|(key, value)| Row {
                key: key.clone(),
                value: value.clone(),
            })
            .collect();
        self.1.pass(rows)
    }
}

#[derive(Clone, Copy, Default)]
pub enum Reel {
    #[default]
    Ready,
    Stuck,
}

#[derive(Default)]
pub struct Tape {
    pub reel: Cell<Reel>,
    pub popped: RefCell<Vec<Location>>,
    pub contents: RefCell<Vec<u8>>,
    pub cursor: Cell<usize>,
}

impl Queue for Tape {
    fn initialize(self: Rc<Self>, recover_at: Location) -> Operation<Recovery> {
        let popped = self.popped.borrow().iter().max().copied();
        let start = popped.map_or(recover_at, |popped| popped.max(recover_at));
        self.cursor.set(start.0 as usize);
        match self.reel.get() {
            Reel::Ready => ready(Ok(Recovery::Underway)).boxed_local(),
            Reel::Stuck => Promised::never().boxed_local(),
        }
    }

    fn next_read(&self) -> Location {
        Location(self.cursor.get() as i64)
    }

    fn read_next(self: Rc<Self>, bytes: usize) -> Operation<Vec<u8>> {
        let read: Vec<u8> = self
            .contents
            .borrow()
            .iter()
            .skip(self.cursor.get())
            .take(bytes)
            .copied()
            .collect();
        self.cursor.set(self.cursor.get() + read.len());
        ready(Ok(read)).boxed_local()
    }

    fn next_push(&self) -> Location {
        Location(self.contents.borrow().len() as i64)
    }

    fn append(&self, bytes: &[u8]) -> Location {
        self.contents.borrow_mut().extend_from_slice(bytes);
        self.next_push()
    }

    fn pop(&self, to: Location) {
        self.popped.borrow_mut().push(to);
        self.contents.borrow_mut()[..to.0 as usize].fill(POPPED);
    }

    fn read(self: Rc<Self>, extent: Extent) -> Operation<Bytes> {
        let range = extent.start.0 as usize..extent.end.0 as usize;
        let read = Bytes::copy_from_slice(&self.contents.borrow()[range]);
        ready(Ok(read)).boxed_local()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RouterPop {
    pub version: Version,
    pub known_committed: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Passage {
    pub milestone: Milestone,
    pub version: Version,
}

#[derive(Default)]
pub struct Desk {
    pub adopted: Cell<usize>,
    pub redirection: Cell<Option<Redirection>>,
    pub passages: RefCell<Vec<Passage>>,
    pub meters: RefCell<Vec<Meter>>,
    pub router_pops: RefCell<Vec<RouterPop>>,
}

pub struct Flush {
    flushed: Promise<()>,
    until: usize,
}

pub struct Dock {
    pub flushes: RefCell<VecDeque<Flush>>,
    pub durable: Cell<usize>,
    tape: Rc<Tape>,
}

impl Dock {
    pub fn finish(&self, place: usize) {
        let flush = self.flushes.borrow_mut().remove(place);
        let flush = flush.expect("the flush is under way");
        self.durable.set(self.durable.get().max(flush.until));
        flush.flushed.settle(Ok(()));
    }
}

impl Facility for Dock {
    fn commit_queue(&self) -> Operation<()> {
        let flushed = Promise::default();
        let finished = flushed.promised();
        let until = self.tape.contents.borrow().len();
        self.flushes
            .borrow_mut()
            .push_back(Flush { flushed, until });
        finished.boxed_local()
    }

    fn adopt(&self, work: Operation<()>) {
        TaskId::detach(
            work.map(|finished| finished.expect("adopted work succeeds"))
                .boxed_local(),
        );
    }

    fn pace(&self) -> Pace {
        Pace::Unhurried
    }
}

pub struct DeskStation(Rc<Desk>);

impl Station for DeskStation {
    fn end(&self) {}

    fn count(&self, meter: Meter, _amount: i64) {
        self.0.meters.borrow_mut().push(meter);
    }

    fn reach(&self, milestone: Milestone, version: Version) {
        self.0
            .passages
            .borrow_mut()
            .push(Passage { milestone, version });
    }

    fn measure_blocking(&self, _tag: Tag, _seconds: f64) {}

    fn adopt(&self, work: Operation<()>) {
        self.0.adopted.set(self.0.adopted.get() + 1);
        TaskId::detach(
            work.map(|finished| finished.expect("adopted work succeeds"))
                .boxed_local(),
        );
    }

    fn pop_routers(&self, version: Version, known_committed: Version) {
        self.0.router_pops.borrow_mut().push(RouterPop {
            version,
            known_committed,
        });
    }

    fn is_removed(&self) -> bool {
        false
    }

    fn redirect(&self, _tag: Tag, _to: Version) -> Redirection {
        self.0.redirection.get().unwrap_or(Redirection::Unavailable)
    }
}

pub struct Setup {
    pub spill_type: SpillType,
    pub tags: Vec<Tag>,
    pub block_bytes: i64,
    pub reply_bytes: i64,
    pub hard_limit: i64,
    pub setting: Setting,
    pub empty_peek_interval: f64,
    pub versioning: Versioning,
    pub edition: Edition<Bench>,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            spill_type: SpillType::Reference,
            tags: Vec::new(),
            block_bytes: 200,
            reply_bytes: 60,
            hard_limit: 1 << 30,
            setting: Setting::Simulated,
            empty_peek_interval: -1.0,
            versioning: Versioning::Scalar,
            edition: Edition::default(),
        }
    }
}

pub struct Rig {
    pub era: Rc<Generation<Bench>>,
    pub shelf: Rc<Shelf>,
    pub tape: Rc<Tape>,
    pub desk: Rc<Desk>,
    pub dock: Rc<Dock>,
}

impl Rig {
    pub fn new(setup: Setup) -> Self {
        Self::reopen(setup, Rc::default(), Rc::default())
    }

    pub fn reopen(setup: Setup, shelf: Rc<Shelf>, tape: Rc<Tape>) -> Self {
        let (host, desk) = (Bench::new(setup.setting), Rc::new(Desk::default()));
        let dock = Rc::new(Dock {
            flushes: RefCell::default(),
            durable: Cell::new(tape.contents.borrow().len()),
            tape: tape.clone(),
        });
        let tuning = Tuning {
            entry_bytes: ENTRY_BYTES,
            block_bytes: setup.block_bytes,
            block_overhead_factor: 16.0 / 15.0,
            largest_message: 1 << 20,
            reference_batch_bytes: 100,
            reply_bytes: setup.reply_bytes,
            longest_creation: 10.0,
            pop_batch: 2,
            traced_pop_lag: 0,
            peeked_batches: 3,
            peek_memory: 1 << 20,
            router_reads: 5,
            peek_window: 4,
            logged_peeks: 5,
            peek_delay: 0.0,
            empty_peek_interval: setup.empty_peek_interval,
            blocking_peek_timeout: 1.0,
            session_expiry: 600.0,
            session_logging_delay: 5.0,
            hard_limit: setup.hard_limit,
            longest_backlog: 1000,
            spill_threshold: SPILL_THRESHOLD,
            spill_bytes: 400,
            versions_in_flight: 1000,
            cached_versions: 1000,
            recovery_memory: SPILL_THRESHOLD + 200,
            erratic_recovery_memory: 0.0,
            spill_interval: SPILL_INTERVAL,
            erratic_spill_interval: SPILL_INTERVAL,
            longest_pull: 10.0,
            longest_pop_pause: 300.0,
            pop_tracing: Tracing::On,
            versioning: setup.versioning,
        };
        let shared = Rc::new(Shared {
            edition: setup.edition,
            ..Shared::new(
                host.clone(),
                tuning,
                shelf.clone(),
                tape.clone(),
                dock.clone(),
            )
        });
        let settings = Settings {
            id: ID,
            router_tags: 2,
            state_tags: 2,
            tags: setup.tags.into_iter().collect(),
            spill_type: setup.spill_type,
            protocol: 0x0FDB_00B0_7303_0000,
        };
        let station = Box::new(DeskStation(desk.clone()));
        let era = Rc::new(Generation::new(host, shared, station, settings));
        Self {
            era,
            shelf,
            tape,
            desk,
            dock,
        }
    }

    pub fn succeed(&self, id: LogId) -> Rc<Generation<Bench>> {
        let settings = Settings {
            id,
            ..self.era.settings.clone()
        };
        let station = Box::new(DeskStation(self.desk.clone()));
        let (host, shared) = (self.era.host.clone(), self.era.shared.clone());
        Rc::new(Generation::new(host, shared, station, settings))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub known_committed: Version,
    pub novelty: Novelty,
}

#[derive(Default)]
pub struct Ledger {
    pub moments: RefCell<Vec<Moment>>,
    pub outcome: Cell<Option<Result<Receipt, Fault>>>,
}

pub struct Payer {
    pub ledger: Rc<Ledger>,
    pub messages: Bytes,
}

impl Committer for Payer {
    fn messages(&self) -> Bytes {
        self.messages.clone()
    }

    fn witness(&self, moment: Moment) {
        self.ledger.moments.borrow_mut().push(moment);
    }

    fn answer(self: Box<Self>, known_committed: Version, novelty: Novelty) {
        self.ledger.outcome.set(Some(Ok(Receipt {
            known_committed,
            novelty,
        })));
    }

    fn refuse(self: Box<Self>, fault: Fault) {
        self.ledger.outcome.set(Some(Err(fault)));
    }
}

#[derive(Default)]
pub struct Mailbox(pub RefCell<Vec<Result<Reply, Fault>>>);

pub struct Letter(pub Rc<Mailbox>);

impl Caller for Letter {
    fn answer(self: Box<Self>, reply: Reply) {
        self.0.0.borrow_mut().push(Ok(reply));
    }

    fn refuse(self: Box<Self>, fault: Fault) {
        self.0.0.borrow_mut().push(Err(fault));
    }
}

pub fn frame(tags: &[Tag], body: &[u8]) -> Vec<u8> {
    let count = tags.len() as u16;
    let encoded: Vec<u8> = tags.iter().flat_map(|tag| tag.encoded()).collect();
    let payload = [[0; 4].as_slice(), &count.to_le_bytes(), &encoded, body].concat();
    [&(payload.len() as u32).to_le_bytes(), payload.as_slice()].concat()
}

pub fn packet(frames: &[Vec<u8>]) -> Packet {
    Packet::try_from(Bytes::from(frames.concat())).expect("frames are well formed")
}

pub fn finish(work: impl Future<Output = Result<(), Fault>> + 'static) {
    work.now_or_never()
        .expect("nothing suspends on the bench")
        .expect("the work succeeds");
}
