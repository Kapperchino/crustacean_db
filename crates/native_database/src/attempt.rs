use std::{
    cell::{Cell, Ref, RefCell},
    collections::HashMap,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::Dialect;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    mutation::{Mutation, OffsetWidth, Operation as Written, StampTemplate},
    protocol::{Direction, Row},
    selector::{Anchor, KeySelector},
    version::{Version, Versionstamp},
};
use crustacean_native_client::{
    admission::Writer,
    chart::Direction as Heading,
    departure::{Afterlife, Committing, Departure, Watches, commit},
    entrance::{
        Anchor as Side, Answer, Bound, Caller, Claim, Extent, KeyErrand, OwnWrites, RangeErrand,
        Scan, Sizes, Stage, Verdict,
    },
    journey::{Outcome, Trip},
    lifetime::{
        self, Expectation, Reaction, Sighting, Watched as Observed, Written as Overwritten,
    },
    limits::{Amount, Limits as Bounds},
    race::{first, unless_interrupted},
    read_version::{Arrival, arrive},
};
use crustacean_native_network::station::Native;
use crustacean_read_your_writes::{
    change::Change,
    conflicts::{Conflicts, Stretch, Tolerance, read_for_key},
    ledger::{Isolation, Ledger, Outlook, Reading},
    page::{Page, Query, Rest},
    scan::Source,
    selector::KeyLimits,
    written,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
    promise::{Promise, Promised},
    shared::Shared,
    tasks::TaskId,
};
use crustacean_special_keys::draft::Change as Edit;
use crustacean_wire::{domain::Flag, interface::proxy::MutationRecord};
use futures::{
    FutureExt,
    future::{ready, try_join_all},
};

use crate::{
    database::NativeDatabase,
    drafts::Drafts,
    knobs::{API_VERSION, LIMITS, REPLY_BYTES},
    options::{Lock, Options, Reach, SpecialKeys},
    order::{MUTATION_SIZE, Order, RANGE_SIZE},
    special::Sitting,
    submission::Submission,
    transaction::NativeTransaction,
    vantage::Vantage,
    versions::{Answer as Reply, CAUSAL_READ_RISKY},
    watching::Watch,
};

const UNLIMITED: i32 = -1;
const CANCELLED: Fault = Fault::genuine(ErrorCode::TRANSACTION_CANCELLED);
const MISUSED: Fault = Fault::genuine(ErrorCode::USED_DURING_COMMIT);
const NO_MODULE: Fault = Fault::genuine(ErrorCode::SPECIAL_KEYS_NO_MODULE_FOUND);

const SIZES: Sizes = Sizes {
    mutation: MUTATION_SIZE,
    range: RANGE_SIZE,
};

struct Sight {
    key: Bytes,
    read: RefCell<Option<Option<Bytes>>>,
    written: RefCell<Option<Option<Bytes>>>,
    triggered: Promise<()>,
}

#[derive(Default)]
struct Freight {
    options: RefCell<Options>,
    version: RefCell<Option<Shared<Version>>>,
    order: RefCell<Order>,
}

pub struct Attempt {
    database: NativeDatabase,
    dialect: Dialect,
    own_writes: Cell<OwnWrites>,
    snapshots: Cell<i32>,
    freight: Rc<Freight>,
    ledger: Rc<Ledger>,
    committing: Cell<Stage>,
    interruption: Promise<()>,
    reading: RefCell<Vec<Shared<()>>>,
    sights: RefCell<HashMap<Bytes, Vec<Rc<Sight>>>>,
    watches: RefCell<Vec<Watch>>,
    stamp: Promise<Bytes>,
    committed: Cell<Version>,
    conflicts: RefCell<Vec<KeyRange>>,
    drafts: RefCell<Drafts>,
    refusal: RefCell<Option<Bytes>>,
}

#[derive(Clone)]
struct Landing {
    attempt: Rc<Attempt>,
    answer: Promised<Reply>,
    lock: Lock,
    reply: Rc<RefCell<Option<Reply>>>,
}

impl Hosted for Landing {
    type Host = Native;

    fn host(&self) -> &Native {
        self.attempt.database.host()
    }
}

impl Arrival for Landing {
    fn reply(&self) -> Operation<()> {
        let (answer, reply) = (self.answer.clone(), self.reply.clone());
        async move {
            reply.replace(Some(answer.await?));
            Ok(())
        }
        .boxed_local()
    }

    fn note(&self) {}

    fn is_locked_out(&self) -> bool {
        let reply = self.reply.borrow();
        let is_locked = reply.as_ref().is_some_and(|reply| reply.locked == Flag::On);
        is_locked && self.lock == Lock::Respected
    }

    fn count_completed(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn is_throttled(&self) -> bool {
        false
    }

    fn count_throttled(&self) {}

    fn publish(&self) {}
}

#[derive(Clone)]
pub struct Origin(Rc<Attempt>);

impl Origin {
    fn page(&self, query: &Query, direction: Direction) -> Operation<Page> {
        let attempt = self.0.clone();
        let trip = trip(query, direction);
        async move {
            let vantage = attempt.vantage().await?;
            vantage.range(trip).await.map(Page::from)
        }
        .boxed_local()
    }
}

impl Source for Origin {
    fn value(&self, key: &Bytes) -> Operation<Option<Bytes>> {
        let (attempt, key) = (self.0.clone(), key.clone());
        async move { attempt.vantage().await?.value(key).await }.boxed_local()
    }

    fn forward(&self, query: &Query) -> Operation<Page> {
        self.page(query, Direction::Forward)
    }

    fn backward(&self, query: &Query) -> Operation<Page> {
        self.page(query, Direction::Reverse)
    }
}

fn trip(query: &Query, direction: Direction) -> Trip {
    Trip {
        begin: query.begin.clone().into(),
        end: query.end.clone().into(),
        limits: Bounds {
            rows: query.limits.rows.unwrap_or(UNLIMITED),
            least_rows: query.limits.least_rows,
            bytes: query.limits.bytes.unwrap_or(UNLIMITED),
        },
        direction: match direction {
            Direction::Forward => Heading::Forward,
            Direction::Reverse => Heading::Backward,
        },
    }
}

fn outcome(page: &Page) -> Outcome {
    let key = |row: Option<&Row>| row.map(|row| row.key.clone());
    Outcome {
        amount: Amount {
            rows: page.rows.len() as i32,
            bytes: 0,
        },
        first: key(page.rows.first()).unwrap_or_default(),
        last: key(page.rows.last()).unwrap_or_default(),
        more: page.rest == Rest::More,
        from_start: page.extremes.begin,
        to_end: page.extremes.end,
    }
}

fn bound(selector: &KeySelector) -> Bound<'_> {
    Bound {
        key: &selector.key,
        anchor: match selector.anchor {
            Anchor::BeforeKey => Side::Before,
            Anchor::AfterKey => Side::After,
        },
        offset: selector.offset,
    }
}

fn change_of(code: u32, key: &Bytes, operand: &Bytes) -> Result<Change, Fault> {
    let record = MutationRecord {
        kind: code as u8,
        first: key.clone(),
        second: operand.clone(),
    };
    match record.operation().map_err(Fault::genuine)? {
        Written::StampedKey { .. } => Ok(Change::StampedKey(operand.clone())),
        Written::StampedValue { .. } => Ok(Change::StampedValue(operand.clone())),
        Written::Plain(Mutation::Atomic { op, operand, .. }) => Ok(Change::Atomic { op, operand }),
        Written::Plain(_) => Err(Fault::genuine(ErrorCode::INVALID_MUTATION_TYPE)),
    }
}

impl Attempt {
    pub fn begin(database: &NativeDatabase, dialect: Dialect, options: Options) -> Rc<Self> {
        let freight = Freight {
            options: RefCell::new(options),
            ..Freight::default()
        };
        Self::carrying(database, dialect, Rc::new(freight))
    }

    fn carrying(database: &NativeDatabase, dialect: Dialect, freight: Rc<Freight>) -> Rc<Self> {
        Rc::new(Self {
            database: database.clone(),
            own_writes: Cell::new(match dialect {
                Dialect::Native => OwnWrites::Ignored,
                Dialect::ReadsItsWrites => OwnWrites::Shown,
            }),
            dialect,
            snapshots: Cell::new(1),
            freight,
            ledger: Rc::default(),
            committing: Cell::new(Stage::Open),
            interruption: Promise::default(),
            reading: RefCell::default(),
            sights: RefCell::default(),
            watches: RefCell::default(),
            stamp: Promise::default(),
            committed: Cell::new(Version::NONE),
            conflicts: RefCell::default(),
            drafts: RefCell::default(),
            refusal: RefCell::default(),
        })
    }

    pub fn beneath(&self) -> Rc<Self> {
        Self::carrying(&self.database, Dialect::Native, self.freight.clone())
    }

    pub fn database(&self) -> &NativeDatabase {
        &self.database
    }

    pub fn options(&self) -> Options {
        let options = self.freight.options.borrow().clone();
        Options {
            reach: match self.dialect {
                Dialect::Native => Reach::WritesSystem,
                Dialect::ReadsItsWrites => options.reach,
            },
            ..options
        }
    }

    pub fn choose(&self, options: Options) {
        let reach = match self.dialect {
            Dialect::Native => self.freight.options.borrow().reach,
            Dialect::ReadsItsWrites => options.reach,
        };
        self.freight.options.replace(Options { reach, ..options });
    }

    pub fn dialect(&self) -> Dialect {
        self.dialect
    }

    pub fn is_unused(&self) -> bool {
        self.ledger.is_unused() && self.reading.borrow().is_empty()
    }

    pub fn ignore_own_writes(&self) {
        self.own_writes.set(OwnWrites::Ignored);
    }

    pub fn own_writes(&self) -> OwnWrites {
        self.own_writes.get()
    }

    pub fn show_in_snapshots(&self, step: i32) {
        self.snapshots.set(self.snapshots.get() + step);
    }

    pub fn companion(&self) -> NativeTransaction {
        NativeTransaction::begin(&self.database, Dialect::Native)
    }

    pub fn has_version(&self) -> bool {
        self.freight.version.borrow().is_some()
    }

    pub fn start_at(&self, version: Version) {
        let settled = Shared::launch(async move { Ok(version) });
        self.freight.version.replace(Some(settled));
    }

    fn version_with(self: &Rc<Self>, risks: u32) -> Shared<Version> {
        let mut held = self.freight.version.borrow_mut();
        let asked = held.get_or_insert_with(|| {
            let options = self.options();
            let landing = Landing {
                attempt: self.clone(),
                answer: self.database.ask_version(options.terms().with(risks)),
                lock: options.lock,
                reply: Rc::default(),
            };
            Shared::launch(async move {
                arrive(landing.clone()).await?;
                let reply = landing.reply.take();
                reply.map(|reply| reply.version).ok_or(Fault::INTERNAL)
            })
        });
        asked.clone()
    }

    pub fn version(self: &Rc<Self>) -> Shared<Version> {
        self.version_with(0)
    }

    pub fn version_at_risk(self: &Rc<Self>) -> Shared<Version> {
        self.version_with(CAUSAL_READ_RISKY)
    }

    pub fn await_version(self: &Rc<Self>) -> Operation<Version> {
        let (version, interruption) = (self.version(), self.interruption());
        async move { unless_interrupted(version.promised(), interruption).await }.boxed_local()
    }

    fn known_version(&self) -> Version {
        let version = self.freight.version.borrow();
        let known = version
            .as_ref()
            .and_then(|version| version.promised().outcome());
        known.and_then(Result::ok).unwrap_or_default()
    }

    async fn vantage(self: &Rc<Self>) -> Result<Vantage, Fault> {
        let version = self.version().promised().await?;
        let options = self.options();
        self.database.admit_without_tenant(options.addressing)?;
        Ok(Vantage {
            database: self.database.clone(),
            version,
            options: options.read,
            generation: options.generation,
        })
    }

    pub fn interrupt(self: &Rc<Self>, fault: Fault) {
        self.interruption.settle(Err(fault));
        self.freight.version.take();
        self.cancel_watches(CANCELLED);
    }

    pub fn part(self: &Rc<Self>) {
        match self.dialect {
            Dialect::Native => self.cancel_watches(CANCELLED),
            Dialect::ReadsItsWrites => self.interrupt(CANCELLED),
        }
    }

    fn cancel_watches(&self, fault: Fault) {
        let watches = self.watches.take();
        watches.iter().for_each(|watch| watch.abandon(fault));
    }

    pub fn interruption(&self) -> Promised<()> {
        self.interruption.promised()
    }

    pub fn interrupted(&self) -> Option<Fault> {
        let outcome = self.interruption.promised().outcome();
        outcome.and_then(Result::err)
    }

    fn stage(&self) -> Stage {
        match (self.committing.get(), self.interruption.is_settled()) {
            (Stage::Committing, _) => Stage::Committing,
            (_, true) => Stage::Reset,
            (_, false) => Stage::Open,
        }
    }

    fn judge(self: &Rc<Self>, ask: impl FnOnce(&Caller<'_>) -> Verdict) -> Result<Answer, Fault> {
        let options = self.options();
        let caller = Caller {
            stage: self.stage(),
            own_writes: self.own_writes.get(),
            claim: options.next_claim,
            writer: Writer {
                api_version: API_VERSION,
                addressing: options.addressing,
                first_forbidden_key: options.first_forbidden_key(),
                limits: LIMITS,
            },
            end_of_reads: options.end_of_reads(),
            sizes: SIZES,
        };
        self.accepted(ask(&caller).answer)
    }

    fn accepted(self: &Rc<Self>, answer: Answer) -> Result<Answer, Fault> {
        match answer {
            Answer::Refused(code) | Answer::Impossible(code) => Err(Fault::genuine(code)),
            Answer::AlreadyReset => Err(self.interrupted().unwrap_or(CANCELLED)),
            Answer::UsedDuringCommit => {
                self.interrupt(MISUSED);
                Err(MISUSED)
            }
            Answer::SpecialKeys if self.dialect == Dialect::ReadsItsWrites => {
                Ok(Answer::SpecialKeys)
            }
            Answer::SpecialKeys | Answer::Legacy(_) => Err(NO_MODULE),
            answer => Ok(answer),
        }
    }

    fn read<T: Clone + 'static>(
        self: &Rc<Self>,
        work: impl Future<Output = Result<T, Fault>> + 'static,
    ) -> Operation<T> {
        let promise = Promise::default();
        let promised = promise.promised();
        let interruption = self.interruption();
        let task = Shared::launch(async move {
            let outcome = unless_interrupted(work, interruption).await;
            let ended = outcome.as_ref().map(drop).map_err(|fault| *fault);
            promise.settle(outcome);
            ended
        });
        let mut reading = self.reading.borrow_mut();
        reading.retain(|read| read.promised().outcome() != Some(Ok(())));
        reading.push(task.clone());
        async move {
            let _task = task;
            promised.await
        }
        .boxed_local()
    }

    pub fn reads_finished(&self) -> Operation<()> {
        let reading: Vec<Promised<()>> = {
            let reading = self.reading.borrow();
            reading.iter().map(Shared::promised).collect()
        };
        async move { try_join_all(reading).await.map(drop) }.boxed_local()
    }

    fn last_key(&self) -> Bytes {
        Bytes::from_static(self.options().end_of_reads())
    }

    fn merged(self: &Rc<Self>, isolation: Isolation) -> Reading<Origin, Native> {
        let sight = self.freight.options.borrow().sight;
        Reading {
            ledger: self.ledger.clone(),
            source: Origin(self.clone()),
            host: self.database.host().clone(),
            limits: KeyLimits {
                ordinary: LIMITS.key,
                system: LIMITS.system_key,
                last: self.last_key(),
            },
            most_bytes: REPLY_BYTES,
            outlook: match (isolation, self.snapshots.get() > 0) {
                (Isolation::Snapshot, false) => Outlook::Database,
                _ => Outlook::Merged { sight, isolation },
            },
        }
    }

    fn depend(&self, range: Result<KeyRange, Fault>) {
        if let Ok(range) = range.as_ref().map(|range| range.clone())
            && !range.is_empty()
        {
            self.freight.order.borrow_mut().depend(&range);
        }
    }

    pub fn get(self: &Rc<Self>, key: Bytes, isolation: Isolation) -> Operation<Option<Bytes>> {
        match self.judge(|caller| caller.key(KeyErrand::Read, &key)) {
            Err(fault) => ready(Err(fault)).boxed_local(),
            Ok(Answer::Proceed) => self.fetch(key, isolation),
            Ok(Answer::SpecialKeys) => Sitting::of(self).get(key),
            Ok(_) => ready(Ok(None)).boxed_local(),
        }
    }

    fn fetch(self: &Rc<Self>, key: Bytes, isolation: Isolation) -> Operation<Option<Bytes>> {
        match self.own_writes.get() {
            OwnWrites::Shown => self.read(self.merged(isolation).value(key)),
            OwnWrites::Ignored => {
                if isolation == Isolation::Serializable {
                    self.depend(Ok(KeyRange::single(key.clone())));
                }
                let origin = Origin(self.clone());
                self.read(async move { origin.value(&key).await })
            }
        }
    }

    pub fn find(self: &Rc<Self>, selector: KeySelector, isolation: Isolation) -> Operation<Bytes> {
        let judged = self.judge(|caller| caller.key(KeyErrand::Find, &selector.key));
        match (judged, self.own_writes.get()) {
            (Err(fault), _) => ready(Err(fault)).boxed_local(),
            (Ok(_), OwnWrites::Shown) => self.read(self.merged(isolation).key(selector)),
            (Ok(_), OwnWrites::Ignored) => {
                let (attempt, last) = (self.clone(), self.last_key());
                self.read(async move {
                    let vantage = attempt.vantage().await?;
                    let found = vantage.key(selector.clone().into()).await?;
                    if isolation == Isolation::Serializable {
                        attempt.depend(read_for_key(&selector, &found));
                    }
                    Ok(found.min(last))
                })
            }
        }
    }

    pub fn scan(
        self: &Rc<Self>,
        query: Query,
        direction: Direction,
        isolation: Isolation,
    ) -> Operation<Page> {
        let extent = Extent {
            rows: query.limits.rows.unwrap_or(UNLIMITED),
            least_rows: query.limits.least_rows,
            bytes: query.limits.bytes.unwrap_or(UNLIMITED),
        };
        let scan = Scan {
            begin: bound(&query.begin),
            end: bound(&query.end),
            extent,
        };
        match self.judge(|caller| caller.scan(&scan)) {
            Err(fault) => ready(Err(fault)).boxed_local(),
            Ok(Answer::Proceed) => self.travel(query, direction, isolation),
            Ok(Answer::SpecialKeys) => Sitting::of(self).scan(&query, direction),
            Ok(_) => ready(Ok(Page::default())).boxed_local(),
        }
    }

    fn travel(
        self: &Rc<Self>,
        query: Query,
        direction: Direction,
        isolation: Isolation,
    ) -> Operation<Page> {
        match self.own_writes.get() {
            OwnWrites::Shown => self.read(self.merged(isolation).range(query, direction)),
            OwnWrites::Ignored => {
                let attempt = self.clone();
                self.read(async move {
                    let page = Origin(attempt.clone()).page(&query, direction).await?;
                    if isolation == Isolation::Serializable {
                        let shard = trip(&query, direction).conflict(&outcome(&page));
                        let range = KeyRange::new(shard.begin, shard.end);
                        attempt.depend(range.map_err(Fault::genuine));
                    }
                    Ok(page)
                })
            }
        }
    }

    fn take_claim(&self) -> Claim {
        let mut options = self.freight.options.borrow_mut();
        std::mem::replace(&mut options.next_claim, Claim::Conflicting)
    }

    fn alter(&self, key: Bytes, change: Change, claim: Claim) -> Result<(), Fault> {
        match self.own_writes.get() {
            OwnWrites::Shown => {
                let seen = match &change {
                    Change::Set(value) => Overwritten::Known(value.as_deref()),
                    _ => Overwritten::Unknown,
                };
                self.reconsider(&key, seen);
                let claim = match claim {
                    Claim::Conflicting => written::Claim::Conflicting,
                    Claim::Free => written::Claim::Free,
                };
                self.ledger.mutate(key, change, claim).map(drop)
            }
            OwnWrites::Ignored => {
                let mut order = self.freight.order.borrow_mut();
                if claim == Claim::Conflicting {
                    order.claim(&KeyRange::single(key.clone()));
                }
                order.change(key, &change)
            }
        }
    }

    pub fn set(self: &Rc<Self>, key: Bytes, value: Bytes) -> Result<(), Fault> {
        match self.judge(|caller| caller.set(&key, &value)) {
            Ok(Answer::SpecialKeys) => Sitting::of(self).set(key, value),
            judged => {
                let claim = self.take_claim();
                judged?;
                LIMITS
                    .admit(&key, &value, self.options().addressing)
                    .map_err(Fault::genuine)?;
                self.alter(key, Change::Set(Some(value)), claim)
            }
        }
    }

    pub fn atomic(self: &Rc<Self>, code: u32, key: Bytes, operand: Bytes) -> Result<(), Fault> {
        let admitted = Cell::new(None);
        let judged = self.judge(|caller| match caller.change(code, &key, &operand) {
            Ok(change) => {
                admitted.set(Some(change.atomic));
                Answer::Proceed.into()
            }
            Err(answer) => answer.into(),
        });
        let claim = self.take_claim();
        judged?;
        let atomic = admitted.take().ok_or(Fault::INTERNAL)?;
        let change = change_of(atomic.operation as u32, &key, &operand)?;
        match change {
            Change::StampedKey(_) => self.alter_stamped(key, change),
            change => self.alter(key, change, claim),
        }
    }

    fn alter_stamped(&self, key: Bytes, change: Change) -> Result<(), Fault> {
        let floor = self.known_version();
        let template =
            StampTemplate::parse(&key, OffsetWidth::FourBytes).map_err(Fault::genuine)?;
        let possible = template.possible_keys(floor).map_err(Fault::genuine)?;
        let end = possible.end().min(&self.last_key()).clone();
        let possible = KeyRange::new(possible.begin().clone(), end).map_err(Fault::genuine)?;
        if self.own_writes.get() == OwnWrites::Shown {
            let steps = self.ledger.replay(&possible)?;
            self.freight.order.borrow_mut().replay(&steps)?;
            self.ledger.obscure(&possible)?;
        }
        self.alter(template.placeholder(floor), change, Claim::Free)
    }

    pub fn erase(self: &Rc<Self>, key: Bytes) -> Result<(), Fault> {
        let judged = self.judge(|caller| caller.key(KeyErrand::Clear, &key));
        let claim = self.take_claim();
        match judged? {
            Answer::Proceed => match self.own_writes.get() {
                OwnWrites::Shown => self.wipe(&KeyRange::single(key), claim),
                OwnWrites::Ignored => self.alter(key, Change::Set(None), claim),
            },
            Answer::SpecialKeys => Sitting::of(self).erase(key),
            _ => Ok(()),
        }
    }

    pub fn clear(self: &Rc<Self>, range: &KeyRange) -> Result<(), Fault> {
        let judged =
            self.judge(|caller| caller.range(RangeErrand::Clear, range.begin(), range.end()));
        let claim = self.take_claim();
        match judged? {
            Answer::Proceed => self.wipe(range, claim),
            Answer::SpecialKeys => Sitting::of(self).clear(range),
            Answer::ProceedWithin { begin, end } => self.wipe(&clipped(range, begin, end)?, claim),
            _ => Ok(()),
        }
    }

    fn wipe(&self, range: &KeyRange, claim: Claim) -> Result<(), Fault> {
        match self.own_writes.get() {
            OwnWrites::Shown => {
                let seen: Vec<Bytes> = {
                    let sights = self.sights.borrow();
                    let keys = sights.keys().filter(|key| range.contains(key));
                    keys.cloned().collect()
                };
                seen.iter()
                    .for_each(|key| self.reconsider(key, Overwritten::Known(None)));
                let claim = match claim {
                    Claim::Conflicting => written::Claim::Conflicting,
                    Claim::Free => written::Claim::Free,
                };
                self.ledger.clear(range, claim).map(drop)
            }
            OwnWrites::Ignored => {
                let mut order = self.freight.order.borrow_mut();
                if claim == Claim::Conflicting {
                    order.claim(range);
                }
                order.clear(range);
                Ok(())
            }
        }
    }

    pub fn guard(self: &Rc<Self>, range: &KeyRange, errand: RangeErrand) -> Result<(), Fault> {
        let judged = self.judge(|caller| caller.range(errand, range.begin(), range.end()));
        match (judged?, errand, self.own_writes.get()) {
            (Answer::ProceedWithin { begin, end }, RangeErrand::NoteRead, OwnWrites::Shown) => {
                let range = clipped(range, begin, end)?;
                let tolerance = Tolerance::AnyWrites;
                self.ledger.read(&range, tolerance)
            }
            (Answer::ProceedWithin { begin, end }, RangeErrand::NoteRead, OwnWrites::Ignored) => {
                self.depend(clipped(range, begin, end));
                Ok(())
            }
            (Answer::ProceedWithin { begin, end }, _, OwnWrites::Shown) => {
                self.ledger.claim(&clipped(range, begin, end)?).map(drop)
            }
            (Answer::ProceedWithin { begin, end }, _, OwnWrites::Ignored) => {
                self.freight
                    .order
                    .borrow_mut()
                    .claim(&clipped(range, begin, end)?);
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn reconsider(&self, key: &Bytes, value: Overwritten<'_>) {
        let watched = self.sights.borrow_mut().remove(key);
        let kept: Vec<Rc<Sight>> = watched
            .into_iter()
            .flatten()
            .filter(|sight| sight.meets(value) == Reaction::Remember)
            .collect();
        if !kept.is_empty() {
            self.sights.borrow_mut().insert(key.clone(), kept);
        }
    }

    pub fn watch(self: &Rc<Self>, key: Bytes) -> Operation<()> {
        let judged = match self.dialect {
            Dialect::ReadsItsWrites => self.judge(|caller| caller.key(KeyErrand::Watch, &key)),
            Dialect::Native => Ok(Answer::Proceed),
        };
        match (judged, self.dialect) {
            (Err(fault), _) => ready(Err(fault)).boxed_local(),
            (Ok(_), Dialect::Native) => self.post(key, None),
            (Ok(_), Dialect::ReadsItsWrites) => {
                let sight = Rc::new(Sight {
                    key: key.clone(),
                    read: RefCell::default(),
                    written: RefCell::default(),
                    triggered: Promise::default(),
                });
                let mut sights = self.sights.borrow_mut();
                sights.entry(key).or_default().push(sight.clone());
                drop(sights);
                let observation = Observation(Rc::new(Observing {
                    attempt: self.clone(),
                    sight,
                    done: Promise::default(),
                }));
                let done = observation.0.done.promised();
                let reading = Shared::launch(done);
                self.reading.borrow_mut().push(reading);
                let watching = Shared::launch(lifetime::watch(observation));
                async move { watching.promised().await }.boxed_local()
            }
        }
    }

    pub fn post(&self, key: Bytes, value: Option<Bytes>) -> Operation<()> {
        match Watch::new(&self.database, key, value) {
            Err(fault) => ready(Err(fault)).boxed_local(),
            Ok(watch) => {
                self.watches.borrow_mut().push(watch.clone());
                let keeping = Shared::launch(watch.keep());
                async move { keeping.promised().await }.boxed_local()
            }
        }
    }

    pub fn commits(&self) {
        self.committing.set(Stage::Committing);
    }

    pub fn hand_over(&self) -> Result<(), Fault> {
        let everything = KeyRange::new(Bytes::new(), Bytes::from_static(written::END_OF_KEYS));
        let steps = self.ledger.replay(&everything.map_err(Fault::genuine)?)?;
        let mut order = self.freight.order.borrow_mut();
        order.replay(&steps)?;
        let reads = self.ledger.read_ranges();
        reads.iter().for_each(|range| order.depend(range));
        Ok(())
    }

    pub fn commit(self: &Rc<Self>) -> Operation<()> {
        commit(Voyage(self.clone())).boxed_local()
    }

    pub fn note_commit(&self, version: Version) {
        self.committed.set(version);
    }

    pub fn committed(&self) -> Version {
        self.committed.get()
    }

    pub fn note_conflicts(&self, ranges: Vec<KeyRange>) {
        self.conflicts.replace(ranges);
    }

    pub fn conflicts(&self) -> Vec<KeyRange> {
        self.conflicts.borrow().clone()
    }

    pub fn note_stamp(&self, stamp: Versionstamp) {
        let stamp = Bytes::copy_from_slice(&stamp.to_bytes());
        self.stamp.settle(Ok(stamp));
    }

    pub fn stamp(&self) -> Promised<Bytes> {
        self.stamp.promised()
    }

    pub fn special_keys(&self) -> SpecialKeys {
        self.freight.options.borrow().special_keys
    }

    pub fn drafts(&self) -> Ref<'_, Drafts> {
        self.drafts.borrow()
    }

    pub fn draft(&self, range: &KeyRange, change: Option<Edit>) {
        self.drafts.borrow_mut().assign(range, change);
    }

    pub fn refusal(&self) -> Option<Bytes> {
        self.refusal.borrow().clone()
    }

    pub fn keep_refusal(&self, refusal: Bytes) {
        self.refusal.replace(Some(refusal));
    }

    pub fn read_conflicts(&self, range: &KeyRange) -> Vec<Stretch> {
        match self.own_writes.get() {
            OwnWrites::Shown => self.ledger.read_stretches(range),
            OwnWrites::Ignored => listed(self.freight.order.borrow().reads.clone(), range),
        }
    }

    pub fn write_conflicts(&self, range: &KeyRange) -> Result<Vec<Stretch>, Fault> {
        let writes = match self.own_writes.get() {
            OwnWrites::Shown => self.ledger.claimed(range)?,
            OwnWrites::Ignored => self.freight.order.borrow().writes.clone(),
        };
        Ok(listed(writes, range))
    }
}

pub fn listed(ranges: Vec<KeyRange>, within: &KeyRange) -> Vec<Stretch> {
    let conflicts: Conflicts = ranges.into_iter().collect();
    conflicts.stretches(within)
}

fn clipped(range: &KeyRange, begin: usize, end: usize) -> Result<KeyRange, Fault> {
    let (begin, end) = (range.begin().slice(..begin), range.end().slice(..end));
    KeyRange::new(begin, end).map_err(Fault::genuine)
}

impl Sight {
    fn meets(&self, value: Overwritten<'_>) -> Reaction {
        let (read, seen) = (self.read.borrow().clone(), self.written.borrow().clone());
        let expectation = match self.triggered.is_settled() {
            true => Expectation::Triggered,
            false => Expectation::Waiting {
                read: read.as_ref().map(|value| value.as_deref()),
                written: seen.as_ref().map(|value| value.as_deref()),
            },
        };
        let reaction = expectation.reaction(value);
        match (reaction, value) {
            (Reaction::Trigger, _) => self.triggered.settle(Ok(())),
            (Reaction::Remember, Overwritten::Known(value)) => {
                let value = value.map(Bytes::copy_from_slice);
                self.written.replace(Some(value));
            }
            _ => {}
        }
        reaction
    }
}

struct Observing {
    attempt: Rc<Attempt>,
    sight: Rc<Sight>,
    done: Promise<()>,
}

#[derive(Clone)]
struct Observation(Rc<Observing>);

impl Hosted for Observation {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.attempt.database.host()
    }
}

impl Observed for Observation {
    fn read(&self) -> Operation<()> {
        let Observing { attempt, sight, .. } = &*self.0;
        let value = attempt
            .merged(Isolation::Serializable)
            .value(sight.key.clone());
        let sight = sight.clone();
        async move {
            let value = value.await?;
            sight.read.replace(Some(value));
            Ok(())
        }
        .boxed_local()
    }

    fn finish_reading(&self) {
        self.0.done.settle(Ok(()));
    }

    fn interruption(&self) -> Operation<()> {
        self.0.attempt.interruption().boxed_local()
    }

    fn triggered(&self) -> Operation<()> {
        self.0.sight.triggered.promised().boxed_local()
    }

    fn trigger(&self) {
        self.0.sight.triggered.settle(Ok(()));
    }

    fn adopt(&self) -> Sighting {
        let Sight { read, written, .. } = &*self.0.sight;
        let written = written.borrow().clone();
        match written.is_some() && written != *read.borrow() {
            true => Sighting::Overwritten,
            false => Sighting::Expected,
        }
    }

    fn watch(&self) -> Result<Operation<()>, Fault> {
        let Observing { attempt, sight, .. } = &*self.0;
        let value = sight.read.borrow().clone().flatten();
        let watch = Watch::new(&attempt.database, sight.key.clone(), value)?;
        attempt.watches.borrow_mut().push(watch.clone());
        let triggered = sight.triggered.promised();
        Ok(async move {
            let fired = Shared::launch(watch.keep());
            first(triggered, fired.promised()).await
        }
        .boxed_local())
    }
}

#[derive(Clone)]
struct Voyage(Rc<Attempt>);

impl Hosted for Voyage {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.database.host()
    }
}

impl Committing for Voyage {
    fn commit(&self) -> Operation<()> {
        let attempt = &self.0;
        let options = attempt.options();
        let order = attempt.freight.order.borrow().clone();
        match order.departure(options.largest, options.access()) {
            Departure::Empty => {
                attempt.note_commit(Version::NONE);
                let unstamped = Fault::genuine(ErrorCode::NO_COMMIT_VERSION);
                attempt.stamp.settle(Err(unstamped));
                ready(Ok(())).boxed_local()
            }
            Departure::Forbidden => {
                ready(Err(Fault::genuine(ErrorCode::TRANSACTION_READ_ONLY))).boxed_local()
            }
            Departure::TooLarge => {
                ready(Err(Fault::genuine(ErrorCode::TRANSACTION_TOO_LARGE))).boxed_local()
            }
            Departure::Leaving => {
                let admitted = attempt.database.admit_without_tenant(options.addressing);
                let submission = Submission::new(attempt, order);
                async move {
                    admitted?;
                    submission.submit().await
                }
                .boxed_local()
            }
        }
    }

    fn sample(&self) {}

    fn watches(&self) -> Watches {
        match self.0.watches.borrow().is_empty() {
            true => Watches::None,
            false => Watches::Waiting,
        }
    }

    fn set_up_watches(&self) {
        let watches = self.0.watches.take();
        let committed = self.0.committed();
        let version = self.0.version();
        TaskId::spawn(
            async move {
                match committed {
                    Version::NONE => version.promised().await,
                    committed => Ok(committed),
                }
            },
            move |version| match version {
                Ok(version) => watches.iter().for_each(|watch| watch.arm(version)),
                Err(fault) => watches.iter().for_each(|watch| watch.abandon(fault)),
            },
        );
    }

    fn cancel_watches(&self, fault: Fault) {
        self.0.cancel_watches(fault);
    }

    fn spoil_stamp(&self) {
        let spoiled = Fault::genuine(ErrorCode::TRANSACTION_INVALID_VERSION);
        self.0.stamp.settle(Err(spoiled));
    }

    fn afterlife(&self) -> Afterlife {
        Afterlife::Kept
    }

    fn reset(&self) {}
}
