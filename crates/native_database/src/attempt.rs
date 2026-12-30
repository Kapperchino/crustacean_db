use std::{
    cell::{Cell, Ref, RefCell},
    collections::HashMap,
    iter::repeat_n,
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
    admission::{Addressing, Writer},
    chart::Direction as Heading,
    departure::{Afterlife, Committing, Departure, Watches, commit},
    entrance::{
        Anchor as Side, Answer, Bound, Caller, Claim, Extent, Isolation as Regard, KeyErrand,
        OwnWrites, RangeErrand, Scan, Sizes, Stage, Verdict,
    },
    granules::Extent as Coverage,
    journey::{Opening, Outcome, Trip},
    lifetime::{
        self, Expectation, Reaction, Sighting, Watched as Observed, Written as Overwritten,
    },
    limits::{Amount, Limits as Bounds},
    race::{first, unless_interrupted},
    read_version::{Arrival, arrive},
    throttle::Gate,
};
use crustacean_native_network::station::Native;
use crustacean_read_your_writes::{
    change::Change,
    conflicts::{Bounds as Asked, Conflicts, Stretch, Tolerance, read_for_key},
    ledger::{Isolation, Ledger, Outlook, Reading},
    page::{Page, Query, Rest},
    scan::Source,
    selector::KeyLimits,
    written,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
    promise::{Promise, Promised},
    shared::Shared,
    tasks::TaskId,
};
use crustacean_special_keys::draft::Change as Edit;
use crustacean_wire::{
    domain::Flag,
    interface::{common::SpanContext, proxy::MutationRecord, storage::Mapped},
};
use futures::{
    FutureExt,
    future::{ready, try_join_all},
};

use crate::{
    chronicle::{Chronicle, Happening},
    database::NativeDatabase,
    drafts::Drafts,
    granules::{Haul, Summary, Window, collect, granules, summaries},
    harvest::{MappedPage, Plain, Through, bytes_of, page_of},
    holdings::holders,
    inspection::commit_and_check,
    knobs::CHECKED_COMMITS,
    legacy,
    listing::server_contact,
    message::fresh_span,
    options::{Cache, CommitGuard, Inspection, Lock, Options, Port, Reach, SpecialKeys},
    order::{MUTATION_SIZE, Order, RANGE_SIZE},
    special::Sitting,
    submission::Submission,
    surveying::{estimated_bytes, split_points},
    tenant::{Domain, NativeTenant, domain_of},
    trail::Trail,
    transaction::NativeTransaction,
    vantage::Vantage,
    versions::{Answer as Reply, CAUSAL_READ_RISKY},
    watching::Watch,
};

const UNLIMITED: i32 = -1;
const CANCELLED: Fault = Fault::genuine(ErrorCode::TRANSACTION_CANCELLED);
const THROTTLED: Fault = Fault::genuine(ErrorCode::TAG_THROTTLED);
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

struct Freight {
    options: RefCell<Options>,
    version: RefCell<Option<Shared<Version>>>,
    order: RefCell<Order>,
    cost: Cell<i64>,
    span: RefCell<SpanContext>,
    held_back: Cell<f64>,
    chronicle: Rc<Chronicle>,
}

const FEWEST_READS: usize = 64;

#[derive(Default)]
struct Reads {
    started: Vec<Shared<()>>,
    unfinished: usize,
}

impl Reads {
    fn note(&mut self, read: Shared<()>) {
        if self.started.len() > self.unfinished.max(FEWEST_READS) * 2 {
            let is_unfinished = |read: &Shared<()>| read.promised().outcome() != Some(Ok(()));
            self.started.retain(is_unfinished);
            self.unfinished = self.started.len();
        }
        self.started.push(read);
    }
}

pub struct Attempt {
    database: NativeDatabase,
    tenant: Option<NativeTenant>,
    dialect: Dialect,
    own_writes: Cell<OwnWrites>,
    snapshots: Cell<i32>,
    freight: Rc<Freight>,
    ledger: Rc<Ledger>,
    committing: Cell<Stage>,
    interruption: Promise<()>,
    reading: RefCell<Reads>,
    sights: RefCell<HashMap<Bytes, Vec<Rc<Sight>>>>,
    watches: RefCell<Vec<Watch>>,
    stamp: Promise<Bytes>,
    committed: Cell<Version>,
    conflicts: RefCell<Vec<KeyRange>>,
    size: Cell<i64>,
    drafts: RefCell<Drafts>,
    refusal: RefCell<Option<Bytes>>,
}

#[derive(Clone)]
struct Landing {
    attempt: Rc<Attempt>,
    answer: Promised<Reply>,
    began: f64,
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

    fn note(&self) {
        let reply = self.reply.borrow();
        let seconds = reply.iter().map(|reply| reply.tag_throttled_duration);
        let held_back = &self.attempt.freight.held_back;
        held_back.set(held_back.get() + seconds.sum::<f64>());
        let (began, urgency) = (self.began, self.attempt.options().urgency);
        reply.iter().for_each(|reply| {
            let happening = Happening::Version {
                latency: self.now() - began,
                urgency,
                version: reply.version,
            };
            let database = &self.attempt.database;
            database.memory().learn(reply, began, self.now());
            self.attempt.chronicle().record(database, began, happening);
        });
    }

    fn is_locked_out(&self) -> bool {
        let reply = self.reply.borrow();
        let is_locked = reply.as_ref().is_some_and(|reply| reply.locked == Flag::On);
        is_locked && self.lock == Lock::Respected
    }

    fn count_completed(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn is_throttled(&self) -> bool {
        let options = self.attempt.options();
        let restraint = self.attempt.database.restraint();
        let gate = restraint.after_reply(options.urgency, &options.tag_names(), self.now());
        gate == Gate::Throttled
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
            let page = vantage.range(Plain, trip).await?.page();
            let bytes = page.rows.iter().map(|row| row.key.len() + row.value.len());
            attempt.count_read(bytes.sum());
            Ok(page)
        }
        .boxed_local()
    }
}

impl Source for Origin {
    fn value(&self, key: &Bytes) -> Operation<Option<Bytes>> {
        let (attempt, key) = (self.0.clone(), key.clone());
        async move {
            let bytes = key.len();
            let value = attempt.vantage().await?.value(key).await?;
            attempt.count_read(bytes + value.as_ref().map_or(0, Bytes::len));
            Ok(value)
        }
        .boxed_local()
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

fn within(page: Page, direction: Direction, last: &Bytes) -> Page {
    let is_beyond = page.rows.last().is_some_and(|row| row.key >= *last);
    match (direction, is_beyond) {
        (Direction::Forward, true) => {
            let rows = page.rows.iter().filter(|row| row.key < *last);
            Page {
                rows: rows.cloned().collect::<Vec<_>>().into(),
                ..Page::default()
            }
        }
        _ => page,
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

fn scan(query: &Query) -> Scan<'_> {
    Scan {
        begin: bound(&query.begin),
        end: bound(&query.end),
        extent: Extent {
            rows: query.limits.rows.unwrap_or(UNLIMITED),
            least_rows: query.limits.least_rows,
            bytes: query.limits.bytes.unwrap_or(UNLIMITED),
        },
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

fn padded(part: Bytes, padding: usize) -> Bytes {
    match padding {
        0 => part,
        zeros => part.iter().copied().chain(repeat_n(0, zeros)).collect(),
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
    pub fn begin(
        database: &NativeDatabase,
        dialect: Dialect,
        tenant: Option<NativeTenant>,
        options: Options,
    ) -> Rc<Self> {
        let name = tenant.as_ref().map(|tenant| tenant.name().clone());
        let sample = database.statistics().sample(database);
        let freight = Freight {
            chronicle: Rc::new(Chronicle::new(name, sample)),
            options: RefCell::new(options),
            version: RefCell::default(),
            order: RefCell::new(Order::within(database.tuning().limits)),
            cost: Cell::default(),
            span: RefCell::new(fresh_span()),
            held_back: Cell::default(),
        };
        Self::carrying(database, dialect, tenant, Rc::new(freight))
    }

    fn carrying(
        database: &NativeDatabase,
        dialect: Dialect,
        tenant: Option<NativeTenant>,
        freight: Rc<Freight>,
    ) -> Rc<Self> {
        Rc::new(Self {
            database: database.clone(),
            tenant,
            own_writes: Cell::new(match dialect {
                Dialect::Native => OwnWrites::Ignored,
                Dialect::ReadsItsWrites => OwnWrites::Shown,
            }),
            dialect,
            snapshots: Cell::new(database.conduct().snapshots()),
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
            size: Cell::default(),
            drafts: RefCell::default(),
            refusal: RefCell::default(),
        })
    }

    pub fn span(&self) -> SpanContext {
        self.freight.span.borrow().clone()
    }

    pub fn trace_as(&self, span: SpanContext) {
        self.freight.span.replace(span);
    }

    pub fn chronicle(&self) -> &Chronicle {
        &self.freight.chronicle
    }

    pub fn sent_at(&self, version: Version) -> Rc<Self> {
        let settled = Shared::launch(async move { Ok(version) });
        let freight = Freight {
            options: RefCell::new(self.freight.options.borrow().clone()),
            version: RefCell::new(Some(settled)),
            order: RefCell::new(self.freight.order.borrow().clone()),
            cost: Cell::default(),
            span: RefCell::new(self.span()),
            held_back: Cell::default(),
            chronicle: Rc::new(Chronicle::new(None, None)),
        };
        let (database, tenant) = (&self.database, self.tenant.clone());
        Self::carrying(database, Dialect::Native, tenant, Rc::new(freight))
    }

    pub fn beneath(&self) -> Rc<Self> {
        let (tenant, freight) = (self.tenant.clone(), self.freight.clone());
        Self::carrying(&self.database, Dialect::Native, tenant, freight)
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
        self.ledger.is_unused() && self.reading.borrow().started.is_empty()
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
            let (tags, now) = (options.tag_names(), self.database.host().now());
            let restraint = self.database.restraint();
            let tuning = self.database.tuning();
            let is_lucky = self.database.host().uniform() <= tuning.cache_chance;
            let remembered = match (options.cache, is_lucky) {
                (Cache::Preferred, _) | (Cache::Unused, true) => {
                    let memory = self.database.memory();
                    memory.recall(&self.database, options.urgency)
                }
                (Cache::Unused, false) | (Cache::Refused, _) => None,
            };
            let gate = remembered.map_or_else(
                || Err(restraint.before_request(options.urgency, &tags, now)),
                Ok,
            );
            match gate {
                Ok(version) => Shared::launch(ready(Ok(version))),
                Err(Gate::Throttled) => Shared::launch(ready(Err(THROTTLED))),
                Err(Gate::Open) => {
                    let terms = options.terms().with(risks);
                    let landing = Landing {
                        attempt: self.clone(),
                        answer: self.database.ask_version(
                            terms,
                            tags.clone(),
                            Trail::from(&options.read),
                        ),
                        began: now,
                        lock: options.lock,
                        reply: Rc::default(),
                    };
                    Shared::launch(async move {
                        arrive(landing.clone()).await?;
                        let reply = landing.reply.take();
                        reply.map(|reply| reply.version).ok_or(Fault::INTERNAL)
                    })
                }
            }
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

    pub fn known_version(&self) -> Version {
        let version = self.freight.version.borrow();
        let known = version
            .as_ref()
            .and_then(|version| version.promised().outcome());
        known.and_then(Result::ok).unwrap_or_default()
    }

    pub fn tenant(&self) -> Option<&NativeTenant> {
        self.tenant.as_ref()
    }

    pub async fn domain(&self) -> Result<Domain, Fault> {
        let addressing = self.options().addressing;
        self.database.admit(self.tenant.as_ref(), addressing)?;
        match addressing {
            Addressing::Raw => Ok(Domain::Cluster),
            Addressing::Plain => {
                let domain = domain_of(self.tenant.as_ref()).await?;
                Ok(domain.authorized(self.options().token))
            }
        }
    }

    async fn vantage(self: &Rc<Self>) -> Result<Vantage, Fault> {
        let version = self.version().promised().await?;
        let domain = self.domain().await?;
        self.database.validate(version)?;
        let options = self.options();
        Ok(Vantage {
            database: self.database.clone(),
            version,
            tags: options.packed_read_tags(),
            options: options.read,
            generation: options.generation,
            domain,
            span: self.span(),
            chronicle: self.freight.chronicle.clone(),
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
                api_version: self.database.api_version(),
                addressing: options.addressing,
                first_forbidden_key: options.first_forbidden_key(),
                limits: self.database.tuning().limits,
            },
            end_of_reads: options.end_of_reads(),
            sizes: SIZES,
        };
        let Verdict { answer, weight } = ask(&caller);
        let accepted = self.accepted(answer)?;
        self.size.set(self.size.get() + weight);
        Ok(accepted)
    }

    fn call<T: Clone + 'static>(
        self: &Rc<Self>,
        judged: Result<Answer, Fault>,
        work: impl Future<Output = Result<T, Fault>> + 'static,
    ) -> Operation<T> {
        match judged {
            Err(fault) => ready(Err(fault)).boxed_local(),
            Ok(_) => self.read(work),
        }
    }

    pub fn addresses(self: &Rc<Self>, key: Bytes) -> Operation<Vec<String>> {
        let (attempt, port) = (self.clone(), self.options().port);
        let work = async move {
            let version = attempt.version().promised().await?;
            let key = attempt.domain().await?.key(&key);
            let holders = holders(attempt.database.clone(), key, version).await?;
            let address = |server| match (server_contact(server).primary, port) {
                (address, Port::Included) => address.to_string(),
                (address, Port::Omitted) => address.ip.to_string(),
            };
            Ok(holders.iter().map(address).collect())
        };
        self.call(self.judge(|caller| caller.call()), work)
    }

    pub fn estimated_bytes(self: &Rc<Self>, range: &KeyRange) -> Operation<i64> {
        let (attempt, range) = (self.clone(), range.clone());
        let work = async move {
            let domain = attempt.domain().await?;
            estimated_bytes(attempt.database.clone(), range, domain).await
        };
        self.call(self.judge(|caller| caller.call()), work)
    }

    pub fn split_points(
        self: &Rc<Self>,
        range: &KeyRange,
        chunk_size: i64,
    ) -> Operation<Vec<Bytes>> {
        let (begin, end) = (range.begin(), range.end());
        let judged = self.judge(|caller| caller.range(RangeErrand::Survey, begin, end));
        let (attempt, range) = (self.clone(), range.clone());
        let work = async move {
            let domain = attempt.domain().await?;
            split_points(attempt.database.clone(), range, chunk_size, domain).await
        };
        self.call(judged, work)
    }

    fn judge_range(
        self: &Rc<Self>,
        errand: RangeErrand,
        range: &KeyRange,
    ) -> Result<Answer, Fault> {
        self.judge(|caller| caller.range(errand, range.begin(), range.end()))
    }

    pub fn granule_ranges(
        self: &Rc<Self>,
        range: &KeyRange,
        limit: i32,
    ) -> Operation<Vec<KeyRange>> {
        let judged = self.judge_range(RangeErrand::Survey, range);
        self.call(judged, granules(self.clone(), range.clone(), limit))
    }

    pub fn granule_summaries(
        self: &Rc<Self>,
        range: &KeyRange,
        version: Option<Version>,
        limit: i32,
    ) -> Operation<Vec<Summary>> {
        let judged = self.judge_range(RangeErrand::Survey, range);
        let limit = limit.max(0) as usize;
        self.call(
            judged,
            summaries(self.clone(), range.clone(), version, limit),
        )
    }

    pub fn granule_files(self: &Rc<Self>, range: &KeyRange, window: Window) -> Operation<Haul> {
        let judged = self.judge_range(RangeErrand::ReadGranules, range);
        let files = collect(self.clone(), range.clone(), window, Coverage::Everything);
        self.call(judged, files)
    }

    pub fn set_version(&self, version: Version) -> Result<(), Fault> {
        match (self.has_version(), version > Version(0)) {
            (true, _) => Err(Fault::genuine(ErrorCode::READ_VERSION_ALREADY_SET)),
            (false, false) => Err(Fault::genuine(ErrorCode::VERSION_INVALID)),
            (false, true) => {
                self.start_at(version);
                Ok(())
            }
        }
    }

    pub fn held_back(&self) -> f64 {
        self.freight.held_back.get()
    }

    pub fn cost(&self) -> i64 {
        self.freight.cost.get()
    }

    fn count_read(&self, bytes: usize) {
        let cost = self.database.tuning().tariff.read(bytes as u64) as i64;
        self.freight.cost.set(self.freight.cost.get() + cost);
    }

    fn count_write(&self, bytes: usize) {
        let cost = self.database.tuning().tariff.write(bytes as u64) as i64;
        self.freight.cost.set(self.freight.cost.get() + cost);
    }

    pub fn size(&self) -> i64 {
        let read = self.ledger.take_read_size() as i64;
        self.size.set(self.size.get() + read);
        self.size.get()
    }

    fn accepted(self: &Rc<Self>, answer: Answer) -> Result<Answer, Fault> {
        match answer {
            Answer::Refused(code) | Answer::Impossible(code) => Err(Fault::genuine(code)),
            Answer::AlreadyReset => Err(self.interrupted().unwrap_or(CANCELLED)),
            Answer::UsedDuringCommit => {
                if self.freight.options.borrow().guard == CommitGuard::Strict {
                    self.interrupt(MISUSED);
                }
                Err(MISUSED)
            }
            answer @ (Answer::SpecialKeys | Answer::Legacy(_))
                if self.dialect == Dialect::ReadsItsWrites =>
            {
                Ok(answer)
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
        let work = work.boxed_local();
        let task = Shared::launch(async move {
            let outcome = unless_interrupted(work, interruption).await;
            let ended = outcome.as_ref().map(drop).map_err(|fault| *fault);
            promise.settle(outcome);
            ended
        });
        self.reading.borrow_mut().note(task.clone());
        async move {
            let _task = task;
            promised.await
        }
        .boxed_local()
    }

    pub fn reads_finished(&self) -> Operation<()> {
        let reading: Vec<Promised<()>> = {
            let reading = self.reading.borrow();
            reading.started.iter().map(Shared::promised).collect()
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
                ordinary: self.database.tuning().limits.key,
                system: self.database.tuning().limits.system_key,
                last: self.last_key(),
            },
            most_bytes: self.database.tuning().reply_bytes,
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
            Ok(Answer::Legacy(key)) => legacy::value(self.database.clone(), key).boxed_local(),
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
        let scan = scan(&query);
        match self.judge(|caller| caller.scan(&scan)) {
            Err(fault) => ready(Err(fault)).boxed_local(),
            Ok(Answer::Proceed) => self.travel(query.normalized(), direction, isolation),
            Ok(Answer::SpecialKeys) => Sitting::of(self).scan(&query, direction),
            Ok(Answer::Legacy(_)) => legacy::workers(self.database.clone()).boxed_local(),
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
                    let query = attempt.bounded(query, direction, isolation).await?;
                    let page = Origin(attempt.clone()).page(&query, direction).await?;
                    if isolation == Isolation::Serializable {
                        let shard = trip(&query, direction).conflict(&outcome(&page));
                        let range = KeyRange::new(shard.begin, shard.end);
                        attempt.depend(range.map_err(Fault::genuine));
                    }
                    Ok(within(page, direction, &attempt.last_key()))
                })
            }
        }
    }

    async fn bounded(
        self: &Rc<Self>,
        query: Query,
        direction: Direction,
        isolation: Isolation,
    ) -> Result<Query, Fault> {
        match (direction, query.end.offset) {
            (Direction::Reverse, 2..) => {
                let end = query.end;
                let found = self.vantage().await?.key(end.clone().into()).await?;
                if isolation == Isolation::Serializable {
                    self.depend(read_for_key(&end, &found));
                }
                let end = KeySelector::first_at_or_after(found.min(self.last_key()));
                Ok(Query { end, ..query })
            }
            _ => Ok(query),
        }
    }

    pub fn scan_mapped(
        self: &Rc<Self>,
        query: Query,
        mapper: Bytes,
        direction: Direction,
        isolation: Isolation,
    ) -> Operation<MappedPage> {
        let scan = scan(&query);
        let isolation = match isolation {
            Isolation::Snapshot => Regard::Snapshot,
            Isolation::Serializable => Regard::Serializable,
        };
        match self.judge(|caller| caller.scan_mapped(&scan, isolation)) {
            Err(fault) => ready(Err(fault)).boxed_local(),
            Ok(Answer::Proceed) => {
                let (attempt, harvest) = (self.clone(), Through { mapper });
                let query = query.normalized();
                self.read(async move {
                    let isolation = Isolation::Snapshot;
                    let bounded = attempt.bounded(query.clone(), direction, isolation).await?;
                    let vantage = attempt.vantage().await?;
                    let page = vantage.range(harvest, trip(&bounded, direction)).await?;
                    attempt.count_read(page.sheaves.iter().map(bytes_of).sum());
                    attempt.note_mapped(&query, direction, &page)?;
                    Ok(page)
                })
            }
            Ok(_) => ready(Ok(MappedPage::starting(Opening::Inside))).boxed_local(),
        }
    }

    fn note_mapped(
        &self,
        query: &Query,
        direction: Direction,
        page: &MappedPage,
    ) -> Result<(), Fault> {
        let last = self.last_key();
        let note = |begin: &KeySelector, end: &KeySelector, page: &Page, direction| {
            let last = &last;
            let bounds = Asked { begin, end, last };
            let range = bounds.read(page, direction)?;
            self.ledger.read(&range, Tolerance::NoWrites)
        };
        note(&query.begin, &query.end, &page.page(), direction)?;
        page.sheaves
            .iter()
            .try_for_each(|sheaf| match &sheaf.mapped {
                Mapped::Value(value) => self.ledger.read_key(&value.key, Tolerance::NoWrites),
                Mapped::Range(range) => {
                    let found = page_of(&range.result);
                    note(&range.begin, &range.end, &found, Direction::Forward)
                }
            })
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
            Ok(Answer::Legacy(key)) => {
                let seconds = self.options().patience;
                legacy::command(&self.database, key, &value, seconds)
            }
            judged => {
                let claim = self.take_claim();
                judged?;
                self.database
                    .tuning()
                    .limits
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
        let (key, operand) = (
            padded(key, atomic.key_padding),
            padded(operand, atomic.operand_padding),
        );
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
                self.reading.borrow_mut().note(reading);
                let watching = Shared::launch(lifetime::watch(observation));
                async move { watching.promised().await }.boxed_local()
            }
        }
    }

    pub fn post(&self, key: Bytes, value: Option<Bytes>) -> Operation<()> {
        match Watch::new(&self.database, self.tenant.clone(), key, value) {
            Err(fault) => ready(Err(fault)).boxed_local(),
            Ok(watch) => {
                self.watches.borrow_mut().push(watch.clone());
                let keeping = Shared::launch(watch.keep());
                async move { keeping.promised().await }.boxed_local()
            }
        }
    }

    pub fn admits_commit(self: &Rc<Self>) -> Result<(), Fault> {
        self.judge(|caller| caller.call()).map(drop)
    }

    pub fn commits(&self) {
        self.committing.set(Stage::Committing);
    }

    pub fn hand_over(&self) -> Result<(), Fault> {
        let everything = KeyRange::new(Bytes::new(), Bytes::from_static(written::END_OF_KEYS));
        let steps = self.ledger.replay(&everything.map_err(Fault::genuine)?)?;
        let mut order = self.freight.order.borrow_mut();
        order.replay(&steps)?;
        let written = order.mutations.iter();
        written.for_each(|record| self.count_write(record.first.len() + record.second.len()));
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
        let watch = Watch::new(
            &attempt.database,
            attempt.tenant.clone(),
            sight.key.clone(),
            value,
        )?;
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
                let is_checked =
                    options.inspection == Inspection::Sampled && self.uniform() < CHECKED_COMMITS;
                match is_checked {
                    true => commit_and_check(attempt, order.depending_on_its_writes()),
                    false => Submission::new(attempt, order).submit().boxed_local(),
                }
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
