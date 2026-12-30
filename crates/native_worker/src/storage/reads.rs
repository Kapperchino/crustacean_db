use std::{
    cell::{Cell, RefCell},
    ffi::CStr,
    ops::Deref,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    mapper::Shape,
    protocol::{Continuation, Row},
    selector::KeySelector,
    tuple::printable,
    version::Version,
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_storage::table::{Extent, Limits as PageLimits, Order, Scan};
use crustacean_storage_server::{
    clock::{Clock, Pace as ClockPace, Place, Wanted},
    gather::Limits,
    mapped::serve_mapped,
    pace::Verdict,
    replies::Audience,
    scan::{Allowance, Gap, Run},
    serve::{Selected, serve_key, serve_range, serve_stream, serve_value},
    tenant_span::tenants_within,
    visit::{
        Bill, Enforcement, Epoch, Found, KeyRequest, MappedRequest, Mapping, RangeRequest, Reached,
        Request, Sampling, StreamRequest, Subject, Tray, Tuning, Untupled, ValueRequest, Visit,
        Whereabouts,
    },
    window::Window,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::{ReadOptions, Rows, TenantInfo},
        storage::{
            GetKeyReply, GetKeyRequest, GetKeyValuesReply, GetKeyValuesRequest,
            GetMappedKeyValuesReply, GetMappedKeyValuesRequest, GetValueReply, GetValueRequest,
            KeyValuesStreamRequest,
        },
    },
    reply::{Balanced, Request as Wired},
};
use futures::FutureExt;

use super::{
    ledger::{Count, Latency},
    mapped::{Assembly, Entrance, Sources},
    server::{Access, Server},
    tenants::{Tenants, tenant_key},
    turnstile::{Entry, Lane},
};

const INDEX_SHARE: f64 = 0.2;
const PARALLEL_LOOKUPS: usize = 10;
const LOW_PRIORITY_LAG: i64 = 200_000_000;
const LOW_PRIORITY_QUEUE: i64 = 77_500_000_000;
const TUNING: Tuning = Tuning {
    sampling: Sampling::Off,
    search_bytes: 500_000,
    least_search_bytes: 1_000,
    page_bytes: 80_000,
};
pub type Reply<Q> = Box<dyn FnOnce(<Q as Wired>::Reply)>;

pub struct Question<Q: Wired> {
    pub request: Q,
    pub reply: Reply<Q>,
}

pub trait Answer {
    fn takes(&self, code: ErrorCode) -> bool {
        Audience::from(code) == Audience::Client
    }

    fn refuse(&self, code: ErrorCode, penalty: f64);
}

pub trait Priced: Balanced {
    fn priced(self, penalty: f64) -> Self;
}

type Giving<R> = Box<dyn FnOnce(R)>;

pub struct Once<R>(RefCell<Option<Giving<R>>>);

impl<R: Priced> Once<R> {
    pub fn new(reply: Giving<R>) -> Self {
        Self(RefCell::new(Some(reply)))
    }

    pub fn give(&self, reply: R, penalty: f64) {
        let waiting = self.0.borrow_mut().take();
        if let Some(waiting) = waiting {
            waiting(reply.priced(penalty));
        }
    }
}

impl<R: Priced> Answer for Once<R> {
    fn refuse(&self, code: ErrorCode, penalty: f64) {
        self.give(R::failed(code), penalty);
    }
}

pub struct Page {
    pub rows: Vec<Row>,
    pub version: Version,
    pub more: Continuation,
}

pub trait Outlet {
    fn ready(&self) -> Operation<()>;
    fn send(&self, page: Page) -> Result<(), Fault>;
    fn end(&self, code: ErrorCode);
}

impl Answer for Rc<dyn Outlet> {
    fn takes(&self, code: ErrorCode) -> bool {
        code == ErrorCode::OPERATION_OBSOLETE || Audience::from(code) == Audience::Client
    }

    fn refuse(&self, code: ErrorCode, _: f64) {
        match code {
            ErrorCode::OPERATION_OBSOLETE => {}
            code => self.end(code),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Terms {
    tenant: Option<i64>,
    options: Option<ReadOptions>,
    version: Version,
    tags: Option<Bytes>,
}

fn terms(
    tenant: &TenantInfo,
    options: &Option<ReadOptions>,
    version: Version,
    tags: &Option<Bytes>,
) -> Terms {
    Terms {
        tags: tags.clone(),
        tenant: (tenant.id >= 0).then_some(tenant.id),
        options: options.clone(),
        version,
    }
}

pub trait Asking: 'static {
    const COUNT: Count;
    const LATENCY: Option<Latency>;
    const FINISHED: Option<Count> = None;
    type Answer: Answer;

    fn terms(&self) -> Terms;

    fn admits(_: &Self::Answer, _: &Terms, _: &Tenants, _: &KeyRange) -> bool {
        true
    }
}

impl Priced for GetValueReply {
    fn priced(self, penalty: f64) -> Self {
        Self { penalty, ..self }
    }
}

impl Asking for GetValueRequest {
    const COUNT: Count = Count::GetValueQueries;
    const LATENCY: Option<Latency> = Some(Latency::Value);
    type Answer = Once<GetValueReply>;

    fn terms(&self) -> Terms {
        terms(&self.tenant, &self.options, self.version, &self.tags)
    }
}

impl Priced for GetKeyReply {
    fn priced(self, penalty: f64) -> Self {
        Self { penalty, ..self }
    }
}

impl Asking for GetKeyRequest {
    const COUNT: Count = Count::GetKeyQueries;
    const LATENCY: Option<Latency> = Some(Latency::Key);
    type Answer = Once<GetKeyReply>;

    fn terms(&self) -> Terms {
        terms(&self.tenant, &self.options, self.version, &self.tags)
    }
}

impl Priced for GetKeyValuesReply {
    fn priced(self, penalty: f64) -> Self {
        Self { penalty, ..self }
    }
}

impl Asking for GetKeyValuesRequest {
    const COUNT: Count = Count::GetRangeQueries;
    const LATENCY: Option<Latency> = Some(Latency::Range);
    type Answer = Once<GetKeyValuesReply>;

    fn terms(&self) -> Terms {
        terms(&self.tenant, &self.options, self.version, &self.tags)
    }
}

impl Asking for KeyValuesStreamRequest {
    const COUNT: Count = Count::GetRangeStreamQueries;
    const LATENCY: Option<Latency> = None;
    type Answer = Rc<dyn Outlet>;

    fn terms(&self) -> Terms {
        terms(&self.tenant, &self.options, self.version, &self.tags)
    }
}

impl Priced for GetMappedKeyValuesReply {
    fn priced(self, penalty: f64) -> Self {
        Self { penalty, ..self }
    }
}

impl Asking for GetMappedKeyValuesRequest {
    const COUNT: Count = Count::GetMappedRangeQueries;
    const LATENCY: Option<Latency> = Some(Latency::MappedRange);
    const FINISHED: Option<Count> = Some(Count::FinishedGetMappedRangeQueries);
    type Answer = Rc<Assembly>;

    fn terms(&self) -> Terms {
        terms(&self.tenant, &self.options, self.version, &self.tags)
    }

    fn admits(answer: &Self::Answer, terms: &Terms, tenants: &Tenants, ends: &KeyRange) -> bool {
        let is_within = || {
            let ids = tenants_within(ends);
            ids.is_some_and(|ids| tenants.any_within(ids, terms.version))
        };
        terms.tenant.is_some() || (answer.entrance() == Entrance::Everyone && !is_within())
    }
}

pub struct Visitor<H: Host, Q: Asking> {
    server: Rc<Server<H>>,
    terms: Terms,
    answer: Q::Answer,
    asked_at: f64,
    left_queue_at: Cell<f64>,
    reading_since: Cell<f64>,
}

impl<H: Host, Q: Asking> Visitor<H, Q> {
    fn new(server: &Rc<Server<H>>, request: &Q, answer: Q::Answer) -> Self {
        Self {
            asked_at: server.state.host.timer(),
            server: server.clone(),
            terms: request.terms(),
            answer,
            left_queue_at: Cell::default(),
            reading_since: Cell::default(),
        }
    }

    fn count(&self, count: Count) {
        self.server.state.vault.ledger.count(count);
    }

    fn took(&self, latency: Latency, since: f64) {
        let seconds = self.host().timer() - since;
        self.server.state.vault.ledger.took(latency, seconds);
    }

    fn fail(&self, code: ErrorCode) {
        if code == ErrorCode::WRONG_SHARD_SERVER {
            self.count(Count::WrongShardServer);
        }
        self.answer.refuse(code, self.server.penalty());
    }
}

impl<H: Host, Q: Asking> Clock for Visitor<H, Q> {
    type Host = H;
    type Span = ();

    fn host(&self) -> &H {
        self.server.host()
    }

    fn server(&self) -> [u64; 2] {
        self.server.server()
    }

    fn newest(&self) -> Version {
        self.server.newest()
    }

    fn oldest(&self) -> Version {
        self.server.oldest()
    }

    fn pace(&self) -> ClockPace {
        self.server.pace()
    }

    fn patience(&self) -> f64 {
        self.server.patience()
    }

    fn reaching(&self, version: Version) -> Operation<()> {
        self.server.reaching(version)
    }

    fn span(&self, _: Place, _: Option<&()>) {}
}

#[derive(Default)]
pub struct Platter {
    rows: Vec<Row>,
    hidden_prefix: usize,
    version: Version,
    more: Option<Extent>,
}

impl Platter {
    fn add(&mut self, key: &Bytes, value: &Bytes) {
        self.rows.push(Row {
            key: key.slice(self.hidden_prefix..),
            value: value.clone(),
        });
    }

    pub fn every(&self) -> &[Row] {
        &self.rows
    }

    pub fn version(&self) -> Version {
        self.version
    }

    fn page(self) -> Page {
        Page {
            rows: self.rows,
            version: self.version,
            more: match self.more {
                Some(Extent::Limited) => Continuation::More,
                Some(Extent::Exhausted) | None => Continuation::Exhausted,
            },
        }
    }

    fn reply(self) -> GetKeyValuesReply {
        let Page {
            rows,
            version,
            more,
        } = self.page();
        GetKeyValuesReply {
            penalty: 1.0,
            error: None,
            rows: Rows(rows),
            version,
            more,
            cached: Flag::Off,
        }
    }
}

impl Tray for Platter {
    type Row = Row;
    type Rows = Scan;

    fn rows(&self) -> &[Row] {
        &self.rows
    }

    fn keep(&mut self, _: &Scan) {}

    fn receive(&mut self, stored: &Scan, run: Run) {
        match run {
            Run::Stored(places) => stored.rows[places]
                .iter()
                .for_each(|row| self.add(&row.key, &row.value)),
            Run::Recent(row) => self.add(&row.key, &row.value),
        }
    }

    fn close(&mut self, version: Version, extent: Extent) {
        self.version = version;
        self.more = Some(extent);
    }
}

impl<H: Host, Q: Asking> Visit for Visitor<H, Q> {
    type Permit = Entry;
    type Value = Bytes;
    type Tray = Platter;

    fn tuning(&self) -> Tuning {
        TUNING
    }

    fn window(&self) -> impl Deref<Target = Window> {
        self.server.state.vault.memory.window()
    }

    fn may_shrink_search(&self) -> bool {
        false
    }

    fn stored_value(&self, key: &Bytes) -> Operation<Option<Bytes>> {
        self.count(Count::KvGets);
        self.server.state.vault.engine().read(key)
    }

    fn loaded(&self, bytes: i64) {
        let ledger = &self.server.state.vault.ledger;
        ledger.add(Count::KvGetBytes, bytes);
    }

    fn stored_rows(&self, gap: &Gap, order: Order, allowance: Allowance) -> Operation<Scan> {
        self.count(Count::KvScans);
        let limits = PageLimits {
            rows: allowance.rows,
            bytes: allowance.bytes,
        };
        let engine = self.server.state.vault.engine();
        match KeyRange::new(gap.begin.clone(), gap.end.clone()) {
            Ok(range) => engine.page(&range, limits, order),
            Err(code) => futures::future::ready(Err(Fault::genuine(code))).boxed_local(),
        }
    }

    fn scanned(&self, stored: &Scan, _: Allowance) -> i64 {
        let rows = stored.rows.iter();
        let bytes = rows
            .map(|row| row.key.len() + row.value.len())
            .sum::<usize>() as i64;
        let ledger = &self.server.state.vault.ledger;
        ledger.add(Count::KvScanBytes, bytes);
        bytes
    }

    fn gathered(&self, _: &KeyRange, _: i64, _: usize) {}

    fn tray(&self, _: &KeyRange, hidden_prefix: usize) -> Platter {
        Platter {
            hidden_prefix,
            ..Platter::default()
        }
    }

    fn sample_read(&self, _: &Bytes, _: i64) {}
}

impl<H: Host, Q: Asking> Request for Visitor<H, Q> {
    fn wanted(&self) -> Wanted {
        Wanted {
            committed: None,
            read: self.terms.version,
        }
    }

    fn tenant(&self) -> Option<Bytes> {
        let tenant = self.terms.tenant?;
        Some(Bytes::copy_from_slice(&tenant_key(tenant)))
    }

    fn enter(&self, subject: Subject) {
        let ledger = &self.server.state.vault.ledger;
        self.count(Q::COUNT);
        self.count(Count::QueryQueue);
        match (subject, Q::COUNT) {
            (Subject::User, _) | (_, Count::GetMappedRangeQueries) => {}
            (Subject::System, Count::GetRangeQueries) => {
                self.count(Count::SystemKeyQueries);
                self.count(Count::GetRangeSystemKeyQueries);
            }
            (Subject::System, _) => self.count(Count::SystemKeyQueries),
        }
        let asked = ledger.total(Count::QueryQueue) - ledger.total(Count::FinishedQueries);
        let most = &self.server.serving.most_queued;
        most.set(most.get().max(asked));
    }

    fn turn(&self) -> Operation<()> {
        let state = &self.server.state;
        let versions = &state.versions;
        let lag = versions.current.get().0 - versions.durable.get().0;
        let is_strained =
            lag > LOW_PRIORITY_LAG || state.vault.memory.queued() > LOW_PRIORITY_QUEUE;
        let priority = match is_strained {
            true => {
                self.count(Count::LowPriorityQueries);
                Priority::LOW_PRIORITY_READ
            }
            false => Priority::DEFAULT_ENDPOINT,
        };
        state.host.pause(0.0, priority)
    }

    fn permit(&self) -> Operation<Entry> {
        let options = self.terms.options.as_ref();
        let lane = options.map_or(Lane::Normal, |options| Lane::from(options.kind));
        self.server.serving.turnstile.enter(lane)
    }

    fn mark(&self, _: &'static CStr) {}

    fn left_queue(&self) {
        self.took(Latency::QueueWait, self.asked_at);
        self.left_queue_at.set(self.host().timer());
    }

    fn got_version(&self) {
        self.took(Latency::VersionWait, self.left_queue_at.get());
    }

    fn admit_tenant(&self, version: Version) -> Result<(), Fault> {
        let options = self.terms.options.as_ref();
        let is_aware = options.is_some_and(|options| options.lock_aware == Flag::On);
        let access = match is_aware {
            true => Access::DespiteLocks,
            false => Access::Usual,
        };
        self.server.admit_tenant(self.terms.tenant, version, access)
    }

    fn admit_ends(&self, [begin, end]: [&Bytes; 2]) -> Result<(), Fault> {
        let ends = KeyRange::covering(begin.clone(), [end.clone()]);
        let tenants = &self.server.state.tenants;
        match Q::admits(&self.answer, &self.terms, tenants, &ends) {
            true => Ok(()),
            false => Err(Fault::genuine(ErrorCode::TENANT_NAME_REQUIRED)),
        }
    }

    fn epoch(&self) -> Epoch {
        Epoch(self.server.state.ground.changes())
    }

    fn serves(&self, key: &Bytes) -> bool {
        let lot = self.server.state.ground.at(key);
        lot.is_some_and(|lot| lot.shard.is_readable())
    }

    fn served_around(&self, selector: &KeySelector) -> Result<KeyRange, Fault> {
        self.server.state.ground.served_around(selector)
    }

    fn key_stayed(&self, Epoch(since): Epoch, key: &Bytes) -> Result<(), Fault> {
        self.stayed(&KeyRange::single(key.clone()), since)
    }

    fn range_stayed(&self, Epoch(since): Epoch, range: &KeyRange) -> Result<(), Fault> {
        self.stayed(range, since)
    }

    fn refuse(&self, fault: Fault) -> Result<(), Fault> {
        match self.answer.takes(fault.code) {
            true => {
                self.fail(fault.code);
                Ok(())
            }
            false => Err(fault),
        }
    }

    fn tally(&self, rows: usize, bytes: i64) {
        let ledger = &self.server.state.vault.ledger;
        ledger.add(Count::BytesQueried, bytes);
        ledger.add(Count::RowsQueried, rows as i64);
        if rows == 0 {
            self.count(Count::EmptyQueries);
        }
    }

    fn charge(&self, bytes: i64) {
        self.server.tagging.charge(self.terms.tags.as_ref(), bytes);
    }

    fn leave(&self, bill: Bill) {
        Q::FINISHED.into_iter().for_each(|count| self.count(count));
        self.count(Count::FinishedQueries);
        Q::LATENCY.into_iter().for_each(|latency| {
            self.took(Latency::Read, self.asked_at);
            self.took(latency, self.asked_at);
            let seconds = self.host().timer() - self.asked_at;
            self.server.banding.add(self.host().now(), seconds, bill);
        });
    }
}

impl<H: Host, Q: Asking> Visitor<H, Q> {
    fn stayed(&self, range: &KeyRange, since: u64) -> Result<(), Fault> {
        match self.server.state.ground.has_kept(range, since) {
            true => Ok(()),
            false => Err(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER)),
        }
    }
}

impl<H: Host> ValueRequest for Visitor<H, GetValueRequest> {
    fn answer(&self, _: &Bytes, found: Found<Bytes>) {
        let reply = GetValueReply::found(match found {
            Found::Nothing => None,
            Found::Recent(value) | Found::Stored(value) => Some(value),
        });
        self.answer.give(reply, self.server.penalty());
    }
}

impl<H: Host> KeyRequest for Visitor<H, GetKeyRequest> {
    fn answer(&self, _: &Bytes, reached: Reached) {
        let reply = GetKeyReply::found(KeySelector {
            key: reached.key,
            anchor: reached.anchor,
            offset: reached.offset,
        });
        self.answer.give(reply, self.server.penalty());
    }
}

impl<H: Host> RangeRequest for Visitor<H, GetKeyValuesRequest> {
    fn started_reading(&self) {
        self.reading_since.set(self.host().timer());
    }

    fn finished_reading(&self) {
        self.took(Latency::StoredRange, self.reading_since.get());
    }

    fn answer(&self, tray: Platter) {
        self.answer.give(tray.reply(), self.server.penalty());
    }

    fn answer_empty(&self, version: Version) {
        let nothing = Platter {
            version,
            ..Platter::default()
        };
        self.answer.give(nothing.reply(), self.server.penalty());
    }
}

impl<H: Host> MappedRequest for Visitor<H, GetMappedKeyValuesRequest> {
    fn mapping(&self) -> Mapping {
        Mapping {
            index_share: INDEX_SHARE,
            parallel: PARALLEL_LOOKUPS,
            enforcement: Enforcement::PerBatch,
        }
    }

    fn mapper(&self) -> Bytes {
        self.answer.mapper()
    }

    fn report_untupled(&self, untupled: Untupled, text: &Bytes) {
        let (name, source) = match untupled {
            Untupled::Mapper => (c"MapperNotTuple", c"Mapper"),
            Untupled::Key => (c"KeyNotTuple", c"Key"),
            Untupled::Value => (c"ValueNotTuple", c"Value"),
        };
        self.host()
            .report(Event::info(name).detail(source, printable(text)));
    }

    fn receive(&self, tray: &Platter, parallel: usize) {
        self.answer.receive(tray, parallel);
    }

    fn clear(&self, _: usize) {}

    fn begin(&self, place: usize, shape: Shape, mapped: &Bytes) -> Result<(), Fault> {
        self.answer.begin(self.host().timer(), place, shape, mapped)
    }

    fn whereabouts(&self, place: usize) -> Whereabouts {
        match self.answer.point(place) {
            Some(key) if !self.serves(&key) => Whereabouts::Elsewhere,
            _ => Whereabouts::Here,
        }
    }

    fn ask_here(&self, place: usize) -> Operation<Whereabouts> {
        self.answer.ask_here(&self.server, place)
    }

    fn ask_elsewhere(&self, place: usize) -> Option<Operation<()>> {
        Some(self.answer.ask_elsewhere(&self.server, place))
    }

    fn finish(&self, _: usize, _: usize) {}

    fn end(&self, _: usize) {}

    fn take(&self, place: usize, row: usize) -> i32 {
        self.answer.take(place, row)
    }

    fn conclude(&self, taken: usize, extent: Extent) {
        self.answer.conclude(taken, extent);
    }

    fn report_failure(&self, fault: &Fault) {
        self.host()
            .report(Event::info(c"MapError").detail(c"Error", fault.code.name()));
    }

    fn tally_mapped(&self, rows: usize, bytes: i64) {
        let ledger = &self.server.state.vault.ledger;
        ledger.add(Count::GetMappedRangeBytesQueried, bytes);
        ledger.add(Count::FinishedGetMappedRangeSecondaryQueries, rows as i64);
        if rows == 0 {
            self.count(Count::EmptyQueries);
        }
    }

    fn answer(&self) {
        self.answer.answer(self.server.penalty());
    }

    fn answer_empty(&self, version: Version) {
        self.answer.answer_empty(version, self.server.penalty());
    }
}

impl<H: Host> StreamRequest for Visitor<H, KeyValuesStreamRequest> {
    fn ready(&self) -> Operation<()> {
        self.answer.ready()
    }

    fn may_shrink_page(&self) -> bool {
        false
    }

    fn report_page(&self, _: Limits, _: &KeyRange) {}

    fn answer(&self, tray: Platter) -> Result<(), Fault> {
        self.answer.send(tray.page())
    }

    fn answer_empty(&self, version: Version) -> Result<(), Fault> {
        let nothing = Platter {
            version,
            ..Platter::default()
        };
        self.answer.send(nothing.page())
    }

    fn end(&self) -> Result<(), Fault> {
        self.answer.end(ErrorCode::END_OF_STREAM);
        Ok(())
    }
}

fn selected(request: GetKeyValuesRequest) -> Selected {
    Selected {
        begin: request.begin,
        end: request.end,
        limits: Limits {
            rows: request.limit,
            bytes: request.byte_limit,
        },
    }
}

impl<H: Host> Server<H> {
    pub fn read_stream(self: &Rc<Self>, request: KeyValuesStreamRequest, outlet: Rc<dyn Outlet>) {
        let visitor = Visitor::new(self, &request, outlet);
        let selected = Selected {
            begin: request.begin,
            end: request.end,
            limits: Limits {
                rows: request.limit,
                bytes: request.byte_limit,
            },
        };
        self.state.crew.rely_on(serve_stream(visitor, selected));
    }

    fn admit<R: Priced + 'static, Q: Asking<Answer = Once<R>> + Wired<Reply = R>>(
        self: &Rc<Self>,
        question: Question<Q>,
        serve: impl FnOnce(Visitor<H, Q>, Q) -> Operation<()>,
    ) {
        let Question { request, reply } = question;
        let visitor = Visitor::new(self, &request, Once::new(reply));
        match self.judge_read() {
            Verdict::Refuse => visitor.fail(ErrorCode::SERVER_OVERLOADED),
            Verdict::Serve => self.state.crew.rely_on(serve(visitor, request)),
        }
    }

    pub fn look_up(self: &Rc<Self>, question: Question<GetValueRequest>) {
        let Question { request, reply } = question;
        let visitor = Visitor::new(self, &request, Once::new(reply));
        self.state.crew.rely_on(serve_value(visitor, request.key));
    }

    pub fn look_through(self: &Rc<Self>, question: Question<GetKeyValuesRequest>) {
        let Question { request, reply } = question;
        let visitor = Visitor::new(self, &request, Once::new(reply));
        let selected = selected(request);
        self.state.crew.rely_on(serve_range(visitor, selected));
    }

    pub fn read_mapped(
        self: &Rc<Self>,
        question: Question<GetMappedKeyValuesRequest>,
        sources: Sources,
    ) {
        let Question { request, reply } = question;
        let selected = Selected {
            begin: request.begin.clone(),
            end: request.end.clone(),
            limits: Limits {
                rows: request.limit,
                bytes: request.byte_limit,
            },
        };
        let answer = Assembly::new(sources, request.clone(), Once::new(reply));
        let visitor = Visitor::new(self, &request, answer);
        match self.judge_read() {
            Verdict::Refuse => visitor.fail(ErrorCode::SERVER_OVERLOADED),
            Verdict::Serve => self.state.crew.rely_on(serve_mapped(visitor, selected)),
        }
    }

    pub fn read_value(self: &Rc<Self>, question: Question<GetValueRequest>) {
        self.admit(question, |visitor, request| {
            serve_value(visitor, request.key).boxed_local()
        });
    }

    pub fn read_key(self: &Rc<Self>, question: Question<GetKeyRequest>) {
        self.admit(question, |visitor, request| {
            serve_key(visitor, request.selector).boxed_local()
        });
    }

    pub fn read_range(self: &Rc<Self>, question: Question<GetKeyValuesRequest>) {
        self.admit(question, |visitor, request| {
            serve_range(visitor, selected(request)).boxed_local()
        });
    }
}
