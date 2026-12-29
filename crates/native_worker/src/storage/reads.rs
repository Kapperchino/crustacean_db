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
    protocol::{Continuation, Row},
    selector::KeySelector,
    version::Version,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_storage::table::{Extent, Limits as PageLimits, Order, Scan};
use crustacean_storage_server::{
    clock::{Clock, Pace as ClockPace, Place, Wanted},
    gather::Limits,
    pace::Verdict,
    replies::Audience,
    scan::{Allowance, Gap, Run},
    serve::{Selected, serve_key, serve_range, serve_value},
    visit::{
        Bill, Epoch, Found, KeyRequest, RangeRequest, Reached, Request, Sampling, Subject, Tray,
        Tuning, ValueRequest, Visit,
    },
    window::Window,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::{ReadOptions, Rows, TenantInfo},
        storage::{
            GetKeyReply, GetKeyRequest, GetKeyValuesReply, GetKeyValuesRequest, GetValueReply,
            GetValueRequest,
        },
    },
    reply::{Balanced, Request as Wired},
};
use futures::FutureExt;

use super::{
    ledger::{Count, Latency},
    server::{Access, Server},
    tenants::tenant_key,
    turnstile::{Entry, Lane},
};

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

#[derive(Clone, Debug)]
pub struct Terms {
    tenant: Option<i64>,
    options: Option<ReadOptions>,
    version: Version,
}

fn terms(tenant: &TenantInfo, options: &Option<ReadOptions>, version: Version) -> Terms {
    Terms {
        tenant: (tenant.id >= 0).then_some(tenant.id),
        options: options.clone(),
        version,
    }
}

pub trait Asking: Wired<Reply: Balanced> + 'static {
    const COUNT: Count;
    const LATENCY: Latency;

    fn terms(&self) -> Terms;
    fn priced(reply: Self::Reply, penalty: f64) -> Self::Reply;
}

impl Asking for GetValueRequest {
    const COUNT: Count = Count::GetValueQueries;
    const LATENCY: Latency = Latency::Value;

    fn terms(&self) -> Terms {
        terms(&self.tenant, &self.options, self.version)
    }

    fn priced(reply: GetValueReply, penalty: f64) -> GetValueReply {
        GetValueReply { penalty, ..reply }
    }
}

impl Asking for GetKeyRequest {
    const COUNT: Count = Count::GetKeyQueries;
    const LATENCY: Latency = Latency::Key;

    fn terms(&self) -> Terms {
        terms(&self.tenant, &self.options, self.version)
    }

    fn priced(reply: GetKeyReply, penalty: f64) -> GetKeyReply {
        GetKeyReply { penalty, ..reply }
    }
}

impl Asking for GetKeyValuesRequest {
    const COUNT: Count = Count::GetRangeQueries;
    const LATENCY: Latency = Latency::Range;

    fn terms(&self) -> Terms {
        terms(&self.tenant, &self.options, self.version)
    }

    fn priced(reply: GetKeyValuesReply, penalty: f64) -> GetKeyValuesReply {
        GetKeyValuesReply { penalty, ..reply }
    }
}

pub struct Visitor<H: Host, Q: Asking> {
    server: Rc<Server<H>>,
    terms: Terms,
    reply: RefCell<Option<Reply<Q>>>,
    asked_at: f64,
    left_queue_at: Cell<f64>,
    reading_since: Cell<f64>,
}

impl<H: Host, Q: Asking> Visitor<H, Q> {
    fn new(server: &Rc<Server<H>>, request: &Q, reply: Reply<Q>) -> Self {
        Self {
            asked_at: server.state.host.timer(),
            server: server.clone(),
            terms: request.terms(),
            reply: RefCell::new(Some(reply)),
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

    fn send(&self, reply: Q::Reply) {
        let priced = Q::priced(reply, self.server.penalty());
        let waiting = self.reply.borrow_mut().take();
        if let Some(waiting) = waiting {
            waiting(priced);
        }
    }

    fn fail(&self, code: ErrorCode) {
        if code == ErrorCode::WRONG_SHARD_SERVER {
            self.count(Count::WrongShardServer);
        }
        self.send(Q::Reply::failed(code));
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

    fn reply(self) -> GetKeyValuesReply {
        GetKeyValuesReply {
            penalty: 1.0,
            error: None,
            rows: Rows(self.rows),
            version: self.version,
            more: match self.more {
                Some(Extent::Limited) => Continuation::More,
                Some(Extent::Exhausted) | None => Continuation::Exhausted,
            },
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
            (Subject::User, _) => {}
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
        match Audience::from(fault.code) {
            Audience::Client => {
                self.fail(fault.code);
                Ok(())
            }
            Audience::Server => Err(fault),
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

    fn charge(&self, _: i64) {}

    fn leave(&self, _: Bill) {
        self.count(Count::FinishedQueries);
        self.took(Latency::Read, self.asked_at);
        self.took(Q::LATENCY, self.asked_at);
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
        self.send(GetValueReply::found(match found {
            Found::Nothing => None,
            Found::Recent(value) | Found::Stored(value) => Some(value),
        }));
    }
}

impl<H: Host> KeyRequest for Visitor<H, GetKeyRequest> {
    fn answer(&self, _: &Bytes, reached: Reached) {
        self.send(GetKeyReply::found(KeySelector {
            key: reached.key,
            anchor: reached.anchor,
            offset: reached.offset,
        }));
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
        self.send(tray.reply());
    }

    fn answer_empty(&self, version: Version) {
        let nothing = Platter {
            version,
            ..Platter::default()
        };
        self.send(nothing.reply());
    }
}

impl<H: Host> Server<H> {
    fn admit<Q: Asking>(
        self: &Rc<Self>,
        question: Question<Q>,
        serve: impl FnOnce(Visitor<H, Q>, Q) -> Operation<()>,
    ) {
        let Question { request, reply } = question;
        let visitor = Visitor::new(self, &request, reply);
        match self.judge_read() {
            Verdict::Refuse => visitor.fail(ErrorCode::SERVER_OVERLOADED),
            Verdict::Serve => self.state.crew.rely_on(serve(visitor, request)),
        }
    }

    pub fn look_up(self: &Rc<Self>, question: Question<GetValueRequest>) {
        let Question { request, reply } = question;
        let visitor = Visitor::new(self, &request, reply);
        self.state.crew.rely_on(serve_value(visitor, request.key));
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
            let limits = Limits {
                rows: request.limit,
                bytes: request.byte_limit,
            };
            let selected = Selected {
                begin: request.begin,
                end: request.end,
                limits,
            };
            serve_range(visitor, selected).boxed_local()
        });
    }
}
