use std::{ffi::c_void, ptr::NonNull};

use bytes::Bytes;
use crustacean_backup::{
    database::{Privilege, Row},
    wire::Reader as Unpacking,
};
use crustacean_core::{address::Address, error::ErrorCode, key::KeyRange, protocol::Direction};
use crustacean_exported::exported;
use crustacean_management::exclusion::Exclusion;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_special_keys::{
    atlas::{Atlas, Module as Shelf, Region, Source, Tenancy},
    draft::{Change, Draft, overlay},
    health::{Aggregate, Batches, Extent, Health, LogHealth, StorageHealth, Strain},
    limits::Limits,
    lineage::{Portion, Question, Sample, WaitState},
    metrics::Shard,
    module::{self, Module},
    page::{Edge, Page, Remainder},
    reading::{Plan, Reach, Reader, Reading, Section, Selector, Usage},
    refusal::Refusal,
    session::{Session, View},
    settings::{Named, Revision, Setting},
    tenants::{self, Bounds, Petitioner},
    workers::Reply,
    writing::{Attempt, Permission, Writer, Writing},
};
use crustacean_tenancy::creation::Limits as TenantLimits;
use crustacean_wire::uid::Uid;
use futures::{FutureExt, TryFutureExt, select_biased};

use crate::{
    council::{COUNCIL, FlowConnection, FlowCouncil, RawConnection},
    database::{FlowDatabase, FlowTransaction, RawDatabase, RawRow, RawTransaction, scanned},
    flow::{Delivery, Outcome, RawCompletion, RawOperation, fetched, finished, started},
    host::FlowHost,
    management::{OFFICE, Text, database},
    memory::{Collector, Items, Span, collected, decoded, flagged},
    warden::RawAddress,
};

type RawSession = c_void;
type RawModule = c_void;
type RawResult = c_void;

const UNLIMITED: i32 = -1;

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawLimits {
    rows: i32,
    least_rows: i32,
    bytes: i32,
}

impl From<RawLimits> for Limits {
    fn from(limits: RawLimits) -> Self {
        let limited = |limit| (limit != UNLIMITED).then_some(limit);
        Self {
            rows: limited(limits.rows),
            least_rows: limits.least_rows,
            bytes: limited(limits.bytes),
        }
    }
}

impl From<Limits> for RawLimits {
    fn from(limits: Limits) -> Self {
        Self {
            rows: limits.rows.unwrap_or(UNLIMITED),
            least_rows: limits.least_rows,
            bytes: limits.bytes.unwrap_or(UNLIMITED),
        }
    }
}

#[repr(C)]
pub struct RawRegion {
    span: Span,
    module: *mut RawModule,
    remote: i32,
    tenants: i32,
}

#[repr(C)]
pub struct RawSection {
    span: Span,
    assigned: i32,
}

#[repr(C)]
pub struct RawDraft {
    span: Span,
    state: i32,
    value: Items<u8>,
}

#[repr(C)]
struct RawShard {
    begin: Items<u8>,
    bytes: i64,
    bytes_per_kilosecond: i64,
}

#[repr(C)]
struct RawNamed {
    name: Items<u8>,
    kind: i32,
    text: Items<u8>,
    integer: i64,
    real: f64,
}

#[repr(C)]
struct RawQuestion {
    host: RawAddress,
    states: [WaitState; 2],
    moments: [i64; 2],
}

#[repr(C)]
pub struct RawSelector {
    key: Items<u8>,
    offset: i32,
}

#[repr(C)]
pub struct RawRead {
    regions: Items<RawRegion>,
    sections: Items<RawSection>,
    whole: Span,
    begin: RawSelector,
    end: RawSelector,
    limits: RawLimits,
    relaxed: i32,
    tenant: i32,
    reverse: i32,
}

#[repr(C)]
pub struct RawWriting {
    regions: Items<RawRegion>,
    tenant: i32,
    permitted: i32,
}

unsafe extern "C-unwind" {
    fn crustacean_session_database(session: *mut RawSession) -> *mut RawDatabase;
    fn crustacean_session_transaction(session: *mut RawSession) -> *mut RawTransaction;
    fn crustacean_session_claim(session: *mut RawSession, privilege: Privilege) -> Outcome;
    fn crustacean_session_is_raw(session: *mut RawSession) -> i32;
    fn crustacean_session_drafts(session: *mut RawSession, span: Span, drafts: Collector<RawDraft>);
    fn crustacean_session_draft(
        session: *mut RawSession,
        key: Items<u8>,
        draft: Collector<RawDraft>,
    );
    fn crustacean_session_complain(session: *mut RawSession, refusal: Items<u8>);
    fn crustacean_session_connection(session: *mut RawSession) -> *mut RawConnection;
    fn crustacean_session_status(session: *mut RawSession) -> *mut RawOperation;
    fn crustacean_session_take_status(status: *mut RawResult, text: Collector<Items<u8>>);
    fn crustacean_session_is_safe(
        session: *mut RawSession,
        servers: Items<RawAddress>,
    ) -> *mut RawOperation;
    fn crustacean_session_shards(session: *mut RawSession, span: Span) -> *mut RawOperation;
    fn crustacean_session_take_shards(found: *mut RawResult, shards: Collector<RawShard>);
    fn crustacean_session_health(session: *mut RawSession, extent: Extent) -> *mut RawOperation;
    fn crustacean_session_workers(session: *mut RawSession) -> *mut RawOperation;
    fn crustacean_session_knock(listings: Items<Items<u8>>) -> *mut RawOperation;
    fn crustacean_session_lineage(question: RawQuestion) -> *mut RawOperation;
    fn crustacean_session_settings(session: *mut RawSession, settings: Collector<RawNamed>);
    fn crustacean_session_revise(
        session: *mut RawSession,
        insertions: Items<RawRow>,
        clears: Items<Span>,
    ) -> Outcome;
    fn crustacean_session_address(text: Items<u8>, address: Collector<RawAddress>) -> i32;
    fn crustacean_session_reset(session: *mut RawSession) -> *mut RawOperation;
    fn crustacean_special_range(module: *mut RawModule, range: Collector<Span>);
    fn crustacean_special_read(
        module: *mut RawModule,
        session: *mut RawSession,
        span: Span,
        limits: RawLimits,
    ) -> *mut RawOperation;
    fn crustacean_special_commit(
        module: *mut RawModule,
        session: *mut RawSession,
    ) -> *mut RawOperation;
    fn crustacean_special_take_refusal(refusal: *mut RawResult, text: Collector<Items<u8>>);
    fn crustacean_special_keep_refusal(text: Items<u8>) -> *mut RawResult;
    fn crustacean_special_keep_page(
        rows: Items<RawRow>,
        more: i32,
        begin: i32,
        end: i32,
    ) -> *mut RawResult;
}

struct Spanned(KeyRange);

impl From<Span> for Spanned {
    fn from(span: Span) -> Self {
        Self(unsafe { span.to_range() })
    }
}

struct Drafted(Draft);

impl From<RawDraft> for Drafted {
    fn from(draft: RawDraft) -> Self {
        let change = match draft.state {
            0 => None,
            1 => Some(Change::Clear),
            _ => Some(Change::Set(unsafe { draft.value.to_bytes() })),
        };
        let range = unsafe { draft.span.to_range() };
        Self(Draft { range, change })
    }
}

struct Counted(Shard);

impl From<RawShard> for Counted {
    fn from(shard: RawShard) -> Self {
        Self(Shard {
            begin: unsafe { shard.begin.to_bytes() },
            bytes: shard.bytes,
            bytes_per_kilosecond: shard.bytes_per_kilosecond,
        })
    }
}

struct Configured(Named);

impl From<RawNamed> for Configured {
    fn from(named: RawNamed) -> Self {
        let setting = match named.kind {
            0 => Setting::Text(unsafe { named.text.to_bytes() }),
            1 => Setting::Integer(named.integer),
            2 => Setting::Boolean(named.integer != 0),
            _ => Setting::Real(named.real),
        };
        Self(Named {
            name: unsafe { named.name.to_bytes() },
            setting,
        })
    }
}

fn numbers<const N: usize>(reader: &mut Unpacking<'_>) -> Result<[i64; N], Fault> {
    let mut numbers = [0; N];
    for number in &mut numbers {
        *number = reader.u64()? as i64;
    }
    Ok(numbers)
}

fn identity(reader: &mut Unpacking<'_>) -> Result<Uid, Fault> {
    Ok(Uid {
        first: reader.u64()?,
        second: reader.u64()?,
    })
}

fn listed<'a, T>(
    reader: &mut Unpacking<'a>,
    item: impl Fn(&mut Unpacking<'a>) -> Result<T, Fault>,
) -> Result<Vec<T>, Fault> {
    let count = reader.i32()?;
    (0..count).map(|_| item(reader)).collect()
}

fn health(packed: &[u8]) -> Result<Health, Fault> {
    let mut reader = Unpacking::new(packed);
    let batches = flagged(reader.i32()?, Batches::Limited, Batches::Unlimited);
    let rate_limit = f64::from_bits(reader.u64()?);
    let [
        worst_lag,
        limiting_lag,
        worst_queue,
        limiting_queue,
        worst_log_queue,
    ] = numbers(&mut reader)?;
    let logs = listed(&mut reader, |reader| {
        let id = identity(reader)?;
        let [queue] = numbers(reader)?;
        Ok(LogHealth { id, queue })
    })?;
    let storages = listed(&mut reader, |reader| {
        let id = identity(reader)?;
        let [durability_lag, queue] = numbers(reader)?;
        Ok(StorageHealth {
            id,
            durability_lag,
            queue,
            processor_usage: f64::from_bits(reader.u64()?),
            disk_usage: f64::from_bits(reader.u64()?),
        })
    })?;
    Ok(Health {
        aggregate: Aggregate {
            batches,
            rate_limit,
            durability_lag: Strain {
                worst: worst_lag,
                limiting: limiting_lag,
            },
            storage_queue: Strain {
                worst: worst_queue,
                limiting: limiting_queue,
            },
            worst_log_queue,
        },
        logs,
        storages,
    })
}

fn samples(packed: &[u8]) -> Result<Vec<Sample>, Fault> {
    listed(&mut Unpacking::new(packed), |reader| {
        Ok(Sample {
            moment: f64::from_bits(reader.u64()?),
            portions: listed(reader, |reader| {
                let state = WaitState::of_number(reader.i32()?)
                    .ok_or_else(|| Fault::violated("a sampled actor waits in a known way"))?;
                let packed = Bytes::copy_from_slice(reader.text()?);
                Ok(Portion { state, packed })
            })?,
        })
    })
}

fn only(texts: Vec<Text>) -> Option<Bytes> {
    texts.into_iter().map(|Text(text)| text).next()
}

#[derive(Clone, Copy)]
struct FlowSession(NonNull<RawSession>);

impl FlowSession {
    fn received(session: *mut RawSession) -> Self {
        Self(NonNull::new(session).expect("a transaction is given"))
    }

    fn raw(self) -> *mut RawSession {
        self.0.as_ptr()
    }
}

impl Session for FlowSession {
    type Database = FlowDatabase;
    type Clerk = FlowCouncil;

    fn clerk(&self) -> &FlowCouncil {
        &COUNCIL
    }
    fn database(&self) -> FlowDatabase {
        unsafe { database(crustacean_session_database(self.raw())) }
    }
    fn transaction(&self) -> FlowTransaction {
        FlowTransaction::received(unsafe { crustacean_session_transaction(self.raw()) })
    }
    fn claim(&self, privilege: Privilege) -> Result<(), Fault> {
        unsafe { crustacean_session_claim(self.raw(), privilege) }.finished()
    }
    fn view(&self) -> View {
        let is_raw = unsafe { crustacean_session_is_raw(self.raw()) };
        flagged(is_raw, View::Stored, View::Merged)
    }
    fn drafts(&self, range: &KeyRange) -> Vec<Draft> {
        let drafts: Vec<Drafted> = collected(|drafts| unsafe {
            crustacean_session_drafts(self.raw(), range.into(), drafts);
        });
        drafts.into_iter().map(|Drafted(draft)| draft).collect()
    }
    fn draft(&self, key: &[u8]) -> Option<Change> {
        let drafts: Vec<Drafted> = collected(|draft| unsafe {
            crustacean_session_draft(self.raw(), key.into(), draft);
        });
        drafts.into_iter().find_map(|Drafted(draft)| draft.change)
    }
    fn complain(&self, refusal: &[u8]) {
        unsafe { crustacean_session_complain(self.raw(), refusal.into()) };
    }
    fn connection(&self) -> FlowConnection {
        FlowConnection::received(unsafe { crustacean_session_connection(self.raw()) })
    }
    fn status(&self) -> Operation<Bytes> {
        started(unsafe { crustacean_session_status(self.raw()) })
            .map_ok(|status| {
                let texts = collected(|text| unsafe {
                    crustacean_session_take_status(status as *mut RawResult, text);
                });
                only(texts).unwrap_or_default()
            })
            .boxed_local()
    }
    fn deems_safe(&self, servers: &[Exclusion]) -> Operation<bool> {
        let servers = servers
            .iter()
            .map(|server| RawAddress::from(server.address()))
            .collect::<Vec<_>>();
        let asked = unsafe { crustacean_session_is_safe(self.raw(), Items::from(&servers[..])) };
        started(asked).map_ok(|safe| safe != 0).boxed_local()
    }
    fn shards(&self, range: &KeyRange) -> Operation<Vec<Shard>> {
        started(unsafe { crustacean_session_shards(self.raw(), range.into()) })
            .map_ok(|found| {
                let shards: Vec<Counted> = collected(|shards| unsafe {
                    crustacean_session_take_shards(found as *mut RawResult, shards);
                });
                shards.into_iter().map(|Counted(shard)| shard).collect()
            })
            .boxed_local()
    }
    fn health(&self, extent: Extent) -> Operation<Option<Health>> {
        fetched(unsafe { crustacean_session_health(self.raw(), extent) })
            .map(|packed| {
                let packed = Some(packed?).filter(|packed| !packed.is_empty());
                packed.map(|packed| health(&packed)).transpose()
            })
            .boxed_local()
    }
    fn workers(&self) -> Operation<Vec<Row>> {
        scanned(unsafe { crustacean_session_workers(self.raw()) })
            .map_ok(|rows| rows.every())
            .boxed_local()
    }
    fn knock(&self, listings: &[Bytes]) -> Operation<Vec<Reply>> {
        let listings: Vec<Items<u8>> = listings.iter().map(|text| text[..].into()).collect();
        fetched(unsafe { crustacean_session_knock(Items::from(&listings[..])) })
            .map_ok(|replies| {
                let reply = |reply| flagged(i32::from(reply), Reply::Received, Reply::Missing);
                replies.into_iter().map(reply).collect()
            })
            .boxed_local()
    }
    fn lineage(&self, question: Question) -> Operation<Vec<Sample>> {
        let question = RawQuestion {
            host: RawAddress::from(question.host),
            states: question.states,
            moments: question.moments,
        };
        fetched(unsafe { crustacean_session_lineage(question) })
            .map(|packed| samples(&packed?))
            .boxed_local()
    }
    fn settings(&self) -> Vec<Named> {
        let settings: Vec<Configured> =
            collected(|settings| unsafe { crustacean_session_settings(self.raw(), settings) });
        settings
            .into_iter()
            .map(|Configured(named)| named)
            .collect()
    }
    fn revise(&self, revision: &Revision) -> Result<(), Fault> {
        let insertions = revision.insertions.iter().map(RawRow::from);
        let insertions = insertions.collect::<Vec<_>>();
        let clears = revision.clears.iter().map(Span::from).collect::<Vec<_>>();
        unsafe {
            crustacean_session_revise(
                self.raw(),
                Items::from(&insertions[..]),
                Items::from(&clears[..]),
            )
        }
        .finished()
    }
    fn address(&self, text: &[u8]) -> Result<Address, Fault> {
        let read = |address| unsafe { crustacean_session_address(text.into(), address) };
        decoded::<RawAddress, Address>(read)
            .map_err(Fault::genuine)?
            .pop()
            .ok_or_else(|| Fault::violated("a parsed address is given"))
    }
}

#[derive(Clone)]
struct FlowModule {
    session: FlowSession,
    raw: NonNull<RawModule>,
    source: Source,
    tenancy: Tenancy,
}

impl PartialEq for FlowModule {
    fn eq(&self, other: &Self) -> bool {
        self.raw == other.raw
    }
}

impl Shelf for FlowModule {
    fn range(&self) -> KeyRange {
        let ranges: Vec<Spanned> =
            collected(|range| unsafe { crustacean_special_range(self.raw.as_ptr(), range) });
        let mut ranges = ranges.into_iter().map(|Spanned(range)| range);
        ranges.next().expect("a module has a range")
    }
    fn source(&self) -> Source {
        self.source
    }
    fn tenancy(&self) -> Tenancy {
        self.tenancy
    }
    fn read(&self, range: &KeyRange, limits: Limits) -> Operation<Vec<Row>> {
        let rows = scanned(unsafe {
            crustacean_special_read(
                self.raw.as_ptr(),
                self.session.raw(),
                range.into(),
                limits.into(),
            )
        });
        rows.map_ok(|rows| rows.every()).boxed_local()
    }
}

impl Writer for FlowModule {
    fn commit(&self) -> Operation<Option<Bytes>> {
        started(unsafe { crustacean_special_commit(self.raw.as_ptr(), self.session.raw()) })
            .map_ok(|refusal| {
                only(collected(|text| unsafe {
                    crustacean_special_take_refusal(refusal as *mut RawResult, text);
                }))
            })
            .boxed_local()
    }
}

unsafe fn atlas(session: FlowSession, regions: &Items<RawRegion>) -> Atlas<FlowModule> {
    let regions = unsafe { regions.as_slice() }.iter().map(|region| Region {
        range: unsafe { region.span.to_range() },
        module: NonNull::new(region.module).map(|raw| FlowModule {
            session,
            raw,
            source: flagged(region.remote, Source::Remote, Source::Local),
            tenancy: flagged(region.tenants, Tenancy::Supported, Tenancy::Refused),
        }),
    });
    Atlas::new(regions.collect())
}

fn reader(tenant: i32) -> Reader {
    flagged(tenant, Reader::Tenant, Reader::Cluster)
}

unsafe fn writing(session: FlowSession, raw: &RawWriting) -> Writing<FlowModule> {
    Writing {
        atlas: unsafe { atlas(session, &raw.regions) },
        reader: reader(raw.tenant),
        permission: flagged(raw.permitted, Permission::Granted, Permission::Withheld),
    }
}

impl RawSelector {
    unsafe fn open(&self) -> Selector {
        Selector {
            key: unsafe { self.key.to_bytes() },
            offset: self.offset,
        }
    }
}

struct Delivered(Page);

impl Delivered {
    fn keep(self) -> *mut RawResult {
        let Page {
            rows,
            begin,
            end,
            remainder,
        } = self.0;
        let rows = rows.iter().map(RawRow::from).collect::<Vec<_>>();
        let reached = |edge| i32::from(edge == Edge::Reached);
        let more = i32::from(remainder == Remainder::More);
        unsafe {
            crustacean_special_keep_page(Items::from(&rows[..]), more, reached(begin), reached(end))
        }
    }
}

impl Delivery for Delivered {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        self.keep() as u64
    }
}

struct Judged(Option<Refusal>);

impl Delivery for Judged {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        self.0.map_or(0, |refusal| unsafe {
            crustacean_special_keep_refusal(refusal.text().into()) as u64
        })
    }
}

impl From<Vec<Row>> for Delivered {
    fn from(rows: Vec<Row>) -> Self {
        Self(Page {
            rows,
            ..Page::default()
        })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_special_range_read(
    session: *mut RawSession,
    raw: &RawRead,
    completion: RawCompletion,
) -> u64 {
    let session = FlowSession::received(session);
    let atlas = unsafe { atlas(session, &raw.regions) };
    let sections = unsafe { raw.sections.as_slice() }
        .iter()
        .map(|section| Section {
            range: unsafe { section.span.to_range() },
            usage: flagged(section.assigned, Usage::Assigned, Usage::Unassigned),
        });
    let plan = Plan {
        whole: unsafe { raw.whole.to_range() },
        sections: sections.collect(),
    };
    let (begin, end) = unsafe { (raw.begin.open(), raw.end.open()) };
    let reach = flagged(raw.relaxed, Reach::WholeSpace, Reach::OneSection);
    let direction = flagged(raw.reverse, Direction::Reverse, Direction::Forward);
    let (reader, limits) = (reader(raw.tenant), Limits::from(raw.limits));
    completion.run(async move {
        let read = async {
            let boundary = plan.boundary(OFFICE.host(), reach, &begin, &end)?;
            Reading::new(OFFICE.host().clone(), atlas, reader)
                .read(begin, end, boundary, limits, direction)
                .await
        };
        let mut read = std::pin::pin!(read.fuse());
        let page = match read.as_mut().now_or_never() {
            Some(page) => page,
            None => {
                let reset = unsafe { crustacean_session_reset(session.raw()) };
                let mut reset = finished(reset).fuse();
                select_biased! {
                    page = read => page,
                    reset = reset => {
                        reset?;
                        Err(Fault::INTERNAL)
                    }
                }
            }
        };
        page.map(Delivered)
    })
}

unsafe fn seek(
    session: *mut RawSession,
    raw: &RawWriting,
    attempt: &Attempt,
    module: &mut *mut RawModule,
) -> i32 {
    let writing = unsafe { writing(FlowSession::received(session), raw) };
    match writing.sought(attempt, OFFICE.host()) {
        Ok(found) => {
            *module = found.map_or(std::ptr::null_mut(), |found| found.raw.as_ptr());
            ErrorCode::SUCCESS.0
        }
        Err(code) => code.0,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_special_writer_of(
    session: *mut RawSession,
    raw: &RawWriting,
    key: Items<u8>,
    value: Items<u8>,
    module: &mut *mut RawModule,
) -> i32 {
    let attempt = Attempt::Set {
        key: unsafe { key.to_bytes() },
        value: unsafe { value.to_bytes() },
    };
    unsafe { seek(session, raw, &attempt, module) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_special_writer_at(
    session: *mut RawSession,
    raw: &RawWriting,
    key: Items<u8>,
    module: &mut *mut RawModule,
) -> i32 {
    let attempt = Attempt::ClearKey(unsafe { key.to_bytes() });
    unsafe { seek(session, raw, &attempt, module) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_special_writer_over(
    session: *mut RawSession,
    raw: &RawWriting,
    span: Span,
    module: &mut *mut RawModule,
) -> i32 {
    let attempt = Attempt::ClearRange(unsafe { span.to_range() });
    unsafe { seek(session, raw, &attempt, module) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_special_commit_all(
    session: *mut RawSession,
    raw: &RawWriting,
    whole: Span,
    completion: RawCompletion,
) -> u64 {
    let session = FlowSession::received(session);
    let writing = unsafe { writing(session, raw) };
    let drafts = session.drafts(&unsafe { whole.to_range() });
    completion.run(async move {
        writing
            .commit(OFFICE.host().clone(), drafts, |refusal| {
                session.complain(refusal)
            })
            .await
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_special_module_read(
    module: Module,
    session: *mut RawSession,
    span: Span,
    completion: RawCompletion,
) -> u64 {
    let read = module::read(module, FlowSession::received(session), unsafe {
        span.to_range()
    });
    completion.run(read.map_ok(Delivered::from))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_special_module_commit(
    module: Module,
    session: *mut RawSession,
    completion: RawCompletion,
) -> u64 {
    completion.run(module::commit(module, FlowSession::received(session)).map_ok(Judged))
}

#[derive(Clone)]
struct FlowPetitioner(FlowSession);

impl Hosted for FlowPetitioner {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        OFFICE.host()
    }
}

impl Petitioner for FlowPetitioner {
    fn complain(&self, refusal: &[u8]) {
        self.0.complain(refusal);
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_special_tenants_read(
    session: *mut RawSession,
    span: Span,
    rows: i32,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowSession::received(session).transaction();
    let range = unsafe { span.to_range() };
    let read = tenants::read(transaction, range, rows as usize);
    completion.run(read.map_ok(Delivered::from))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_special_tenants_commit(
    session: *mut RawSession,
    span: Span,
    limits: TenantLimits,
    most_removed: i32,
    completion: RawCompletion,
) -> u64 {
    let session = FlowSession::received(session);
    let drafts = session.drafts(&unsafe { span.to_range() });
    let bounds = Bounds {
        tenants: limits,
        most_removed: most_removed as usize,
    };
    let petitioner = FlowPetitioner(session);
    let committed = tenants::commit(petitioner, session.transaction(), drafts, bounds);
    completion.run(committed.map_ok(|()| Judged(None)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_special_overlay(
    session: *mut RawSession,
    span: Span,
    rows: Items<RawRow>,
) -> *mut RawResult {
    let drafts = FlowSession::received(session).drafts(&unsafe { span.to_range() });
    let rows = unsafe { rows.as_slice() }.iter().map(Row::from).collect();
    Delivered::from(overlay(&drafts, rows)).keep()
}
