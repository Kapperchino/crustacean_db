use std::{collections::BTreeSet, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Row, Transaction};
use crustacean_core::{
    address::Address,
    error::ErrorCode,
    key::{KeyRange, successor},
    protocol::{Direction, Row as Stored},
    selector::{Anchor, KeySelector},
    version::Version,
};
use crustacean_management::exclusion::Exclusion;
use crustacean_native_client::{
    admission::Operation as Code, entrance::OwnWrites, race::unless_interrupted,
    settings::Setting as Known,
};
use crustacean_read_your_writes::{
    conflicts::Stretch,
    page::{Page, Query, Rest},
    selector::Extremes,
    written::Claim,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
    shared::Shared,
};
use crustacean_special_keys::{
    atlas::{Atlas, Module as Shelved, Region, Source, Tenancy},
    draft::{Change, Draft},
    health::{Extent, Health as Condition},
    limits::Limits,
    lineage::{Question, Sample},
    metrics::Shard,
    module::{self, Module},
    options::{NAMES, OPTIONS},
    page::{Edge, Page as Found, Remainder},
    reading::{Plan, Reader, Reading, Section, Selector, Usage},
    refusal::Refusal,
    registry::{Access, Book, Registration, registrations},
    session::{Session, View},
    settings::{Named, Revision, Setting},
    tenants::{self, Bounds, Petitioner},
    workers::Reply,
    writing::{Attempt as Stroke, Permission, Writer, Writing},
};
use crustacean_wire::{
    interface::{
        common::SpanContext, configuration::Document, coordination::VersionHistory,
        proxy::MutationRecord,
    },
    uid::Uid,
};
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::{
    attempt::{Attempt, listed},
    database::NativeDatabase,
    errands, health,
    knobs::NEWEST_API,
    message::fresh_token,
    office::{NativeConnection, NativeOffice},
    options::SpecialKeys,
    record::Origin,
    status,
    transaction::NativeTransaction,
};

const SPACE: &[u8] = b"\xff\xff";
const TOO_MANY: i32 = 1_000_000;
const TRACE: &str = "transaction_id";
const TOKEN: &str = "token";
const STAMP: &[u8] = b"0123456789\0\0\0\0";
const STAMP_BYTES: usize = 10;
const SETTINGS: &[u8] = b"\xff/globalConfig/k/";
const HISTORY: &[u8] = b"\xff/globalConfig/h/";
const SETTINGS_VERSION: &[u8] = b"\xff/globalConfig/v";
const UNSUPPORTED: Fault = Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION);

#[derive(Clone)]
pub struct Sitting {
    attempt: Rc<Attempt>,
    office: NativeOffice,
    transaction: NativeTransaction,
}

fn space() -> KeyRange {
    KeyRange::everything().since(&Bytes::from_static(SPACE))
}

fn shelf_of(registration: &Registration) -> KeyRange {
    let begin = registration.keys.begin();
    let name = &begin[SPACE.len() + 1..];
    let end = name.iter().position(|byte| *byte == b'/');
    let is_single = begin.ends_with(b"/json") || end.is_none();
    match (is_single, end) {
        (false, Some(end)) => KeyRange::starting_with(begin.slice(..SPACE.len() + 1 + end + 1)),
        _ => registration.keys.clone(),
    }
}

fn parts(cuts: impl Iterator<Item = KeyRange>) -> Vec<KeyRange> {
    let whole = KeyRange::everything();
    let edges = [whole, space()].into_iter().chain(cuts);
    let edges: BTreeSet<Bytes> = edges
        .flat_map(|range| [range.begin().clone(), range.end().clone()])
        .collect();
    let following = edges.iter().skip(1);
    let parts = edges.iter().zip(following);
    parts
        .filter_map(|(begin, end)| KeyRange::new(begin.clone(), end.clone()).ok())
        .collect()
}

fn selector(selector: &KeySelector) -> Selector {
    Selector {
        key: match selector.anchor {
            Anchor::BeforeKey => selector.key.clone(),
            Anchor::AfterKey => successor(&selector.key),
        },
        offset: selector.offset,
    }
}

fn page(found: Found) -> Page {
    let rows = found.rows.into_iter().map(|row| Stored {
        key: row.key,
        value: row.value,
    });
    Page {
        rows: rows.collect::<Vec<_>>().into(),
        rest: match found.remainder {
            Remainder::More => Rest::More,
            Remainder::Nothing => Rest::Nothing,
        },
        extremes: Extremes {
            begin: found.begin == Edge::Reached,
            end: found.end == Edge::Reached,
        },
        ..Page::default()
    }
}

fn setting(known: Known) -> Setting {
    match known {
        Known::Text(text) => Setting::Text(text),
        Known::Integer(number) => Setting::Integer(number),
        Known::Boolean(flag) => Setting::Boolean(flag),
        Known::Single(number) => Setting::Real(number.into()),
        Known::Double(number) => Setting::Real(number),
        Known::Stamp(stamp) => Setting::Text(Bytes::copy_from_slice(&stamp)),
    }
}

impl Sitting {
    pub fn of(attempt: &Rc<Attempt>) -> Self {
        Self {
            office: NativeOffice::new(attempt.database()),
            transaction: NativeTransaction::over(attempt.beneath()),
            attempt: attempt.clone(),
        }
    }

    fn atlas(&self, least: Access) -> Atlas<Volume> {
        let known: Vec<Registration> = registrations(self.api_version()).collect();
        let cuts = known
            .iter()
            .flat_map(|entry| [entry.keys.clone(), shelf_of(entry)]);
        let is_kept =
            |entry: &&Registration| least == Access::ReadOnly || entry.access == Access::ReadWrite;
        let regions = parts(cuts).into_iter().map(|range| Region {
            module: known
                .iter()
                .filter(is_kept)
                .find(|entry| entry.keys.contains(range.begin()))
                .map(|entry| Volume {
                    book: entry.book,
                    keys: entry.keys.clone(),
                    sitting: self.clone(),
                }),
            range,
        });
        Atlas::new(regions.collect())
    }

    fn reader(&self) -> Reader {
        match self.attempt.tenant() {
            Some(_) => Reader::Tenant,
            None => Reader::Cluster,
        }
    }

    fn api_version(&self) -> i32 {
        self.attempt.database().api_version()
    }

    fn plan(&self) -> Plan {
        let shelves: Vec<KeyRange> = registrations(NEWEST_API)
            .map(|entry| shelf_of(&entry))
            .collect();
        let sections = parts(shelves.iter().cloned()).into_iter();
        Plan {
            whole: space(),
            sections: sections
                .map(|range| Section {
                    usage: match shelves.iter().any(|shelf| shelf.contains(range.begin())) {
                        true => Usage::Assigned,
                        false => Usage::Unassigned,
                    },
                    range,
                })
                .collect(),
        }
    }

    fn writing(&self) -> Writing<Volume> {
        Writing {
            atlas: self.atlas(Access::ReadWrite),
            reader: self.reader(),
            permission: match self.attempt.special_keys() {
                SpecialKeys::Writable => Permission::Granted,
                SpecialKeys::ReadOnly => Permission::Withheld,
            },
        }
    }

    fn uninterrupted<T: Clone + 'static>(
        &self,
        work: impl Future<Output = Result<T, Fault>> + 'static,
    ) -> Operation<T> {
        let interruption = self.attempt.interruption();
        let task = Shared::launch(unless_interrupted(work, interruption));
        async move { task.promised().await }.boxed_local()
    }

    pub fn scan(&self, query: &Query, direction: Direction) -> Operation<Page> {
        let (begin, end) = (selector(&query.begin), selector(&query.end));
        let is_inverted = begin.offset >= end.offset && begin.key >= end.key;
        let limits = Limits {
            rows: query.limits.rows,
            least_rows: query.limits.least_rows,
            bytes: query.limits.bytes,
        };
        let is_valid =
            limits.rows.is_none_or(|rows| rows >= 0) && limits.bytes.is_none_or(|bytes| bytes >= 0);
        match (is_valid, limits.are_reached() || is_inverted) {
            (false, _) => {
                let invalid = Fault::genuine(ErrorCode::RANGE_LIMITS_INVALID);
                ready(Err(invalid)).boxed_local()
            }
            (true, true) => ready(Ok(Page::default())).boxed_local(),
            (true, false) => {
                let host = self.host().clone();
                let atlas = self.atlas(Access::ReadOnly);
                let reader = self.reader();
                let (plan, reach) = (self.plan(), self.attempt.options().special_reach);
                self.uninterrupted(async move {
                    let boundary = plan.boundary(&host, reach, &begin, &end)?;
                    let reading = Reading::new(host, atlas, reader);
                    let found = reading.read(begin, end, boundary, limits, direction);
                    found.await.map(page)
                })
            }
        }
    }

    pub fn get(&self, key: Bytes) -> Operation<Option<Bytes>> {
        let at = |key: Bytes| KeySelector {
            key,
            anchor: Anchor::BeforeKey,
            offset: 1,
        };
        let query = Query {
            begin: at(key.clone()),
            end: at(successor(&key)),
            limits: crustacean_read_your_writes::page::Limits {
                rows: Some(TOO_MANY),
                least_rows: 1,
                bytes: None,
            },
        };
        self.scan(&query, Direction::Forward)
            .map_ok(|page| page.rows.into_iter().next().map(|row| row.value.clone()))
            .boxed_local()
    }

    fn sought(&self, stroke: &Stroke) -> Result<Option<Volume>, Fault> {
        let sought = self.writing().sought(stroke, self.host());
        sought.map_err(Fault::genuine)
    }

    pub fn set(&self, key: Bytes, value: Bytes) -> Result<(), Fault> {
        let stroke = Stroke::Set {
            key: key.clone(),
            value: value.clone(),
        };
        let volume = self.sought(&stroke)?;
        volume.map_or(Ok(()), |volume| volume.set(key, value))
    }

    pub fn erase(&self, key: Bytes) -> Result<(), Fault> {
        let volume = self.sought(&Stroke::ClearKey(key.clone()))?;
        volume.map_or(Ok(()), |volume| volume.clear(Clearing::Key(key)))
    }

    pub fn clear(&self, range: &KeyRange) -> Result<(), Fault> {
        let volume = self.sought(&Stroke::ClearRange(range.clone()))?;
        volume.map_or(Ok(()), |volume| {
            volume.clear(Clearing::Range(range.clone()))
        })
    }

    pub fn commit(&self) -> Operation<()> {
        let (writing, host) = (self.writing(), self.host().clone());
        let drafts = self.drafts(&space());
        let sitting = self.clone();
        async move {
            let complain = |refusal: &[u8]| Session::complain(&sitting, refusal);
            writing.commit(host, drafts, complain).await
        }
        .boxed_local()
    }
}

impl Hosted for Sitting {
    type Host = crustacean_native_network::station::Native;

    fn host(&self) -> &Self::Host {
        self.office.host()
    }
}

impl Session for Sitting {
    type Database = NativeDatabase;
    type Clerk = NativeOffice;

    fn clerk(&self) -> &NativeOffice {
        &self.office
    }

    fn database(&self) -> NativeDatabase {
        self.attempt.database().clone()
    }

    fn transaction(&self) -> NativeTransaction {
        self.transaction.clone()
    }

    fn claim(&self, privilege: Privilege) -> Result<(), Fault> {
        self.transaction.claim(privilege)
    }

    fn view(&self) -> View {
        match self.attempt.own_writes() {
            OwnWrites::Shown => View::Merged,
            OwnWrites::Ignored => View::Stored,
        }
    }

    fn drafts(&self, range: &KeyRange) -> Vec<Draft> {
        self.attempt.drafts().within(range)
    }

    fn draft(&self, key: &[u8]) -> Option<Change> {
        self.attempt.drafts().at(key)
    }

    fn complain(&self, refusal: &[u8]) {
        self.attempt.keep_refusal(Bytes::copy_from_slice(refusal));
    }

    fn connection(&self) -> NativeConnection {
        let database = self.attempt.database();
        NativeConnection {
            network: database.network().clone(),
            cluster: database.record().cluster(),
        }
    }

    fn status(&self) -> Operation<Bytes> {
        status::document(self.database()).boxed_local()
    }

    fn deems_safe(&self, servers: &[Exclusion]) -> Operation<bool> {
        errands::deems_safe(self.database(), servers.to_vec()).boxed_local()
    }

    fn shards(&self, range: &KeyRange) -> Operation<Vec<Shard>> {
        errands::shards(self.database(), range.clone()).boxed_local()
    }

    fn health(&self, extent: Extent) -> Operation<Option<Condition>> {
        health::health_of(self.database(), extent)
            .map_ok(Some)
            .boxed_local()
    }

    fn workers(&self) -> Operation<Vec<Row>> {
        errands::worker_rows(self.database()).boxed_local()
    }

    fn knock(&self, listings: &[Bytes]) -> Operation<Vec<Reply>> {
        errands::knock(self.database(), listings.to_vec()).boxed_local()
    }

    fn lineage(&self, _: Question) -> Operation<Vec<Sample>> {
        ready(Err(UNSUPPORTED)).boxed_local()
    }

    fn settings(&self) -> Vec<Named> {
        let settings = self.attempt.database().settings();
        let known = settings.within(&KeyRange::everything()).into_iter();
        known
            .map(|(name, known)| Named {
                name,
                setting: setting(known),
            })
            .collect()
    }

    fn revise(&self, revision: &Revision) -> Result<(), Fault> {
        let within = |key: &[u8]| Bytes::from([SETTINGS, key].concat());
        let transaction = &self.transaction;
        let insertions = revision.insertions.iter();
        insertions
            .clone()
            .try_for_each(|row| transaction.set(&within(&row.key), &row.value))?;
        revision.clears.iter().try_for_each(|range| {
            let range = KeyRange::new(within(range.begin()), within(range.end()));
            transaction.clear(&range.map_err(Fault::genuine)?)
        })?;
        let set = insertions.map(|row| MutationRecord::set(row.key.clone(), row.value.clone()));
        let clears = revision.clears.iter().map(MutationRecord::clear);
        let history = VersionHistory {
            mutations: set.chain(clears).collect(),
            version: Version(0),
        };
        let offset = (HISTORY.len() as i32).to_le_bytes();
        let key = [HISTORY, &[0; STAMP_BYTES], &offset].concat();
        transaction.change(Code::SetVersionstampedKey, &key, &history.document())?;
        transaction.change(Code::SetVersionstampedValue, SETTINGS_VERSION, STAMP)
    }

    fn address(&self, text: &[u8]) -> Result<Address, Fault> {
        let address = String::from_utf8_lossy(text).parse();
        address.map_err(|_| Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID))
    }
}

impl Petitioner for Sitting {
    fn complain(&self, refusal: &[u8]) {
        Session::complain(self, refusal);
    }
}

#[derive(Clone)]
struct Volume {
    book: Book,
    keys: KeyRange,
    sitting: Sitting,
}

impl PartialEq for Volume {
    fn eq(&self, other: &Self) -> bool {
        self.keys == other.keys
    }
}

enum Tracing {
    TooLate,
    Trace(Uid),
    Token(u64),
    Malformed,
    NoToken,
    Unknown,
}

impl Tracing {
    fn named(name: &[u8], value: &Bytes) -> Self {
        let text = std::str::from_utf8(value).unwrap_or_default();
        let (is_trace, is_token) = (name == TRACE.as_bytes(), name == TOKEN.as_bytes());
        match (is_trace, is_token, text) {
            (true, _, text) if text.len() != Uid::SIZE * 2 => Self::Malformed,
            (true, _, text) => Uid::named(text).map_or(Self::Malformed, Self::Trace),
            (_, true, "true") => Self::Token(fresh_token()),
            (_, true, "false") => Self::Token(0),
            (_, true, _) => Self::NoToken,
            _ => Self::Unknown,
        }
    }
}

enum Clearing {
    Key(Bytes),
    Range(KeyRange),
}

impl From<Clearing> for KeyRange {
    fn from(clearing: Clearing) -> Self {
        match clearing {
            Clearing::Key(key) => Self::single(key),
            Clearing::Range(range) => range,
        }
    }
}

fn ported(book: Book) -> Option<Module> {
    match book {
        Book::Options => Some(Module::Options),
        Book::ExcludedServers => Some(Module::ExcludedServers),
        Book::FailedServers => Some(Module::FailedServers),
        Book::ExcludedLocalities => Some(Module::ExcludedLocalities),
        Book::FailedLocalities => Some(Module::FailedLocalities),
        Book::ExclusionInProgress => Some(Module::ExclusionInProgress),
        Book::ProcessClass => Some(Module::ProcessClass),
        Book::ProcessClassSource => Some(Module::ProcessClassSource),
        Book::Lock => Some(Module::Lock),
        Book::ConsistencyCheck => Some(Module::ConsistencyCheck),
        Book::GlobalConfiguration => Some(Module::GlobalConfiguration),
        Book::Coordinators => Some(Module::Coordinators),
        Book::AutomaticCoordinators => Some(Module::AutomaticCoordinators),
        Book::LeastCommitVersion => Some(Module::LeastCommitVersion),
        Book::VersionEpoch => Some(Module::VersionEpoch),
        Book::Profiling => Some(Module::Profiling),
        Book::Maintenance => Some(Module::Maintenance),
        Book::DataDistribution => Some(Module::DataDistribution),
        Book::ShardMetrics => Some(Module::ShardMetrics),
        Book::HealthMetrics => Some(Module::Health),
        Book::WorkerInterfaces => Some(Module::Workers),
        Book::ActorLineage => Some(Module::Lineage),
        _ => None,
    }
}

fn is_missing(book: Book) -> bool {
    !matches!(book, Book::Tenants | Book::Tracing) && ported(book).is_none()
}

fn told(key: Bytes, value: Option<Bytes>) -> Vec<Row> {
    let row = value.map(|value| Row { key, value });
    row.into_iter().collect()
}

impl Volume {
    fn draft(&self, key: Bytes, value: Bytes) {
        let change = Some(Change::Set(value));
        self.sitting.attempt.draft(&KeyRange::single(key), change);
    }

    fn set(&self, key: Bytes, value: Bytes) -> Result<(), Fault> {
        match self.book {
            Book::Tracing => self.trace(key, &value),
            Book::Options => {
                let is_known = NAMES.iter().any(|name| key == [OPTIONS, name].concat());
                if is_known {
                    self.draft(key, value);
                }
                Ok(())
            }
            Book::ExcludedServers
            | Book::FailedServers
            | Book::ExcludedLocalities
            | Book::FailedLocalities => {
                self.draft(key, Bytes::new());
                Ok(())
            }
            book if is_missing(book) => Err(UNSUPPORTED),
            _ => {
                self.draft(key, value);
                Ok(())
            }
        }
    }

    fn forbidden(&self, clearing: &Clearing) -> Option<Refusal> {
        let refuse = |command: &str, message: &str| Some(Refusal::of(command, message));
        match (self.book, clearing) {
            (Book::ProcessClass, Clearing::Range(_)) => refuse(
                "setclass",
                "Clear operation is meaningless thus forbidden for setclass",
            ),
            (Book::ProcessClass, Clearing::Key(_)) => refuse(
                "setclass",
                "Clear range operation is meaningless thus forbidden for setclass",
            ),
            (Book::Coordinators, Clearing::Range(_)) => refuse(
                "coordinators",
                "Clear range is meaningless thus forbidden for coordinators",
            ),
            (Book::Coordinators, Clearing::Key(_)) => refuse(
                "coordinators",
                "Clear operation is meaningless thus forbidden for coordinators",
            ),
            (Book::Profiling, Clearing::Range(_)) => refuse(
                "profile",
                "Clear range is forbidden for profile client. You can set it to default to \
                 disable profiling.",
            ),
            (Book::Profiling, Clearing::Key(_)) => refuse(
                "profile",
                "Clear operation is forbidden for profile client. You can set it to default to \
                 disable profiling.",
            ),
            (Book::Tracing, Clearing::Range(_)) => refuse("clear trace", "clear range disabled"),
            (Book::Tracing, Clearing::Key(_)) => refuse("clear trace", "clear disabled"),
            _ => None,
        }
    }

    fn clear(&self, clearing: Clearing) -> Result<(), Fault> {
        let refusal = self.forbidden(&clearing);
        let change = match self.book {
            Book::Options => None,
            _ => Some(Change::Clear),
        };
        match (refusal, is_missing(self.book)) {
            (Some(refusal), _) => Err(refusal.raise(&self.sitting)),
            (None, true) => Err(UNSUPPORTED),
            (None, false) => {
                self.sitting.attempt.draft(&clearing.into(), change);
                Ok(())
            }
        }
    }

    fn row(&self, value: Option<Bytes>) -> Operation<Vec<Row>> {
        ready(Ok(told(self.keys.begin().clone(), value))).boxed_local()
    }

    fn bare(&self, range: &KeyRange) -> Result<KeyRange, Fault> {
        let prefix = self.keys.begin().len();
        let (begin, end) = (range.begin().slice(prefix..), range.end().slice(prefix..));
        KeyRange::new(begin, end).map_err(Fault::genuine)
    }

    fn stretches(&self, stretches: Vec<Stretch>) -> Vec<Row> {
        let row = |stretch: Stretch| Row {
            key: [&self.keys.begin()[..], &stretch.begin].concat().into(),
            value: Bytes::from_static(match stretch.claim {
                Claim::Conflicting => b"1",
                Claim::Free => b"0",
            }),
        };
        stretches.into_iter().map(row).collect()
    }

    fn conflicts(&self, range: &KeyRange) -> Operation<Vec<Row>> {
        let (volume, bare) = (self.clone(), self.bare(range));
        async move {
            let (attempt, range) = (&volume.sitting.attempt, bare?);
            let stretches = match volume.book {
                Book::ReadConflicts => {
                    attempt.reads_finished().await?;
                    attempt.read_conflicts(&range)
                }
                Book::WriteConflicts => attempt.write_conflicts(&range)?,
                _ => listed(attempt.conflicts(), &range),
            };
            Ok(volume.stretches(stretches))
        }
        .boxed_local()
    }

    fn trace(&self, key: Bytes, value: &Bytes) -> Result<(), Fault> {
        let (sitting, attempt) = (&self.sitting, &self.sitting.attempt);
        let span = attempt.span();
        let name = &key[self.keys.begin().len()..];
        let stage = match attempt.size() > 0 {
            true => Tracing::TooLate,
            false => Tracing::named(name, value),
        };
        match stage {
            Tracing::TooLate => {
                let command = "configure trace";
                let refusal = Refusal::of(command, "tracing options must be set first");
                Session::complain(sitting, refusal.text());
                attempt.draft(&KeyRange::single(key), Some(Change::Clear));
                Ok(())
            }
            Tracing::Trace(trace) => {
                attempt.trace_as(SpanContext { trace, ..span });
                Ok(())
            }
            Tracing::Token(token) => {
                attempt.trace_as(SpanContext {
                    trace: span.trace,
                    span: token,
                    flags: 0,
                });
                Ok(())
            }
            Tracing::Malformed => Err(Fault::INTERNAL),
            Tracing::NoToken => {
                let command = "configure trace token";
                Err(Refusal::of(command, "token must be set to true/false").raise(sitting))
            }
            Tracing::Unknown => Ok(()),
        }
    }

    fn span(&self, range: &KeyRange) -> Vec<Row> {
        let span = self.sitting.attempt.span();
        let row = |name: &str, value: String| Row {
            key: [&self.keys.begin()[..], name.as_bytes()].concat().into(),
            value: value.into(),
        };
        let rows = [
            row(TOKEN, span.span.to_string()),
            row(TRACE, span.trace.to_string()),
        ];
        let rows = rows.into_iter().filter(|row| range.contains(&row.key));
        rows.collect()
    }

    fn identity(&self) -> Operation<Vec<Row>> {
        let (database, key) = (self.sitting.database(), self.keys.begin().clone());
        async move {
            database.connected().await?;
            let identity = database.directory().map(|known| known.cluster_id);
            Ok(told(key, identity.map(|id| id.to_string().into())))
        }
        .boxed_local()
    }

    fn told(&self, range: &KeyRange) -> Operation<Vec<Row>> {
        let sitting = &self.sitting;
        let record = sitting.attempt.database().record();
        match self.book {
            Book::ErrorMessage => self.row(sitting.attempt.refusal()),
            Book::ClusterFilePath => self.row(Some(match record.origin() {
                Origin::Memory => Bytes::new(),
                Origin::File(path) => path.to_string_lossy().into_owned().into(),
            })),
            Book::ConnectionString => self.row(Some(record.cluster().connection())),
            Book::ClusterId => self.identity(),
            Book::Status => {
                let key = self.keys.begin().clone();
                let status = sitting.status();
                status
                    .map_ok(|status| told(key, Some(status)))
                    .boxed_local()
            }
            Book::ConflictingKeys | Book::ReadConflicts | Book::WriteConflicts => {
                self.conflicts(range)
            }
            Book::Tracing => ready(Ok(self.span(range))).boxed_local(),
            Book::ActorProfiler => ready(Ok(Vec::new())).boxed_local(),
            _ => ready(Err(UNSUPPORTED)).boxed_local(),
        }
    }
}

impl Shelved for Volume {
    fn range(&self) -> KeyRange {
        self.keys.clone()
    }

    fn source(&self) -> Source {
        match self.book {
            Book::ShardMetrics | Book::HealthMetrics | Book::ExclusionInProgress => Source::Remote,
            _ => Source::Local,
        }
    }

    fn tenancy(&self) -> Tenancy {
        match self.book {
            Book::ReadConflicts
            | Book::WriteConflicts
            | Book::ConflictingKeys
            | Book::ErrorMessage
            | Book::Status
            | Book::ClusterFilePath
            | Book::ConnectionString
            | Book::ClusterId => Tenancy::Supported,
            _ => Tenancy::Refused,
        }
    }

    fn read(&self, range: &KeyRange, limits: Limits) -> Operation<Vec<Row>> {
        match ported(self.book) {
            None if self.book == Book::Tenants => {
                let rows = limits.rows.unwrap_or(TOO_MANY) as usize;
                tenants::read(self.sitting.transaction(), range.clone(), rows).boxed_local()
            }
            None => self.told(range),
            Some(module) => {
                let (sitting, range) = (self.sitting.clone(), range.clone());
                async move {
                    if matches!(module, Module::GlobalConfiguration | Module::Profiling) {
                        sitting.attempt.database().settings_known().await?;
                    }
                    module::read(module, sitting, range).await
                }
                .boxed_local()
            }
        }
    }
}

impl Writer for Volume {
    fn commit(&self) -> Operation<Option<Bytes>> {
        match ported(self.book) {
            None if self.book == Book::Tenants => {
                let (sitting, drafts) = (self.sitting.clone(), self.sitting.drafts(&self.keys));
                let tuning = self.sitting.attempt.database().tuning();
                let bounds = Bounds {
                    tenants: tuning.tenant_limits(),
                    most_removed: tuning.most_rows as usize,
                };
                tenants::commit(sitting, self.sitting.transaction(), drafts, bounds)
                    .map_ok(|()| None)
                    .boxed_local()
            }
            None if self.book == Book::Tracing => {
                let refused = Fault::genuine(ErrorCode::SPECIAL_KEYS_API_FAILURE);
                ready(Err(refused)).boxed_local()
            }
            None => ready(Err(UNSUPPORTED)).boxed_local(),
            Some(module) => module::commit(module, self.sitting.clone())
                .map_ok(|refusal| refusal.map(|refusal| Bytes::copy_from_slice(refusal.text())))
                .boxed_local(),
        }
    }
}
