use std::{ffi::CStr, future::pending, rc::Rc};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, selector::KeySelector, version::Version};
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
};
use futures::future::try_join_all;

use crate::{
    database::{Database, Isolation, Privilege, Selection, Transaction},
    identity::{Id, describe},
    jobs::Job,
    keyspace::{SERVER_LIST, SERVER_TAGS, all_under, owned_by},
    lease::Lease,
    placement::{Holding, Naming, TagBook},
    reasons::{BROKEN_PROMISE, TIMED_OUT},
    records::{Checkpoint, MoveRecord, Retired},
    region_map::{Boundary, Portion},
    tuning::Switch,
};

const WARNING_INTERVAL: f64 = 600.0;
const KNOWN_MOVES: std::ops::Range<i64> = 0..3;
const SHIPPED_MOVES: std::ops::Range<i64> = 1..3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Readiness {
    Now,
    Fetching,
    Readable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Stage {
    Starting,
    Finishing,
    Clearing,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct MoveRules {
    pub naming: Naming,
    pub range_rows: i32,
    pub range_bytes: i32,
    pub shard_rows: i32,
    pub shard_bytes: i32,
    pub audit_rows: i32,
    pub audit_bytes: i32,
    pub audit_retries: i32,
    pub audits_before: Switch,
    pub audits_after: Switch,
    pub encoded_locations: Switch,
    pub added_sources: f64,
    pub ready_pause: f64,
    pub ready_timeout: f64,
    pub twin_patience: f64,
    pub removal_pause: f64,
    pub tag_skips: i32,
    pub mirrored_twins: Switch,
    pub source_rows: i32,
    pub enabled_pause: f64,
    pub lease_pause: f64,
    pub move_severity: i32,
}

#[derive(Clone)]
pub struct Shipment {
    pub keys: KeyRange,
    pub team: Rc<[Id]>,
    pub healthy: Rc<[Id]>,
    pub lease: Lease,
    pub remote: Switch,
}

pub trait Mover: Hosted {
    type Database: Database;
    type Server: Clone + 'static;
    type Permit: 'static;

    fn database(&self) -> &Self::Database;
    fn rules(&self) -> &MoveRules;
    fn trace(&self) -> Id;
    fn is_enabled(&self) -> bool;
    fn random_id(&self) -> Id;
    fn interval_id(&self) -> Id;
    fn random_bits(&self) -> u64;
    fn permit(&self, stage: Stage) -> Operation<Self::Permit>;
    fn server(&self, listing: &Bytes) -> Result<Self::Server, Fault>;
    fn server_id(&self, server: &Self::Server) -> Id;
    fn load_twins(&self, transaction: &<Self::Database as Database>::Transaction) -> Operation<()>;
    fn twin(&self, server: Id) -> Option<Self::Server>;
    fn shard_version(
        &self,
        server: &Self::Server,
        keys: &KeyRange,
        readiness: Readiness,
    ) -> Operation<Version>;
    fn probe(&self, server: &Self::Server, keys: &KeyRange) -> Operation<Option<Version>>;
    fn announce(&self);
    fn encode_move(&self, record: &MoveRecord) -> Bytes;
    fn decode_move(&self, value: &Bytes) -> Result<MoveRecord, Fault>;
    fn encode_checkpoint(&self, checkpoint: &Checkpoint) -> Bytes;
    fn retire_checkpoint(&self, value: &Bytes) -> Result<Retired, Fault>;
    fn halt_distribution(&self) -> Operation<()>;
    fn twin_entry(&self, server: Id, twin: Id) -> Boundary;
    fn metadata_entry(&self, server: Id) -> Boundary;
    fn metadata_key(&self, server: Id) -> Bytes;
    fn hashed_order(&self, servers: &[Id]) -> Vec<Id>;
}

impl MoveRules {
    pub fn move_severity(&self) -> Severity {
        Severity::from(self.move_severity)
    }

    pub fn portion(&self) -> Portion {
        Portion {
            rows: self.range_rows,
            bytes: self.range_bytes,
        }
    }

    pub fn shard_portion(&self) -> Portion {
        Portion {
            rows: self.shard_rows,
            bytes: self.shard_bytes,
        }
    }

    pub fn audit_portion(&self) -> Portion {
        Portion {
            rows: self.audit_rows,
            bytes: self.audit_bytes,
        }
    }
}

pub fn start_attempt(transaction: &impl Transaction) {
    transaction.hurry(Priority::MOVE_KEYS);
    transaction.claim(Privilege::FirstInLine);
    transaction.claim(Privilege::ChangeSystemKeys);
}

pub async fn tag_book<M: Mover>(
    mover: &M,
    transaction: &impl Transaction,
) -> Result<TagBook, Fault> {
    let rows = transaction
        .select(&everything(SERVER_TAGS, Isolation::Serializable))
        .await?;
    Ok(TagBook::new(mover.rules().naming, rows.complete()))
}

pub fn everything(prefix: &'static [u8], isolation: Isolation) -> Selection {
    let range = all_under(prefix);
    Selection {
        begin: KeySelector::first_at_or_after(range.begin().clone()),
        end: KeySelector::first_at_or_after(range.end().clone()),
        rows: None,
        bytes: None,
        isolation,
    }
}

pub async fn listings(
    transaction: &impl Transaction,
    servers: impl IntoIterator<Item = Id>,
) -> Result<Vec<Option<Bytes>>, Fault> {
    let keys = servers.into_iter().map(|id| owned_by(SERVER_LIST, id));
    try_join_all(keys.map(|key| transaction.get(&key))).await
}

pub fn report_failure<M: Mover>(mover: &M, event: Event, fault: Fault) {
    if fault.code != ErrorCode::OPERATION_CANCELLED {
        mover.report(event.because(fault));
    }
}

pub fn mention_move<M: Mover>(
    mover: &M,
    kind: &'static CStr,
    describe: impl FnOnce(Event) -> Event,
) {
    mover.mention(Event::new(mover.rules().move_severity(), kind), describe);
}

pub fn doubt_move(host: &impl Host, id: Id) {
    let kind = id.move_type();
    if !KNOWN_MOVES.contains(&kind) {
        host.report(
            Event::error(c"DecodeDataMoveIdInvalid")
                .unnamed()
                .detail(c"DataMoveID", id.to_string())
                .detail(c"DataMoveType", kind)
                .detail(c"Assigned", 1_i64)
                .detail(c"EmptyRange", 0_i64),
        );
    }
}

pub fn ships_checkpoints(host: &impl Host, id: Id) -> bool {
    doubt_move(host, id);
    SHIPPED_MOVES.contains(&id.move_type())
}

pub fn read_holding(host: &impl Host, value: &Bytes) -> Result<Holding, Fault> {
    let holding = Holding::decode(value)?;
    if let Holding::Located(id) = holding {
        doubt_move(host, id);
    }
    Ok(holding)
}

pub async fn shard_ready<M: Mover>(
    mover: M,
    server: M::Server,
    keys: KeyRange,
    least: Version,
    readiness: Readiness,
) -> Result<(), Fault> {
    let mut version = mover.shard_version(&server, &keys, readiness).await;
    while version.map_or(true, |version| version < least) {
        match version {
            Ok(_) => {
                let pause = mover.rules().ready_pause;
                mover.pause_about(pause, Priority::MOVE_KEYS).await?;
            }
            Err(fault) => {
                let event = Event::info(c"GetShardStateReadyError");
                report_failure(&mover, event.about(mover.server_id(&server)), fault);
                match fault.code {
                    TIMED_OUT => {}
                    BROKEN_PROMISE => pending().await,
                    _ => Err(fault)?,
                }
            }
        }
        version = mover.shard_version(&server, &keys, readiness).await;
    }
    Ok(())
}

pub fn warn_when_slow<M: Mover>(mover: &M, kind: &'static CStr, servers: &[Id]) -> Job {
    let (mover, servers, started) = (mover.clone(), describe(servers), mover.now());
    Job::start(async move {
        let mut elapsed = mover.pause(WARNING_INTERVAL, Priority::DEFAULT_DELAY).await;
        while elapsed.is_ok() {
            mover.report(
                Event::new(Severity::Alarm, kind)
                    .unnamed()
                    .detail(c"Duration", mover.now() - started)
                    .detail(c"Servers", servers.clone()),
            );
            elapsed = mover.pause(WARNING_INTERVAL, Priority::DEFAULT_DELAY).await;
        }
        elapsed
    })
}

pub struct Interval {
    kind: &'static CStr,
    pair: Id,
}

impl Interval {
    pub fn open(
        mover: &impl Mover,
        kind: &'static CStr,
        details: impl FnOnce(Event) -> Event,
    ) -> Self {
        let pair = mover.interval_id();
        let beginning = Event::new(Severity::Debug, kind).detail(c"BeginPair", pair);
        mover.report(details(beginning));
        Self { kind, pair }
    }

    pub fn ending(&self) -> Event {
        Event::new(Severity::Debug, self.kind).detail(c"EndPair", self.pair)
    }
}

struct Epitaph<M: Mover, F: Fn(Fault) -> Option<Event>> {
    mover: M,
    fault: Option<Fault>,
    failure: F,
}

impl<M: Mover, F: Fn(Fault) -> Option<Event>> Drop for Epitaph<M, F> {
    fn drop(&mut self) {
        self.fault
            .and_then(&self.failure)
            .into_iter()
            .for_each(|event| self.mover.report(event));
    }
}

pub async fn narrated<M: Mover, T>(
    mover: &M,
    failure: impl Fn(Fault) -> Option<Event>,
    work: impl Future<Output = Result<T, Fault>>,
) -> Result<T, Fault> {
    let mut epitaph = Epitaph {
        mover: mover.clone(),
        fault: Some(Fault::CANCELLED),
        failure,
    };
    let outcome = asserting(work).await;
    epitaph.fault = outcome.as_ref().err().copied();
    outcome
}
