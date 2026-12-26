use std::cell::RefCell;

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, select, try_join_all};

use crate::{
    actor::Actor,
    config::Ranges,
    database::{
        Attempt, Database, Dialect, Isolation, Privilege, Transaction, persevere, transact,
    },
    file::{
        depot::{ACCESS, Shop},
        logs::LATEST_VERSIONS,
        restoring::{
            moving::Moving,
            records::{check_lock, lock, unlock},
        },
        schema::Tally,
        status::BackupState,
        submission::merged,
    },
    keys::INVALID,
    replica::{
        erase_logs::erasure,
        mirror::{Mirror, read_source_version},
        records::{
            ADDED, ADDED_PREFIX, APPLIED_BEGIN, APPLIED_END, COPIED_LOGS, DESTINATION, DR_VERSION,
            FOLDER, LATEST_DR_VERSION, LOG, RANGE_VERSION_COUNT, RANGE_VERSIONS, RANGES, REMOVED,
            REMOVED_PREFIX, ReplicaRecords, STATE_TAG, STATUS, STOPS_WHEN_DONE, agent_space,
            set_status, version_at, version_in, version_value,
        },
        start::{Preparation, Start},
    },
    task_bucket::workshop::TransactionOf,
    trace::{Printable, blame, unsigned},
    uid::Uid,
    wire::Reader,
};

const DUPLICATE: Fault = Fault::genuine(ErrorCode(2311));
const UNNEEDED: Fault = Fault::genuine(ErrorCode(2312));
const NOT_EMPTY: Fault = Fault::genuine(ErrorCode(2370));
const NOT_COMMITTED: Fault = Fault::genuine(ErrorCode::NOT_COMMITTED);
const LEAST_COMMIT_VERSION: &[u8] = b"\xff/minRequiredCommitVersion";
const LAST: &[u8] = b"\xff\xff";
const PARTIAL_SECONDS: f64 = 30.0;
const URGENT_ACCESS: [Privilege; 3] = [
    Privilege::SystemKeys,
    Privilege::LockAware,
    Privilege::FirstProxy,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Awaited {
    Differential,
    Stopped,
    Started,
}

impl Awaited {
    fn is_met_by(self, state: BackupState) -> bool {
        let is_stopped = !state.is_runnable() || state == BackupState::PartiallyAborted;
        match self {
            Self::Started => state != BackupState::Submitted,
            Self::Stopped => is_stopped,
            Self::Differential => is_stopped || state == BackupState::Differential,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Course {
    UntilDone,
    Continuous,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Locking {
    Lock,
    CheckLock,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaSubmission {
    pub tag: Bytes,
    pub ranges: Vec<KeyRange>,
    pub course: Course,
    pub moving: Moving,
    pub locking: Locking,
    pub preparation: Preparation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Patience {
    Endless,
    Limited,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Generation {
    Legacy,
    Current,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Partners {
    Both,
    CopyOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Destination {
    Required,
    Optional,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Abort {
    pub tag: Bytes,
    pub patience: Patience,
    pub generation: Generation,
    pub partners: Partners,
    pub destination: Destination,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Switchover {
    pub tag: Bytes,
    pub ranges: Vec<KeyRange>,
    pub moving: Moving,
    pub scrutiny: Scrutiny,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scrutiny {
    CompareSites,
    Trust,
}

fn claim_access(transaction: &impl Transaction) -> Result<(), Fault> {
    ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))
}

async fn read(
    transaction: &impl Transaction,
    key: Bytes,
    isolation: Isolation,
) -> Result<Option<Bytes>, Fault> {
    claim_access(transaction)?;
    match isolation {
        Isolation::Serializable => transaction.get(&key).await,
        Isolation::Snapshot => transaction.glance(&key).await,
    }
}

fn job_in(value: Option<Bytes>) -> Result<Uid, Fault> {
    value.map_or(Ok(Uid::default()), |value| {
        Uid::read(&mut Reader::new(&value))
    })
}

fn tag_key(tag: &Bytes) -> Bytes {
    agent_space("tagname").pack(tag.clone())
}

pub async fn job_of(
    transaction: &impl Transaction,
    tag: &Bytes,
    isolation: Isolation,
) -> Result<Uid, Fault> {
    job_in(read(transaction, tag_key(tag), isolation).await?)
}

pub async fn destination_of(
    transaction: &impl Transaction,
    job: Uid,
    isolation: Isolation,
) -> Result<Uid, Fault> {
    let key = ReplicaRecords::of(job).setting(DESTINATION);
    job_in(read(transaction, key, isolation).await?)
}

pub async fn state_of(
    transaction: &impl Transaction,
    job: Uid,
    isolation: Isolation,
) -> Result<BackupState, Fault> {
    let key = ReplicaRecords::of(job).state(STATUS);
    let state = read(transaction, key, isolation).await?;
    Ok(state.map_or(BackupState::NeverRan, |text| BackupState::told(&text)))
}

async fn find_job(database: &impl Database, tag: &Bytes) -> Result<Uid, Fault> {
    transact(database, async |transaction| {
        job_of(transaction, tag, Isolation::Serializable).await
    })
    .await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Look {
    Again,
    Settled,
}

pub async fn wait_for_upgrade(
    host: &impl Host,
    database: &impl Database,
    tag: &Bytes,
) -> Result<(), Fault> {
    let records = ReplicaRecords::of(find_job(database, tag).await?);
    let key = records.setting(DR_VERSION);
    let log = Printable(&records.log).to_string();
    host.report(
        unsigned(Severity::Info, c"DRU_WatchLatestDrVersion")
            .detail(c"DrVersionKey", Printable(&key).to_string())
            .detail(c"LogUid", log.clone()),
    );
    let mut held = None;
    let mut look = Look::Again;
    while look == Look::Again {
        let transaction = held.insert(database.begin(Dialect::ReadsItsWrites));
        look = persevere(transaction, &ACCESS, async |transaction| {
            let version = transaction.get(&key).await?;
            let version = version
                .map(|version| Reader::new(&version).i32())
                .transpose()?;
            host.report(
                unsigned(Severity::Info, c"DRU_VersionCheck")
                    .detail(c"Current", i64::from(version.unwrap_or(-1)))
                    .detail(c"Expected", i64::from(LATEST_DR_VERSION))
                    .detail(c"LogUid", log.clone()),
            );
            match version == Some(LATEST_DR_VERSION) {
                true => Ok(Look::Settled),
                false => {
                    let changed = transaction.watch(&key);
                    transaction.commit().await?;
                    changed.await?;
                    Ok(Look::Again)
                }
            }
        })
        .await?;
    }
    Ok(())
}

pub async fn wait_for_replica(
    database: &impl Database,
    tag: &Bytes,
    awaited: Awaited,
) -> Result<BackupState, Fault> {
    let job = find_job(database, tag).await?;
    let mut held = None;
    let mut reached = None;
    while reached.is_none() {
        let transaction = held.insert(database.begin(Dialect::ReadsItsWrites));
        claim_access(transaction)?;
        reached = match Attempt::on(transaction)
            .settle(observe(transaction, job, awaited))
            .await
        {
            Ok(reached) => reached,
            Err(fault) => {
                transaction.recover(fault).await?;
                None
            }
        };
    }
    reached.ok_or_else(|| Fault::violated("a finished wait has a state"))
}

async fn observe(
    transaction: &impl Transaction,
    job: Uid,
    awaited: Awaited,
) -> Result<Option<BackupState>, Fault> {
    let state = state_of(transaction, job, Isolation::Serializable).await?;
    match awaited.is_met_by(state) {
        true => Ok(Some(state)),
        false => {
            let changed = transaction.watch(&ReplicaRecords::of(job).state(STATUS));
            transaction.commit().await?;
            changed.await?;
            Ok(None)
        }
    }
}

pub async fn submit_replica<M: Mirror>(
    shop: &Shop<M>,
    transaction: &TransactionOf<M>,
    submission: &ReplicaSubmission,
) -> Result<(), Fault> {
    let created = shop.depot.unique_id();
    let previous = job_of(transaction, &submission.tag, Isolation::Serializable).await?;
    URGENT_ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let state = state_of(transaction, previous, Isolation::Serializable).await?;
    match state.is_runnable() {
        true => Err(DUPLICATE),
        false => {
            let job = match previous.is_valid() {
                true => previous,
                false => created,
            };
            submit_job(shop, transaction, submission, job).await
        }
    }
}

async fn submit_job<M: Mirror>(
    shop: &Shop<M>,
    transaction: &TransactionOf<M>,
    submission: &ReplicaSubmission,
    job: Uid,
) -> Result<(), Fault> {
    let records = ReplicaRecords::of(job);
    let latest = version_at(transaction, &records.state(FOLDER)).await?;
    let folder = latest.map_or(Version(0), |Version(latest)| Version(latest + 1));
    let folder = Bytes::copy_from_slice(&version_value(folder));
    let ranges = merged(shop, &submission.ranges)?;
    prepare(transaction, submission, &ranges).await?;
    let start = Start {
        folder,
        added: submission.moving.added.clone(),
        removed: submission.moving.removed.clone(),
        ranges: ranges.listed(),
        tag: submission.tag.clone(),
        preparation: submission.preparation,
        records: records.clone(),
    };
    record(transaction, submission, &start)?;
    let read_at = match submission.preparation {
        Preparation::None => read_source_version(shop)?.await?,
        Preparation::Verify | Preparation::Clear => INVALID,
    };
    let map = records.under(RANGE_VERSIONS);
    transaction.set(&map, &version_value(read_at))?;
    start.order().send(shop, transaction).await?;
    match submission.locking {
        Locking::Lock => lock(transaction, job).await?,
        Locking::CheckLock => check_lock(transaction, job).await?,
    }
    shop.host().report(
        unsigned(Severity::Info, c"DBA_Submit")
            .detail(c"LogUid", job)
            .detail(c"Lock", i64::from(submission.locking == Locking::Lock))
            .detail(c"LogUID", Printable(&records.log).to_string())
            .detail(c"Tag", Printable(&submission.tag).to_string())
            .detail(c"Key", Printable(&records.state(FOLDER)).to_string())
            .detail(c"MapPrefix", Printable(&map).to_string()),
    );
    Ok(())
}

async fn prepare(
    transaction: &impl Transaction,
    submission: &ReplicaSubmission,
    ranges: &Ranges,
) -> Result<(), Fault> {
    let copies = ranges
        .0
        .iter()
        .map(|range| {
            let [begin, end] = [range.begin(), range.end()].map(|key| submission.moving.moved(key));
            KeyRange::new(begin?, end?).map_err(Fault::genuine)
        })
        .collect::<Result<Vec<_>, Fault>>()?;
    match submission.preparation {
        Preparation::None => Ok(()),
        Preparation::Clear => copies.iter().try_for_each(|copy| transaction.clear(copy)),
        Preparation::Verify => {
            let found = try_join_all(copies.iter().map(|copy| transaction.scan(copy, 1))).await?;
            match found.into_iter().all(|rows| Vec::from(rows).is_empty()) {
                true => Ok(()),
                false => Err(NOT_EMPTY),
            }
        }
    }
}

fn record(
    transaction: &impl Transaction,
    submission: &ReplicaSubmission,
    start: &Start,
) -> Result<(), Fault> {
    let records = &start.records;
    [
        records.config().range(),
        records.states().range(),
        agent_space("errors").range(),
    ]
    .iter()
    .try_for_each(|range| transaction.clear(range))?;
    transaction.set(&tag_key(&submission.tag), &records.log)?;
    transaction.clear(&records.tallies().range())?;
    [
        (
            records.setting(DR_VERSION),
            &LATEST_DR_VERSION.to_le_bytes()[..],
        ),
        (records.setting(ADDED), &start.added),
        (records.setting(REMOVED), &start.removed),
        (records.state(STATE_TAG), &start.tag),
        (records.setting(LOG), &records.log),
        (records.setting(FOLDER), &start.folder),
        (records.state(FOLDER), &start.folder),
        (records.setting(RANGES), &start.ranges),
        (
            records.state(STATUS),
            BackupState::Submitted.text().as_bytes(),
        ),
    ]
    .iter()
    .try_for_each(|(key, value)| transaction.set(key, value))?;
    match submission.course {
        Course::UntilDone => transaction.set(&records.setting(STOPS_WHEN_DONE), b"")?,
        Course::Continuous => {}
    }
    transaction.set(&records.under(ADDED_PREFIX), &start.added)?;
    transaction.set(&records.under(REMOVED_PREFIX), &start.removed)?;
    transaction.set(&records.under(RANGE_VERSION_COUNT), &0_i64.to_le_bytes())?;
    let map = records.under(RANGE_VERSIONS);
    let map_end = [map.as_ref(), LAST].concat().into();
    transaction.clear(&KeyRange::new(map, map_end).map_err(Fault::genuine)?)
}

pub async fn unlock_replica(
    host: &impl Host,
    transaction: &impl Transaction,
    tag: &Bytes,
) -> Result<(), Fault> {
    let job = job_of(transaction, tag, Isolation::Serializable).await?;
    unlock(transaction, job).await?;
    host.report(unsigned(Severity::Info, c"DBA_Unlock").detail(c"Tag", Printable(tag).to_string()));
    Ok(())
}

pub async fn discontinue_replica(
    host: &impl Host,
    transaction: &impl Transaction,
    tag: &Bytes,
) -> Result<(), Fault> {
    transaction.claim(Privilege::LockAware)?;
    let job = job_of(transaction, tag, Isolation::Serializable).await?;
    let state = state_of(transaction, job, Isolation::Serializable).await?;
    host.report(unsigned(Severity::Info, c"DBA_Discontinue").detail(c"Status", state as i64));
    let stops = ReplicaRecords::of(job).setting(STOPS_WHEN_DONE);
    match state.is_runnable() {
        false => Err(UNNEEDED),
        true => match transaction.get(&stops).await? {
            Some(_) => Err(DUPLICATE),
            None => {
                claim_access(transaction)?;
                transaction.set(&stops, b"")
            }
        },
    }
}

struct Limit(Option<Actor<()>>);

impl Limit {
    fn starting_now(host: &impl Host, patience: Patience) -> Self {
        Self(match patience {
            Patience::Endless => None,
            Patience::Limited => Some(Actor::launch(
                host.pause(PARTIAL_SECONDS, Priority::DEFAULT_DELAY),
            )),
        })
    }

    async fn keep<T>(
        &self,
        work: impl Future<Output = Result<T, Fault>>,
    ) -> Result<Option<T>, Fault> {
        match &self.0 {
            None => work.await.map(Some),
            Some(timer) => match select(Box::pin(work), timer.promised()).await {
                Either::Left((done, _)) => {
                    let done = done?;
                    Ok(timer.outcome().is_none().then_some(done))
                }
                Either::Right((expired, _)) => expired.map(|()| None),
            },
        }
    }
}

enum Cleanup {
    Finished,
    Expired,
}

struct Aborted {
    records: ReplicaRecords,
    destination: Bytes,
    folder: Bytes,
}

pub async fn abort_replica<M: Mirror>(
    shop: &Shop<M>,
    database: &M::Database,
    abort: &Abort,
) -> Result<(), Fault> {
    let begin = || database.begin(Dialect::ReadsItsWrites);
    let mut held = Some(begin());
    let aborted = halt(shop, held.get_or_insert_with(begin), abort).await?;
    raise_version(shop.host(), held.insert(begin()), &aborted.records).await?;
    let source;
    let cleanup = match abort.partners {
        Partners::CopyOnly => Cleanup::Finished,
        Partners::Both => {
            let limit = Limit::starting_now(shop.host(), abort.patience);
            source = shop.depot.source().begin(Dialect::ReadsItsWrites);
            persevere(&source, &ACCESS, async |transaction| {
                clean_source(shop, transaction, abort.generation, &aborted, &limit).await
            })
            .await?
        }
    };
    match cleanup {
        Cleanup::Expired => Ok(()),
        Cleanup::Finished => conclude(held.insert(begin()), &aborted.records).await,
    }
}

async fn halt<M: Mirror>(
    shop: &Shop<M>,
    transaction: &TransactionOf<M>,
    abort: &Abort,
) -> Result<Aborted, Fault> {
    let known = RefCell::new(Bytes::new());
    let work = async || {
        URGENT_ACCESS
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        halt_once(shop, transaction, abort, &known).await
    };
    let attempt = || Attempt::on(transaction).settle(work());
    let mut halted = attempt().await;
    while let Err(fault) = halted {
        blame(
            shop.host(),
            unsigned(Severity::Info, c"DBA_AbortError"),
            fault,
        );
        transaction.recover(fault).await?;
        halted = attempt().await;
    }
    halted
}

async fn halt_once<M: Mirror>(
    shop: &Shop<M>,
    transaction: &TransactionOf<M>,
    abort: &Abort,
    known: &RefCell<Bytes>,
) -> Result<Aborted, Fault> {
    let job = job_of(transaction, &abort.tag, Isolation::Serializable).await?;
    let records = ReplicaRecords::of(job);
    let (state, destination) = futures::try_join!(
        state_of(transaction, job, Isolation::Serializable),
        destination_of(transaction, job, Isolation::Serializable),
    )?;
    match (
        state.is_runnable(),
        destination.is_valid(),
        abort.destination,
    ) {
        (false, _, _) => Err(UNNEEDED)?,
        (true, true, _) => {
            known.replace(destination.bytes());
        }
        (true, false, Destination::Required) if known.borrow().is_empty() => Err(NOT_COMMITTED)?,
        (true, false, _) => {}
    }
    let folder = transaction.get(&records.state(FOLDER)).await?;
    let folder = folder.ok_or_else(|| Fault::violated("a running replica has a folder"))?;
    transaction.clear(&records.config().range())?;
    transaction.clear(&KeyRange::single(records.under(APPLIED_END)))?;
    transaction.clear(&KeyRange::starting_with(records.under(COPIED_LOGS)))?;
    set_status(
        transaction,
        &records.state(STATUS),
        BackupState::PartiallyAborted,
    )?;
    transaction.commit().await?;
    shop.host().report(
        unsigned(Severity::Info, c"DBA_Abort")
            .detail(c"CommitVersion", transaction.committed_version().0),
    );
    Ok(Aborted {
        records,
        destination: known.borrow().clone(),
        folder,
    })
}

async fn raise_version(
    host: &impl Host,
    transaction: &impl Transaction,
    records: &ReplicaRecords,
) -> Result<(), Fault> {
    persevere(transaction, &URGENT_ACCESS, async |transaction| {
        let applied = version_at(transaction, &records.under(APPLIED_BEGIN)).await?;
        if let Some(applied) = applied {
            let current = transaction.read_version().await?;
            host.report(
                unsigned(Severity::Info, c"DBA_AbortVersionUpgrade")
                    .detail(c"Src", applied.0)
                    .detail(c"Dest", current.0),
            );
            match current <= applied {
                true => require_version_after(transaction, applied)?,
                false => transaction
                    .guard_writes(&KeyRange::single(Bytes::from_static(LEAST_COMMIT_VERSION)))?,
            }
        }
        transaction.commit().await
    })
    .await
}

fn require_version_after(transaction: &impl Transaction, version: Version) -> Result<(), Fault> {
    transaction.set(LEAST_COMMIT_VERSION, &version_value(Version(version.0 + 1)))
}

async fn clean_source<M: Mirror>(
    shop: &Shop<M>,
    transaction: &TransactionOf<M>,
    generation: Generation,
    aborted: &Aborted,
    limit: &Limit,
) -> Result<Cleanup, Fault> {
    let records = &aborted.records;
    let folder = records.source_state(FOLDER);
    match limit.keep(transaction.get(&folder)).await? {
        None => Ok(Cleanup::Expired),
        Some(latest) => {
            let latest = latest.as_deref().map(version_in).transpose()?;
            let own = version_in(&aborted.folder)?;
            let is_replaced = latest.is_some_and(|latest| latest > own);
            match (is_replaced, generation) {
                (true, _) | (false, Generation::Legacy) => Ok(Cleanup::Finished),
                (false, Generation::Current) => {
                    erase_source(shop, transaction, aborted, limit).await
                }
            }
        }
    }
}

async fn erase_source<M: Mirror>(
    shop: &Shop<M>,
    transaction: &TransactionOf<M>,
    aborted: &Aborted,
    limit: &Limit,
) -> Result<Cleanup, Fault> {
    let Aborted {
        records,
        destination,
        folder,
    } = aborted;
    let latest = [LATEST_VERSIONS, destination, &records.log].concat();
    match limit.keep(transaction.get(&latest)).await? {
        None => Ok(Cleanup::Expired),
        Some(None) => Ok(Cleanup::Finished),
        Some(Some(_)) => {
            let status = agent_space("source_states").pack(STATUS.as_bytes());
            set_status(transaction, &status, BackupState::PartiallyAborted)?;
            transaction.set(&records.source_state(FOLDER), folder)?;
            let erasure = erasure(shop, &records.log, destination, None);
            let erased = limit
                .keep(erasure.perform(shop.host(), transaction))
                .await?;
            let committed = match erased {
                None => None,
                Some(()) => limit.keep(transaction.commit()).await?,
            };
            Ok(committed.map_or(Cleanup::Expired, |()| Cleanup::Finished))
        }
    }
}

async fn conclude(transaction: &impl Transaction, records: &ReplicaRecords) -> Result<(), Fault> {
    persevere(transaction, &ACCESS, async |transaction| match transaction
        .get(&records.setting(FOLDER))
        .await?
    {
        Some(_) => Ok(()),
        None => {
            set_status(transaction, &records.state(STATUS), BackupState::Aborted)?;
            transaction.commit().await
        }
    })
    .await
}

pub async fn switch_over<M: Mirror>(
    shop: &Shop<M>,
    reversed: &Shop<M>,
    switchover: &Switchover,
) -> Result<(), Fault> {
    let (source, copy) = (shop.depot.source(), reversed.depot.source());
    let (host, tag) = (shop.host(), &switchover.tag);
    let note = |event| host.report(unsigned(Severity::Info, event));
    [
        Dialect::Native,
        Dialect::ReadsItsWrites,
        Dialect::ReadsItsWrites,
    ]
    .into_iter()
    .for_each(|dialect| source.discard_unbound(dialect));
    let copied = find_job(&copy, tag).await?;
    let state = transact(&copy, async |transaction| {
        state_of(transaction, copied, Isolation::Serializable).await
    })
    .await?;
    host.report(unsigned(Severity::Info, c"DBA_SwitchoverStart").detail(c"Status", state as i64));
    match state {
        BackupState::Differential | BackupState::Completed => {}
        _ => Err(DUPLICATE)?,
    }
    match switchover.scrutiny {
        Scrutiny::Trust => {}
        Scrutiny::CompareSites => shop.depot.compare_sites(&copy, tag).await?,
    }
    let created = shop.depot.unique_id();
    let previous = find_job(&source, tag).await?;
    let job = match previous.is_valid() {
        true => previous,
        false => created,
    };
    let locking = source.begin(Dialect::Native);
    let locked_at = persevere(&locking, &[], async |transaction| {
        lock(transaction, job).await?;
        transaction.set(&tag_key(tag), &job.bytes())?;
        transaction.commit().await?;
        Ok(transaction.committed_version())
    })
    .await?;
    host.report(unsigned(Severity::Info, c"DBA_SwitchoverLocked").detail(c"Version", locked_at.0));
    let following = copy.begin(Dialect::ReadsItsWrites);
    let mut look = Look::Again;
    while look == Look::Again {
        look = persevere(&following, &ACCESS, async |transaction| {
            follow(host, transaction, copied, locked_at).await
        })
        .await?;
    }
    note(c"DBA_SwitchoverReady");
    let discontinued = transact(&copy, async |transaction| {
        discontinue_replica(host, transaction, tag).await
    })
    .await;
    forgive(discontinued, &[DUPLICATE, UNNEEDED])?;
    wait_for_replica(&copy, tag, Awaited::Stopped).await?;
    note(c"DBA_SwitchoverStopped");
    let raising = copy.begin(Dialect::ReadsItsWrites);
    let mut look = Look::Again;
    while look == Look::Again {
        look = persevere(&raising, &ACCESS, async |transaction| {
            raise_copy(host, transaction, locked_at).await
        })
        .await?;
    }
    note(c"DBA_SwitchoverVersionUpgraded");
    let submission = ReplicaSubmission {
        tag: tag.clone(),
        ranges: switchover.ranges.clone(),
        course: Course::Continuous,
        moving: switchover.moving.clone(),
        locking: Locking::Lock,
        preparation: Preparation::None,
    };
    let submitted = transact(&source, async |transaction| {
        submit_replica(reversed, transaction, &submission).await
    })
    .await;
    forgive(submitted, &[DUPLICATE])?;
    note(c"DBA_SwitchoverSubmitted");
    wait_for_replica(&source, tag, Awaited::Started).await?;
    note(c"DBA_SwitchoverStarted");
    transact(&copy, async |transaction| {
        unlock_replica(host, transaction, tag).await
    })
    .await?;
    note(c"DBA_SwitchoverUnlocked");
    Ok(())
}

fn forgive(outcome: Result<(), Fault>, expected: &[Fault]) -> Result<(), Fault> {
    match outcome {
        Err(fault) if !expected.iter().any(|known| known.code == fault.code) => Err(fault),
        _ => Ok(()),
    }
}

async fn follow(
    host: &impl Host,
    transaction: &impl Transaction,
    copied: Uid,
    locked_at: Version,
) -> Result<Look, Fault> {
    let records = ReplicaRecords::of(copied);
    let folder = transaction.get(&records.state(FOLDER)).await?;
    let shown = folder
        .as_ref()
        .map_or("[not set]".into(), |folder| Printable(folder).to_string());
    host.report(
        unsigned(Severity::Info, c"DBA_SwitchoverBackupUID")
            .detail(c"Uid", shown)
            .detail(c"Key", Printable(&records.state(FOLDER)).to_string()),
    );
    folder.ok_or(DUPLICATE)?;
    let applied_key = records.under(APPLIED_BEGIN);
    let applied = version_at(transaction, &applied_key).await?;
    host.report(
        unsigned(Severity::Info, c"DBA_SwitchoverVersion")
            .detail(c"Version", applied.map_or(0, |applied| applied.0)),
    );
    match applied.is_some_and(|applied| applied >= locked_at) {
        true => Ok(Look::Settled),
        false => {
            let changed: Operation<()> = transaction.watch(&applied_key);
            transaction.commit().await?;
            changed.await?;
            transaction.reset()?;
            Ok(Look::Again)
        }
    }
}

async fn raise_copy(
    host: &impl Host,
    transaction: &impl Transaction,
    locked_at: Version,
) -> Result<Look, Fault> {
    let current = transaction.read_version().await?;
    host.report(
        unsigned(Severity::Info, c"DBA_SwitchoverVersionUpgrade")
            .detail(c"Src", locked_at.0)
            .detail(c"Dest", current.0),
    );
    match current <= locked_at {
        false => Ok(Look::Settled),
        true => {
            require_version_after(transaction, locked_at)?;
            transaction.commit().await?;
            Ok(Look::Again)
        }
    }
}

pub async fn written_bytes(transaction: &impl Transaction, tally: Tally) -> Result<i64, Fault> {
    tally.get(transaction).await.map(Option::unwrap_or_default)
}
