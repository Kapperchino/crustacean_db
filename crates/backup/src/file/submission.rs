use crate::file::start::order_start;
use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use crate::{
    config::Ranges,
    database::{Privilege, Transaction},
    deadline::within,
    file::{
        depot::{ACCESS, Archive, Completion, Depot, Keeper, Shop},
        logs::LATEST_VERSIONS,
        records::{BACKUP_AGENT, BackupRecords, Claim, Standing, claim_of},
        schema::Property,
        shared_stream::SharedStream,
        status::BackupState,
    },
    local_time::Timestamp,
    subspace::Subspace,
    task_bucket::workshop::TransactionOf,
    trace::{Printable, unsigned},
    uid::Uid,
};

const LOCAL: &[u8] = b"file://";
const CREATION_SECONDS: f64 = 30.0;
const FAILED: Fault = Fault::genuine(ErrorCode(2300));
const DUPLICATE: Fault = Fault::genuine(ErrorCode(2311));

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Course {
    UntilDone,
    Continuous,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogSource {
    Agents,
    Workers,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope {
    Complete,
    LogsOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Secrecy {
    Encrypted,
    Plain,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Place {
    pub url: Bytes,
    pub proxy: Option<Bytes>,
    pub key_file: Option<Bytes>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Founded {
    pub described: Bytes,
    pub at: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Submission {
    pub tag: Bytes,
    pub place: Place,
    pub first_interval_seconds: i64,
    pub interval_seconds: i64,
    pub ranges: Vec<KeyRange>,
    pub course: Course,
    pub logs: LogSource,
    pub scope: Scope,
    pub secrecy: Secrecy,
}

pub async fn submit_backup<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    submission: &Submission,
) -> Result<(), Fault> {
    ACCESS
        .into_iter()
        .chain([Privilege::FirstProxy])
        .try_for_each(|privilege| transaction.claim(privilege))?;
    announce(shop, submission);
    let claim = claim_of(BACKUP_AGENT, &submission.tag);
    let claimed = claim_of(BACKUP_AGENT, &submission.tag);
    if let Some(previous) = claimed.get(transaction).await? {
        retire(shop, transaction, previous.job).await?;
    }
    let records = BackupRecords::of(shop.depot.unique_id());
    let founded = found(shop, &submission.place).await?;
    follow_last_backup(shop, transaction, &founded.at).await?;
    let Ranges(ranges) = merged(shop, &submission.ranges)?;
    records.0.clear(transaction)?;
    let destination = choose_destination(shop, transaction, &records, &ranges).await?;
    let Version(now) = transaction.read_version().await?;
    let subscriber = [LATEST_VERSIONS, &destination, &records.job().bytes()].concat();
    transaction.set(&subscriber, &now.to_le_bytes())?;
    records.destination().set(transaction, &destination)?;
    claim.set(
        transaction,
        &Claim {
            job: records.job(),
            standing: Standing::Active,
        },
    )?;
    last_backup().set(transaction, &founded.at)?;
    record(
        shop,
        transaction,
        &records,
        submission,
        &founded,
        &Ranges(ranges),
    )?;
    let completion = Completion::Signalling(Bytes::new());
    order_start(shop, transaction, &records, completion)
        .await
        .map(|_| ())
}

async fn found<D: Depot>(shop: &Shop<D>, place: &Place) -> Result<Founded, Fault> {
    let at = Timestamp(shop.host().now()).to_string();
    let place = match place.url.starts_with(LOCAL) {
        true => Place {
            url: folder_within(&place.url, &format!("backup-{at}")),
            ..place.clone()
        },
        false => place.clone(),
    };
    let archive = shop.depot.open(&place)?;
    within(shop.host(), CREATION_SECONDS, archive.create())
        .await
        .map_err(|fault| {
            let reason = shop.depot.explain(fault);
            eprintln!("ERROR: Could not create backup container: {reason}");
            FAILED
        })?;
    Ok(Founded {
        described: archive.description(),
        at: at.into(),
    })
}

fn folder_within(url: &[u8], name: &str) -> Bytes {
    let end = url.iter().rposition(|byte| *byte != b'/');
    let parent = &url[..end.map_or(0, |end| end + 1)];
    [parent, b"/", name.as_bytes()].concat().into()
}

pub fn merged<D: Keeper>(shop: &Shop<D>, ranges: &[KeyRange]) -> Result<Ranges, Fault> {
    let merged = Ranges::merged(ranges)?;
    match shop.host().scrutinizes() && !merged.is_apart() {
        true => Err(Fault::violated("equal neighbours were coalesced")),
        false => Ok(merged),
    }
}

fn announce<D: Depot>(shop: &Shop<D>, submission: &Submission) {
    let tag = String::from_utf8_lossy(&submission.tag).into_owned();
    shop.host().report(
        unsigned(Severity::Info, c"FBA_SubmitBackup")
            .detail(c"TagName", tag)
            .detail(
                c"StopWhenDone",
                i64::from(submission.course == Course::UntilDone),
            )
            .detail(
                c"UsePartitionedLog",
                i64::from(submission.logs == LogSource::Workers),
            )
            .detail(
                c"OutContainer",
                String::from_utf8_lossy(&submission.place.url).into_owned(),
            ),
    );
}

async fn retire<D: Depot>(
    _shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    job: Uid,
) -> Result<(), Fault> {
    let previous = BackupRecords::of(job);
    let state = previous.state().get(transaction).await?;
    match state.is_some_and(BackupState::is_runnable) {
        true => Err(DUPLICATE),
        false => previous.0.clear(transaction),
    }
}

async fn follow_last_backup<D: Depot>(
    _shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    now: &Bytes,
) -> Result<(), Fault> {
    match last_backup().get(transaction).await? {
        Some(last) if last >= *now => {
            eprintln!(
                "ERROR: The last backup `{}' happened in the future.",
                Printable(&last)
            );
            Err(FAILED)
        }
        _ => Ok(()),
    }
}

async fn choose_destination<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    records: &BackupRecords,
    ranges: &[KeyRange],
) -> Result<Bytes, Fault> {
    match SharedStream::of(ranges, &shop.depot.standard_ranges()) {
        None => Ok(records.job().bytes()),
        Some(stream) => {
            let rows = shop.knobs().row_limit as usize;
            match stream.find(transaction, rows).await? {
                Some(destination) => Ok(destination),
                None => {
                    let destination = shop.depot.unique_id().bytes();
                    transaction.set(&stream.key(), &destination)?;
                    Ok(destination)
                }
            }
        }
    }
}

fn record<D: Depot>(
    _shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    records: &BackupRecords,
    submission: &Submission,
    founded: &Founded,
    ranges: &Ranges,
) -> Result<(), Fault> {
    records.tag().set(transaction, &submission.tag)?;
    records.state().set(transaction, &BackupState::Submitted)?;
    transaction.set(&records.container(), &founded.described)?;
    records
        .stops_when_done()
        .set(transaction, &(submission.course == Course::UntilDone))?;
    records.ranges().set(transaction, ranges)?;
    records
        .first_interval_seconds()
        .set(transaction, &submission.first_interval_seconds)?;
    records
        .interval_seconds()
        .set(transaction, &submission.interval_seconds)?;
    records
        .has_partitioned_logs()
        .set(transaction, &(submission.logs == LogSource::Workers))?;
    records
        .is_incremental_only()
        .set(transaction, &(submission.scope == Scope::LogsOnly))?;
    records
        .encrypts_snapshots()
        .set(transaction, &(submission.secrecy == Secrecy::Encrypted))
}

fn last_backup() -> Property<Bytes> {
    let agency = Subspace::starting_with(Bytes::from_static(BACKUP_AGENT));
    Property::at(
        agency
            .within(&b"config"[..])
            .pack(&b"lastBackupTimestamp"[..]),
    )
}
