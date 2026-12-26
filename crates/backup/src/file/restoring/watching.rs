use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, select};

use crate::{
    database::{Attempt, Database, Dialect, Privilege, Transaction},
    file::{
        depot::{ACCESS, Depot, Shop},
        records::{Mishap, RESTORE_AGENT, claim_of},
        restoring::records::{RestoreRecords, RestoreState},
    },
    trace::{Printable, unsigned},
};

const LOOK_SECONDS: f64 = 1.0;
const URGENT_ACCESS: [Privilege; 3] = [
    Privilege::FirstInLine,
    Privilege::SystemKeys,
    Privilege::LockAware,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reporting {
    Silent,
    Spoken,
}

enum Look {
    Ended(RestoreState),
    Changed,
}

pub async fn wait_for_restore<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    tag: &Bytes,
    reporting: Reporting,
) -> Result<RestoreState, Fault> {
    let mut look = Look::Changed;
    let mut watch = None;
    while let Look::Changed = look {
        let transaction = database.begin(Dialect::ReadsItsWrites);
        look = match Attempt::on(&transaction)
            .settle(observe(shop, &transaction, tag, reporting, &mut watch))
            .await
        {
            Ok(look) => look,
            Err(fault) => {
                transaction.recover(fault).await?;
                Look::Changed
            }
        };
    }
    match look {
        Look::Ended(state) => Ok(state),
        Look::Changed => Err(Fault::violated("a finished wait has an ending")),
    }
}

async fn observe<D: Depot>(
    shop: &Shop<D>,
    transaction: &impl Transaction,
    tag: &Bytes,
    reporting: Reporting,
    watch: &mut Option<Operation<()>>,
) -> Result<Look, Fault> {
    claim(transaction, &URGENT_ACCESS)?;
    match claim_of(RESTORE_AGENT, tag).get(transaction).await? {
        None => {
            if reporting == Reporting::Spoken {
                let tag = String::from_utf8_lossy(tag);
                let state = RestoreState::Uninitialized.text();
                println!("waitRestore: Tag: {tag}  State: {state}");
            }
            Ok(Look::Ended(RestoreState::Uninitialized))
        }
        Some(claimed) => {
            let records = RestoreRecords::of(claimed.job);
            if reporting == Reporting::Spoken {
                println!("{}", progress(shop, transaction, &records).await?);
            }
            let state = state_of(&records, transaction).await?;
            match state_of(&records, transaction).await?.is_runnable() {
                false => Ok(Look::Ended(state)),
                true => {
                    let changed = watch.insert(transaction.watch(&records.state().key));
                    transaction.commit().await?;
                    match reporting {
                        Reporting::Silent => changed.await?,
                        Reporting::Spoken => {
                            let paused = shop.host().pause(LOOK_SECONDS, Priority::DEFAULT_DELAY);
                            match select(changed, paused).await {
                                Either::Left((ended, _)) | Either::Right((ended, _)) => ended?,
                            }
                        }
                    }
                    Ok(Look::Changed)
                }
            }
        }
    }
}

fn claim(transaction: &impl Transaction, privileges: &[Privilege]) -> Result<(), Fault> {
    privileges
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))
}

async fn state_of(
    records: &RestoreRecords,
    transaction: &impl Transaction,
) -> Result<RestoreState, Fault> {
    let state = records.state().get(transaction).await?;
    Ok(state.unwrap_or(RestoreState::Uninitialized))
}

async fn current_version(
    records: &RestoreRecords,
    transaction: &impl Transaction,
) -> Result<Version, Fault> {
    match state_of(records, transaction).await? {
        RestoreState::Running => records.applied_until(transaction).await,
        RestoreState::Completed => {
            let version = records.version().get(transaction).await?;
            Ok(version.unwrap_or_default())
        }
        _ => Ok(Version(-1)),
    }
}

pub async fn progress<D: Depot>(
    shop: &Shop<D>,
    transaction: &impl Transaction,
    records: &RestoreRecords,
) -> Result<String, Fault> {
    claim(transaction, &ACCESS)?;
    let (files, blocks, dispatched, finished, bytes, state, current, lag, consistent, tag, mishap) =
        futures::try_join!(
            records.file_count().get(transaction),
            records.block_count().get(transaction),
            records.blocks_dispatched().get(transaction),
            records.blocks_finished().get(transaction),
            records.bytes_written().get(transaction),
            state_of(records, transaction),
            current_version(records, transaction),
            records.lag(transaction),
            records.first_consistent().get(transaction),
            records.0.tag().get(transaction),
            records.0.last_error().get(transaction),
        )?;
    let [files, blocks, dispatched, finished, bytes] =
        [files, blocks, dispatched, finished, bytes].map(Option::unwrap_or_default);
    let error = match mishap {
        Some(Mishap { message, at }) if at != Version(0) => {
            let Version(now) = transaction.read_version().await?;
            let ago = (now - at.0) / shop.knobs().versions_per_second;
            format!("'{message}' {ago}s ago.\n")
        }
        _ => "None".into(),
    };
    let (Version(current), Version(consistent)) = (current, consistent.unwrap_or_default());
    let (job, state, waiting) = (records.job(), state.text(), dispatched - finished);
    let tag = String::from_utf8_lossy(&tag.unwrap_or_default()).into_owned();
    shop.host().report(
        unsigned(Severity::Info, c"FileRestoreProgress")
            .detail(c"RestoreUID", job)
            .detail(c"Tag", tag.clone())
            .detail(c"State", state)
            .detail(c"FileCount", files)
            .detail(c"FileBlocksFinished", finished)
            .detail(c"FileBlocksTotal", blocks)
            .detail(c"FileBlocksInProgress", waiting)
            .detail(c"BytesWritten", bytes)
            .detail(c"CurrentVersion", current)
            .detail(c"FirstConsistentVersion", consistent)
            .detail(c"ApplyLag", lag)
            .detail(c"TaskInstance", 0_i64),
    );
    Ok(format!(
        "Tag: {tag}  UID: {job}  State: {state}  Blocks: {finished}/{blocks}  \
         BlocksInProgress: {waiting}  Files: {files}  BytesWritten: {bytes}  \
         CurrentVersion: {current} FirstConsistentVersion: {consistent}  \
         ApplyVersionLag: {lag}  LastError: {error}"
    ))
}

pub async fn full_status<D: Depot>(
    shop: &Shop<D>,
    transaction: &impl Transaction,
    records: &RestoreRecords,
) -> Result<String, Fault> {
    claim(transaction, &ACCESS)?;
    let (ranges, added, removed, address, version, progress) = futures::try_join!(
        records.ranges(shop, transaction),
        records.added_prefix().get(transaction),
        records.removed_prefix().get(transaction),
        records.source_address().get(transaction),
        records.version().get(transaction),
        progress(shop, transaction, records),
    )?;
    let [added, removed, address] = [added, removed, address].map(Option::unwrap_or_default);
    let address = String::from_utf8_lossy(&address);
    let ranges = ranges.iter().map(|range| {
        let [begin, end] = [range.begin(), range.end()].map(|key| Printable(key));
        format!("  Range: '{begin}'-'{end}'")
    });
    let ranges = String::from_iter(ranges);
    let [added, removed] = [&added, &removed].map(|prefix| Printable(prefix));
    let Version(version) = version.unwrap_or_default();
    Ok(format!(
        "{progress}  URL: {address}{ranges}  \
         AddPrefix: '{added}'  RemovePrefix: '{removed}'  Version: {version}"
    ))
}
