use crate::file::restoring::start::order_restore;
use crate::file::submission::merged;
use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Site},
};

use crate::{
    config::Ranges,
    database::{Rows, Transaction},
    file::{
        depot::{ACCESS, Archive, Completion, Depot, Shop},
        records::{Claim, RESTORE_AGENT, Standing, claim_of},
        restoring::{
            moving::Moving,
            records::{RangeVersions, RestoreRecords, RestoreState, check_lock, lock},
        },
        submission::Place,
    },
    task_bucket::workshop::TransactionOf,
    uid::Uid,
};

const DUPLICATE_TAG: Fault = Fault::genuine(ErrorCode(2364));
const NOT_EMPTY: Fault = Fault::genuine(ErrorCode(2370));
const DUPLICATE_JOB: Fault = Fault::genuine(ErrorCode(2371));
const OLD_PARAMETER: Site = Site {
    component: "FileBackupAgent",
    number: 12,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Contents {
    Everything,
    LogsOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Snapshots {
    Consistent,
    Inconsistent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Before {
    Lock,
    CheckLock,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum After {
    Unlock,
    StayLocked,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreSubmission {
    pub job: Uid,
    pub tag: Bytes,
    pub place: Place,
    pub ranges: Vec<KeyRange>,
    pub version: Version,
    pub begin: Version,
    pub moving: Moving,
    pub contents: Contents,
    pub snapshots: Snapshots,
    pub before: Before,
    pub after: After,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Standpoint {
    Fresh,
    AlreadySubmitted,
}

pub async fn submit_restore<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    submission: &RestoreSubmission,
) -> Result<(), Fault> {
    let Ranges(ranges) = merged(shop, &submission.ranges)?;
    let targets = submission.targets(&ranges)?;
    ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    match submission.standpoint(transaction).await? {
        Standpoint::AlreadySubmitted => Ok(()),
        Standpoint::Fresh => {
            if submission.contents == Contents::Everything {
                expect_empty(transaction, &targets).await?;
            }
            begin_restore(shop, transaction, submission, &ranges).await
        }
    }
}

async fn begin_restore<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    submission: &RestoreSubmission,
    ranges: &[KeyRange],
) -> Result<(), Fault> {
    let records = RestoreRecords::of(submission.job);
    claim_of(RESTORE_AGENT, &submission.tag).set(
        transaction,
        &Claim {
            job: submission.job,
            standing: Standing::Active,
        },
    )?;
    let described = shop.depot.open(&submission.place)?.description();
    records.0.tag().set(transaction, &submission.tag)?;
    transaction.set(&records.container(), &described)?;
    submission.record(transaction, &records)?;
    match (shop.host().misbehaves(OLD_PARAMETER, Odds::Usual), ranges) {
        (true, [range]) => records.0.property("restoreRange").set(transaction, range)?,
        _ => {
            let listed = records.0.collection::<KeyRange>("restoreRangeSet");
            ranges
                .iter()
                .try_for_each(|range| listed.insert(transaction, range).map(|_| ()))?;
        }
    }
    let versions = match submission.contents {
        Contents::Everything => RangeVersions::Cleared,
        Contents::LogsOnly => RangeVersions::Kept,
    };
    records.prepare_applying(transaction, &submission.moving, versions)?;
    let completion = Completion::Signalling(Bytes::new());
    order_restore(shop, transaction, &records, completion).await?;
    match submission.before {
        Before::Lock => lock(transaction, submission.job).await,
        Before::CheckLock => check_lock(transaction, submission.job).await,
    }
}

impl RestoreSubmission {
    fn targets(&self, ranges: &[KeyRange]) -> Result<Vec<KeyRange>, Fault> {
        ranges
            .iter()
            .map(|range| {
                let begin = self.moving.moved(range.begin())?;
                let end = self.moving.moved(range.end())?;
                KeyRange::new(begin, end).map_err(Fault::genuine)
            })
            .collect()
    }

    async fn standpoint(&self, transaction: &impl Transaction) -> Result<Standpoint, Fault> {
        let claim = claim_of(RESTORE_AGENT, &self.tag).get(transaction).await?;
        match claim {
            None => Ok(Standpoint::Fresh),
            Some(claim) if claim.job == self.job => match claim.standing {
                Standing::Aborted => Err(DUPLICATE_JOB),
                Standing::Active => Ok(Standpoint::AlreadySubmitted),
            },
            Some(claim) => {
                let previous = RestoreRecords::of(claim.job);
                let state = previous.state().get(transaction).await?;
                match state.is_some_and(RestoreState::is_runnable) {
                    true => Err(DUPLICATE_TAG),
                    false => {
                        previous.0.clear(transaction)?;
                        Ok(Standpoint::Fresh)
                    }
                }
            }
        }
    }

    fn record(
        &self,
        transaction: &impl Transaction,
        records: &RestoreRecords,
    ) -> Result<(), Fault> {
        records.state().set(transaction, &RestoreState::Queued)?;
        records.version().set(transaction, &self.version)?;
        records
            .applies_only_logs()
            .set(transaction, &(self.contents == Contents::LogsOnly))?;
        records
            .takes_inconsistent_snapshot()
            .set(transaction, &(self.snapshots == Snapshots::Inconsistent))?;
        records.begin().set(transaction, &self.begin)?;
        records
            .unlocks_afterwards()
            .set(transaction, &(self.after == After::Unlock))
    }
}

async fn expect_empty(transaction: &impl Transaction, targets: &[KeyRange]) -> Result<(), Fault> {
    let mut left = targets.iter();
    let mut found = 0;
    while let (0, Some(target)) = (found, left.next()) {
        let (Rows::Complete(rows) | Rows::Limited(rows)) = transaction.scan(target, 1).await?;
        found = rows.len();
    }
    match found {
        0 => Ok(()),
        _ => Err(NOT_EMPTY),
    }
}
