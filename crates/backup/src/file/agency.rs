use crate::file::finished::forget_started;
use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use crate::{
    database::{Attempt, Database, Dialect, Privilege, Transaction, persevere},
    file::{
        depot::{ACCESS, Depot, Shop},
        legacy::abort_claim,
        logs::Erasure,
        records::{BACKUP_AGENT, BackupRecords, claim_of},
        status::BackupState,
    },
    task_bucket::workshop::TransactionOf,
    trace::unsigned,
};

pub const DUPLICATE: Fault = Fault::genuine(ErrorCode(2311));
pub const UNNEEDED: Fault = Fault::genuine(ErrorCode(2312));
const UNKNOWN_CONTAINER: Fault = Fault::genuine(ErrorCode(2315));
const PAUSED: &[u8] = b"\xff\x02/backupPaused";
const URGENT_ACCESS: [Privilege; 3] = [
    Privilege::SystemKeys,
    Privilege::LockAware,
    Privilege::FirstInLine,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Awaited {
    Restorable,
    Stopped,
}

impl Awaited {
    fn is_met_by(self, state: BackupState) -> bool {
        match (self, state) {
            (Self::Restorable, BackupState::Differential) => true,
            _ => !state.is_runnable(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Inquiry {
    StateOnly,
    WithContainer,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ending {
    NeverRan,
    Reached {
        records: BackupRecords,
        state: BackupState,
        container: Option<Bytes>,
    },
}

enum Look {
    Ended(Ending),
    Changed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Agency {
    Paused,
    Resumed,
}

pub async fn discontinue_backup<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    tag: &Bytes,
) -> Result<(), Fault> {
    claim_access(transaction)?;
    let claim = claim_of(BACKUP_AGENT, tag).get(transaction).await?;
    let records = BackupRecords::of(claim.ok_or(UNNEEDED)?.job);
    let state = runnable(records.state().get(transaction).await?)?;
    let restorable = records.latest_restorable(transaction).await?;
    let answer = match restorable {
        Some(_) => "Yes",
        None => "No",
    };
    shop.host().report(
        unsigned(Severity::Info, c"FBA_DiscontinueBackup")
            .detail(c"AlreadyRestorable", answer)
            .detail(c"TagName", String::from_utf8_lossy(tag).into_owned())
            .detail(c"Status", state.text()),
    );
    match restorable {
        Some(Version(_)) => complete_backup(shop, transaction, tag, &records).await,
        None => match records.stops_when_done().demand(transaction).await? {
            true => Err(DUPLICATE),
            false => records.stops_when_done().set(transaction, &true),
        },
    }
}

async fn complete_backup<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    tag: &Bytes,
    records: &BackupRecords,
) -> Result<(), Fault> {
    abort_claim(transaction, BACKUP_AGENT, tag).await?;
    transaction.claim(Privilege::FirstProxy)?;
    let destination = records.destination().demand(transaction).await?;
    transaction.read_version().await?;
    forget_backup(shop, transaction, records, &destination).await?;
    records.state().set(transaction, &BackupState::Completed)
}

pub async fn abort_backup<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    tag: &Bytes,
) -> Result<(), Fault> {
    claim_access(transaction)?;
    let claim = claim_of(BACKUP_AGENT, tag).get(transaction).await?;
    let records = BackupRecords::of(claim.ok_or(UNNEEDED)?.job);
    let destination = records.destination().demand(transaction).await?;
    let state = runnable(records.state().get(transaction).await?)?;
    shop.host().report(
        unsigned(Severity::Info, c"FBA_AbortBackup")
            .detail(c"TagName", String::from_utf8_lossy(tag).into_owned())
            .detail(c"Status", state.text()),
    );
    abort_claim(transaction, BACKUP_AGENT, tag).await?;
    forget_backup(shop, transaction, &records, &destination).await?;
    records.state().set(transaction, &BackupState::Aborted)
}

async fn forget_backup<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    records: &BackupRecords,
    destination: &Bytes,
) -> Result<(), Fault> {
    let job = records.job().bytes();
    let erasure = Erasure {
        job: &job,
        destination,
        until: None,
        versions_per_hash: shop.knobs().block_versions,
        rows: shop.knobs().row_limit as usize,
    };
    futures::try_join!(
        erasure.perform(shop.host(), transaction),
        forget_started(shop, transaction, records.job()),
    )
    .map(|_| ())
}

pub async fn change_agency<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    agency: Agency,
) -> Result<(), Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let (flag, action) = match agency {
        Agency::Paused => (b"1", "Paused"),
        Agency::Resumed => (b"0", "Resumed"),
    };
    let tasks = async {
        let transaction = database.begin(Dialect::ReadsItsWrites);
        persevere(&transaction, &[], async |transaction| {
            match agency {
                Agency::Paused => shop.bucket.pause(transaction)?,
                Agency::Resumed => shop.bucket.resume(transaction)?,
            }
            transaction.commit().await
        })
        .await
    };
    let workers = persevere(&transaction, &URGENT_ACCESS, async |transaction| {
        transaction.set(PAUSED, flag)?;
        transaction.commit().await
    });
    futures::try_join!(tasks, workers)?;
    shop.host()
        .report(unsigned(Severity::Info, c"FileBackupAgentChangePaused").detail(c"Action", action));
    Ok(())
}

pub async fn wait_for_backup<D: Database>(
    database: &D,
    tag: &Bytes,
    awaited: Awaited,
    inquiry: Inquiry,
) -> Result<Ending, Fault> {
    let mut look = Look::Changed;
    while let Look::Changed = look {
        let transaction = database.begin(Dialect::ReadsItsWrites);
        claim_access(&transaction)?;
        look = match Attempt::on(&transaction)
            .settle(observe(&transaction, tag, awaited, inquiry))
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
        Look::Ended(ending) => Ok(ending),
        Look::Changed => Err(Fault::violated("a finished wait has an ending")),
    }
}

async fn observe(
    transaction: &impl Transaction,
    tag: &Bytes,
    awaited: Awaited,
    inquiry: Inquiry,
) -> Result<Look, Fault> {
    match claim_of(BACKUP_AGENT, tag).get(transaction).await? {
        None => Ok(Look::Ended(Ending::NeverRan)),
        Some(claim) => {
            let records = BackupRecords::of(claim.job);
            let state = records.state().get(transaction).await?;
            match state.unwrap_or(BackupState::NeverRan) {
                state if awaited.is_met_by(state) => {
                    let container = match inquiry {
                        Inquiry::StateOnly => None,
                        Inquiry::WithContainer => {
                            let stored = transaction.property(&records.container()).await?;
                            Some(stored.ok_or(UNKNOWN_CONTAINER)?)
                        }
                    };
                    Ok(Look::Ended(Ending::Reached {
                        records,
                        state,
                        container,
                    }))
                }
                _ => {
                    let changed = transaction.watch(&records.state().key);
                    transaction.commit().await?;
                    changed.await?;
                    Ok(Look::Changed)
                }
            }
        }
    }
}

fn claim_access(transaction: &impl Transaction) -> Result<(), Fault> {
    ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))
}

fn runnable(state: Option<BackupState>) -> Result<BackupState, Fault> {
    state.filter(|state| state.is_runnable()).ok_or(UNNEEDED)
}
