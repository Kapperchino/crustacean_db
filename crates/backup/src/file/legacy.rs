use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use crate::{
    database::Transaction,
    file::{
        depot::{ACCESS, Depot, Shop},
        logs::{LOG_RANGES, log_prefix},
        records::{BACKUP_AGENT, BackupRecords, Claim, Standing, claim_of},
        schema::MISSING,
        status::BackupState,
    },
    packed::Element,
    subspace::Subspace,
    task_bucket::{
        task::{KIND, Task},
        workshop::TransactionOf,
    },
    trace::unsigned,
    uid::Uid,
    wire::Reader,
};

const TAG: &[u8] = b"config_backup_tag";
const UNNEEDED: Fault = Fault::genuine(ErrorCode(2312));

pub async fn finish_five_zero<D: Depot>(
    shop: Shop<D>,
    transaction: TransactionOf<D>,
    task: D::Task,
) -> Result<(), Fault> {
    shop.depot.meet_agent();
    let tag = task.demand(TAG);
    shop.host().report(
        unsigned(Severity::Info, c"FileBackupCancelOldTask")
            .detail(c"Task", task.demand(KIND))
            .detail(c"TagName", &tag),
    );
    abort_five_zero(&shop, &transaction, tag).await?;
    shop.finish(&transaction, &task)
}

async fn abort_five_zero<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    tag: Bytes,
) -> Result<(), Fault> {
    ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let agent = Subspace::starting_with(Bytes::from_static(BACKUP_AGENT));
    let known = agent.within(&b"tagname"[..]).pack(tag.clone());
    match transaction.get(&known).await? {
        None => {
            shop.host().report(
                unsigned(
                    Severity::Warning,
                    c"FileBackupAbortIncompatibleBackup_TagNotFound",
                )
                .detail(c"TagName", &tag),
            );
            Ok(())
        }
        Some(job) => {
            let job = Uid::read(&mut Reader::new(&job))?;
            let id = Element::Text(job.to_string().into());
            let states = agent.within(&b"state"[..]).within(id.clone());
            let settings = agent.within(&b"config"[..]).within(id);
            let status = states.pack(&b"state_status"[..]);
            let told = transaction.get(&status).await?;
            let state = told.map_or(BackupState::NeverRan, |told| BackupState::told(&told));
            shop.host().report(
                unsigned(Severity::Info, c"FileBackupAbortIncompatibleBackup")
                    .detail(c"TagName", &tag)
                    .detail(c"Status", state.text()),
            );
            let folder = settings.pack(&b"config_folderid"[..]);
            transaction.clear(&KeyRange::single(folder))?;
            forget_logs(transaction, job)?;
            BackupRecords::of(job).0.clear(transaction)?;
            match state.is_runnable() {
                true => transaction.set(&status, BackupState::Aborted.text().as_bytes()),
                false => Ok(()),
            }
        }
    }
}

pub async fn finish_five_one<D: Depot>(
    shop: Shop<D>,
    transaction: TransactionOf<D>,
    task: D::Task,
) -> Result<(), Fault> {
    shop.depot.meet_agent();
    let records = BackupRecords::of_task(&task)?;
    let tag = records.tag().get(&transaction).await?.ok_or(MISSING)?;
    shop.host().report(
        unsigned(Severity::Info, c"FileBackupCancelFiveOneTask")
            .detail(c"Task", task.demand(KIND))
            .detail(c"TagName", &tag),
    );
    abort_five_one(&shop, &transaction, &tag).await?;
    shop.finish(&transaction, &task)
}

async fn abort_five_one<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    tag: &Bytes,
) -> Result<(), Fault> {
    ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let claimed = claim_of(BACKUP_AGENT, tag);
    let current = claimed.get(transaction).await?.ok_or(UNNEEDED)?;
    let records = BackupRecords::of(current.job);
    let state = records.state().get(transaction).await?;
    let state = state.filter(|state| state.is_runnable()).ok_or(UNNEEDED)?;
    shop.host().report(
        unsigned(Severity::Info, c"FBA_AbortFileOneBackup")
            .detail(c"TagName", tag)
            .detail(c"Status", state.text()),
    );
    abort_claim(transaction, BACKUP_AGENT, tag).await?;
    forget_logs(transaction, current.job)?;
    records.state().set(transaction, &BackupState::Aborted)
}

pub async fn abort_claim(
    transaction: &impl Transaction,
    agency: &'static [u8],
    tag: &Bytes,
) -> Result<(), Fault> {
    let claimed = claim_of(agency, tag).get(transaction).await?;
    match claimed {
        None => Ok(()),
        Some(claim) => claim_of(agency, tag).set(
            transaction,
            &Claim {
                standing: Standing::Aborted,
                ..claim
            },
        ),
    }
}

fn forget_logs(transaction: &impl Transaction, job: Uid) -> Result<(), Fault> {
    let id = job.bytes();
    let logging = [LOG_RANGES, &id].concat().into();
    transaction.clear(&KeyRange::starting_with(logging))?;
    transaction.clear(&KeyRange::starting_with(log_prefix(&id)))
}
