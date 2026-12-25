use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use crate::{
    database::{Privilege, Transaction},
    file::{
        depot::{Completion, Depot, Errand, Shop, Trade},
        logs::Erasure,
        records::BackupRecords,
        status::BackupState,
    },
    keys::{Jobs, STARTED},
    task_bucket::{milestone::Milestone, workshop::TransactionOf},
    trace::unsigned,
    uid::Uid,
};

pub const TRADE: Trade = Trade {
    name: "file_backup_finished_5.2",
    version: 1,
};

impl<D: Depot> Shop<D> {
    pub async fn order_completion(
        &self,
        transaction: &TransactionOf<D>,
        records: &BackupRecords,
        after: Milestone,
    ) -> Result<Bytes, Fault> {
        let errand = Errand {
            after: Some(after),
            ..Errand::new(TRADE, &records.0, Completion::Signalling(Bytes::new()))
        };
        self.send(transaction, errand).await
    }

    pub async fn forget_started(
        &self,
        transaction: &TransactionOf<D>,
        job: Uid,
    ) -> Result<(), Fault> {
        let started = transaction.get(STARTED).await?;
        let Jobs(mut jobs) = started
            .as_ref()
            .map_or(Ok(Jobs::default()), Jobs::try_from)?;
        if let Some(index) = jobs.iter().position(|started| started.id == job) {
            jobs.remove(index);
        }
        match jobs.is_empty() {
            true => {
                self.host()
                    .report(unsigned(Severity::Info, c"ClearBackup").detail(c"BackupID", job));
                transaction.clear(&KeyRange::single(Bytes::from_static(STARTED)))
            }
            false => transaction.set(STARTED, &Bytes::from(&Jobs(jobs))),
        }
    }
}

pub async fn finish<D: Depot>(
    shop: Shop<D>,
    transaction: TransactionOf<D>,
    task: D::Task,
) -> Result<(), Fault> {
    let database = shop.depot.database_of(&transaction);
    shop.check_version(&database, &task, TRADE).await?;
    let records = BackupRecords::of_task(&task)?;
    transaction.claim(Privilege::FirstProxy)?;
    let destination = records.destination().demand(&transaction).await?;
    let job = records.job().bytes();
    let erasure = Erasure {
        job: &job,
        destination: &destination,
        until: None,
        versions_per_hash: shop.knobs().block_versions,
        rows: shop.knobs().row_limit as usize,
    };
    futures::try_join!(
        erasure.perform(shop.host(), &transaction),
        shop.forget_started(&transaction, records.job()),
    )?;
    records.state().set(&transaction, &BackupState::Completed)?;
    shop.finish(&transaction, &task)?;
    shop.host().report(
        unsigned(Severity::Info, c"FileBackupFinished").detail(c"BackupUID", records.job()),
    );
    Ok(())
}
