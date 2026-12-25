use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;

use crate::{
    file::{
        depot::{Depot, Shop, Trade},
        logs::Erasure,
        records::BackupRecords,
        schema::Parameter,
    },
    task_bucket::workshop::TransactionOf,
};

pub const TRADE: Trade = Trade {
    name: "file_backup_erase_logs_5.2",
    version: 1,
};
const END: Parameter<Version> = Parameter::named("endVersion");
const DESTINATION: Parameter<Bytes> = Parameter::named("destUidValue");

pub async fn finish<D: Depot>(
    shop: Shop<D>,
    transaction: TransactionOf<D>,
    task: D::Task,
) -> Result<(), Fault> {
    let done = shop.done(&task);
    let database = shop.depot.database_of(&transaction);
    shop.check_version(&database, &task, TRADE).await?;
    let until = END.demand(&task)?;
    let destination = DESTINATION.demand(&task)?;
    let records = BackupRecords::of_task(&task)?;
    let job = records.job().bytes();
    let erasure = Erasure {
        job: &job,
        destination: &destination,
        until: Some(until).filter(|until| *until != Version(0)),
        versions_per_hash: shop.knobs().block_versions,
        rows: shop.knobs().row_limit as usize,
    };
    futures::try_join!(
        shop.reach(done, &transaction),
        async { shop.finish(&transaction, &task) },
        erasure.perform(shop.host(), &transaction),
    )
    .map(|_| ())
}
