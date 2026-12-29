use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Transaction, persevere};
use crustacean_runtime::fault::Fault;

const LOGS: &[u8] = b"\xff/logs";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Edition {
    Known,
    Foreign,
}

pub trait Gazette {
    fn edition(&self, published: &Bytes) -> Result<Edition, Fault>;
    fn logs(&self) -> Bytes;
}

pub async fn publish_logs(gazette: impl Gazette, database: impl Database) -> Result<(), Fault> {
    persevere(&database.begin(Dialect::Native), &[], async |transaction| {
        let published = transaction.get(LOGS).await?;
        let missing = || Fault::violated("the recovery transaction publishes the logs");
        match gazette.edition(&published.ok_or_else(missing)?)? {
            Edition::Foreign => Ok(()),
            Edition::Known => {
                transaction.set(LOGS, &gazette.logs())?;
                transaction.commit().await
            }
        }
    })
    .await
}
