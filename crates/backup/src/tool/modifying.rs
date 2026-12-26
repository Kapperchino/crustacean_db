use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;

use crate::{
    database::{Database, Dialect, Transaction, persevere},
    file::{
        depot::ACCESS,
        records::{BACKUP_AGENT, BackupRecords, Claim, Standing, claim_of},
    },
    packed::Packed,
    tool::{console::Console, refusing::FAILED},
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Changes {
    pub expected_job: Option<String>,
    pub container: Option<Packed>,
    pub interval_seconds: Option<i64>,
    pub active_interval_seconds: Option<i64>,
}

pub struct Modification<'a, D: Database, C: Console> {
    pub database: &'a D,
    pub console: &'a C,
    pub tag: &'a str,
    pub changes: Changes,
    pub versions_per_second: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Obstacle<'a> {
    Unchanged,
    Unknown,
    Aborted,
    Idle,
    Mistaken { found: &'a str, expected: &'a str },
}

impl Changes {
    fn is_empty(&self) -> bool {
        self.container.is_none()
            && self.interval_seconds.is_none()
            && self.active_interval_seconds.is_none()
    }
}

impl<D: Database, C: Console> Modification<'_, D, C> {
    pub async fn run(&self) -> Result<(), Fault> {
        match self.changes.is_empty() {
            true => self.stop(Obstacle::Unchanged),
            false => {
                let transaction = self.database.begin(Dialect::ReadsItsWrites);
                persevere(&transaction, &ACCESS, async |transaction| {
                    let records = self.target(transaction).await?;
                    self.write(transaction, &records).await?;
                    transaction.commit().await
                })
                .await
            }
        }
    }

    fn stop<T>(&self, obstacle: Obstacle<'_>) -> Result<T, Fault> {
        let tag = self.tag;
        self.console.complain(&match obstacle {
            Obstacle::Unchanged => "No changes were specified, nothing to do!\n".into(),
            Obstacle::Unknown => format!("No backup exists on tag '{tag}'\n"),
            Obstacle::Aborted => format!("Cannot modify aborted backup on tag '{tag}'\n"),
            Obstacle::Idle => format!("Backup on tag '{tag}' is not runnable.\n"),
            Obstacle::Mistaken { found, expected } => format!(
                "UID verification failed, backup on tag '{tag}' is '{found}' but '{expected}' was \
                 specified.\n"
            ),
        });
        Err(FAILED)
    }

    async fn target(&self, transaction: &D::Transaction) -> Result<BackupRecords, Fault> {
        let tag = Bytes::copy_from_slice(self.tag.as_bytes());
        let claim = claim_of(BACKUP_AGENT, &tag).get(transaction).await?;
        let job = match claim {
            Some(Claim {
                job,
                standing: Standing::Active,
            }) => job,
            Some(_) => self.stop(Obstacle::Aborted)?,
            None => self.stop(Obstacle::Unknown)?,
        };
        let records = BackupRecords::of(job);
        let state = records.state().demand(transaction).await?;
        let found = job.to_string();
        match (state.is_runnable(), self.changes.expected_job.as_deref()) {
            (false, _) => self.stop(Obstacle::Idle),
            (true, Some(expected)) if expected != found => {
                let found = &found;
                self.stop(Obstacle::Mistaken { found, expected })
            }
            (true, _) => Ok(records),
        }
    }

    async fn write(
        &self,
        transaction: &D::Transaction,
        records: &BackupRecords,
    ) -> Result<(), Fault> {
        if let Some(seconds) = &self.changes.interval_seconds {
            records.interval_seconds().set(transaction, seconds)?;
        }
        if let Some(seconds) = self.changes.active_interval_seconds {
            let begin = records.snapshot_begin().get(transaction).await?;
            let begin = begin.ok_or(FAILED)?;
            let end = Version(begin.0 + seconds * self.versions_per_second);
            records.snapshot_target_end().set(transaction, &end)?;
        }
        if let Some(container) = &self.changes.container {
            transaction.set(&records.container(), &Bytes::from(container))?;
        }
        Ok(())
    }
}
