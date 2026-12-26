use std::{cell::RefCell, collections::BTreeSet};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{fault::Fault, host::Host};

use crate::{
    database::{Database, Dialect, Transaction, persevere},
    file::{
        depot::ACCESS,
        logs::{DESTINATIONS, Erasure, LATEST_VERSIONS},
        records::BackupRecords,
    },
    replica::records::{ReplicaRecords, STATUS},
    uid::Uid,
    wire::Reader,
};

const SECONDS_PER_HOUR: f64 = 3600.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Intent {
    Inspect,
    Erase,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct CleaningKnobs {
    pub least_seconds: f64,
    pub versions_per_second: i64,
    pub versions_per_hash: i64,
    pub rows: i64,
}

pub struct Cleaning<'a, H: Host, D: Database> {
    pub host: &'a H,
    pub database: &'a D,
    pub knobs: CleaningKnobs,
    pub intent: Intent,
    pub tell: &'a dyn Fn(&str),
}

#[derive(Default)]
struct Memory {
    told: BTreeSet<Bytes>,
    removing: Option<Bytes>,
}

struct Subscriber {
    job: Bytes,
    version: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Owner {
    Both,
    Replica,
    Backup,
    Unknown,
}

impl Owner {
    fn told(self, hours: f64) -> String {
        match self {
            Self::Both => format!(
                "WARNING: Found a tag that looks like both a backup and a DR. This tag is \
                 {hours:.4} hours behind.\n"
            ),
            Self::Replica => format!("Found a DR that is {hours:.4} hours behind.\n"),
            Self::Backup => format!("Found a Backup that is {hours:.4} hours behind.\n"),
            Self::Unknown => {
                format!("WARNING: Found an unknown tag that is {hours:.4} hours behind.\n")
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    Remove,
    AlreadyRemoved,
    TooRecent,
    WouldRemove,
    WouldKeep,
}

impl<H: Host, D: Database> Cleaning<'_, H, D> {
    pub async fn run(&self) -> Result<(), Fault> {
        let transaction = self.database.begin(Dialect::ReadsItsWrites);
        let destinations = KeyRange::starting_with(Bytes::from_static(DESTINATIONS));
        persevere(&transaction, &ACCESS, async |transaction| {
            let rows = transaction.scan(&destinations, self.rows()).await?;
            for row in Vec::from(rows) {
                self.clean(&row.value).await?;
            }
            Ok(())
        })
        .await
    }

    fn rows(&self) -> usize {
        self.knobs.rows as usize
    }

    async fn clean(&self, destination: &Bytes) -> Result<(), Fault> {
        let transaction = self.database.begin(Dialect::ReadsItsWrites);
        let memory = RefCell::new(Memory::default());
        persevere(&transaction, &ACCESS, async |transaction| {
            self.visit(transaction, destination, &memory).await
        })
        .await
    }

    async fn visit(
        &self,
        transaction: &D::Transaction,
        destination: &Bytes,
        memory: &RefCell<Memory>,
    ) -> Result<(), Fault> {
        let prefix: Bytes = [LATEST_VERSIONS, destination].concat().into();
        let versions = KeyRange::starting_with(prefix.clone());
        let rows = Vec::from(transaction.scan(&versions, self.rows()).await?);
        let now = transaction.read_version().await?;
        let mut oldest = Subscriber {
            job: Bytes::new(),
            version: Version(i64::MAX),
        };
        for row in rows {
            let reader = Subscriber {
                job: row.key.slice(prefix.len()..),
                version: Reader::new(&row.value).version()?,
            };
            let is_new = !memory.borrow().told.contains(&reader.job);
            if is_new {
                let owner = owner_of(transaction, &reader.job).await?;
                (self.tell)(&owner.told(self.hours(now, reader.version)));
                memory.borrow_mut().told.insert(reader.job.clone());
            }
            if reader.version < oldest.version {
                oldest = reader;
            }
        }
        self.decide(transaction, destination, &oldest, now, memory)
            .await
    }

    fn hours(&self, now: Version, since: Version) -> f64 {
        (now.0 - since.0) as f64 / (SECONDS_PER_HOUR * self.knobs.versions_per_second as f64)
    }

    fn judge(&self, oldest: &Subscriber, now: Version, removing: Option<&Bytes>) -> Verdict {
        let least = self.knobs.least_seconds * self.knobs.versions_per_second as f64;
        let is_old = (now.0 - oldest.version.0) as f64 > least;
        let is_other = removing.is_some_and(|removing| *removing != oldest.job);
        match (self.intent, is_old, is_other) {
            (Intent::Inspect, true, _) => Verdict::WouldRemove,
            (Intent::Inspect, false, _) => Verdict::WouldKeep,
            (Intent::Erase, _, true) => Verdict::AlreadyRemoved,
            (Intent::Erase, true, false) => Verdict::Remove,
            (Intent::Erase, false, false) => Verdict::TooRecent,
        }
    }

    async fn decide(
        &self,
        transaction: &D::Transaction,
        destination: &Bytes,
        oldest: &Subscriber,
        now: Version,
        memory: &RefCell<Memory>,
    ) -> Result<(), Fault> {
        let hours = self.hours(now, oldest.version);
        let verdict = self.judge(oldest, now, memory.borrow().removing.as_ref());
        let told = match verdict {
            Verdict::Remove => {
                memory.borrow_mut().removing = Some(oldest.job.clone());
                self.erase(transaction, destination, &oldest.job).await?;
                format!("\nSuccessfully removed the tag that was {hours:.4} hours behind.\n\n")
            }
            Verdict::AlreadyRemoved => "\nWARNING: The oldest tag was possibly removed, run again \
                                        without `--delete-data' to check.\n\n"
                .into(),
            Verdict::TooRecent => format!(
                "\nWARNING: Did not delete data because the tag is not at least {:.4} hours \
                 behind. Change `--min-cleanup-seconds' to adjust this threshold.\n\n",
                self.knobs.least_seconds / SECONDS_PER_HOUR
            ),
            Verdict::WouldRemove => format!(
                "\nPassing `--delete-data' would delete the tag that is {hours:.4} hours \
                 behind.\n\n"
            ),
            Verdict::WouldKeep => format!(
                "\nPassing `--delete-data' would not delete the tag that is {hours:.4} hours \
                 behind. Change `--min-cleanup-seconds' to adjust the cleanup threshold.\n\n"
            ),
        };
        (self.tell)(&told);
        Ok(())
    }

    async fn erase(
        &self,
        transaction: &D::Transaction,
        destination: &[u8],
        job: &[u8],
    ) -> Result<(), Fault> {
        let erasure = Erasure {
            job,
            destination,
            until: None,
            versions_per_hash: self.knobs.versions_per_hash,
            rows: self.rows(),
        };
        erasure.perform(self.host, transaction).await?;
        transaction.commit().await
    }
}

async fn owner_of(transaction: &impl Transaction, job: &Bytes) -> Result<Owner, Fault> {
    let job = Uid::read(&mut Reader::new(job))?;
    let replica = ReplicaRecords::of(job).source_state(STATUS);
    let backup = BackupRecords::of(job).state().key;
    let (replica, backup) =
        futures::try_join!(transaction.get(&replica), transaction.get(&backup))?;
    Ok(match (replica, backup) {
        (Some(_), Some(_)) => Owner::Both,
        (Some(_), None) => Owner::Replica,
        (None, Some(_)) => Owner::Backup,
        (None, None) => Owner::Unknown,
    })
}
