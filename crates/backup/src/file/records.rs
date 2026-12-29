use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;

use crate::{
    config::Ranges,
    database::{Privilege, Transaction},
    file::{
        depot::Knobs,
        schema::{Collection, Directory, Parameter, Property, Stored, Tally},
        status::BackupState,
    },
    packed::{Element, Packed},
    subspace::Subspace,
    task_bucket::task::{Task, bind},
    uid::Uid,
};

pub const BACKUP_AGENT: &[u8] = b"\xff\x02/backup-agent/";
pub const RESTORE_AGENT: &[u8] = b"\xff\x02/restore-agent/";
pub const JOB: Parameter<Uid> = Parameter::named("uid");

const LAST_RESTORABLE: &[u8] = b"last_restorable";
const UNKNOWN_TAG: Fault = Fault::genuine(crustacean_core::error::ErrorCode(2301));

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claim {
    pub job: Uid,
    pub standing: Standing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Active,
    Aborted,
}

impl Stored for Claim {
    fn packed(&self) -> Bytes {
        let aborted = self.standing == Standing::Aborted;
        [self.job.packed(), aborted.packed()].concat().into()
    }

    fn unpacked(value: &Bytes) -> Result<Self, Fault> {
        let claim = Packed::try_from(value)?;
        let job = Uid::unpacked(&claim.element(0)?.text()?.packed())?;
        match claim.element(1)?.number()? {
            1 => Ok(Self {
                job,
                standing: Standing::Aborted,
            }),
            _ => Ok(Self {
                job,
                standing: Standing::Active,
            }),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mishap {
    pub message: String,
    pub at: Version,
}

impl Stored for Mishap {
    fn packed(&self) -> Bytes {
        let message = Bytes::from(self.message.clone());
        [message.packed(), self.at.packed()].concat().into()
    }

    fn unpacked(value: &Bytes) -> Result<Self, Fault> {
        let mishap = Packed::try_from(value)?;
        Ok(Self {
            message: String::from_utf8_lossy(mishap.element(0)?.text()?).into_owned(),
            at: Version(mishap.element(1)?.number()?),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Slice {
    pub begin: Bytes,
    pub version: Version,
    pub file: Bytes,
    pub bytes: i64,
}

impl Stored for Slice {
    fn packed(&self) -> Bytes {
        Bytes::from(&Packed(vec![
            Element::Text(self.begin.clone()),
            Element::Number(self.version.0),
            Element::Text(self.file.clone()),
            Element::Number(self.bytes),
        ]))
    }

    fn unpacked(value: &Bytes) -> Result<Self, Fault> {
        let slice = Packed::try_from(value)?;
        Ok(Self {
            begin: slice.element(0)?.text()?.clone(),
            version: Version(slice.element(1)?.number()?),
            file: slice.element(2)?.text()?.clone(),
            bytes: slice.element(3)?.number()?,
        })
    }
}

pub fn claims_of(agency: &[u8]) -> Directory<Bytes, Claim> {
    Directory::at([agency, b"tag->uid/"].concat().into())
}

pub fn last_restorable_of(tag: Bytes) -> Bytes {
    Subspace::starting_with(Bytes::from_static(BACKUP_AGENT))
        .within(LAST_RESTORABLE)
        .pack(Element::Text(tag))
}

pub fn claim_of(agency: &[u8], tag: &Bytes) -> Property<Claim> {
    claims_of(agency).entry(tag)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Binding {
    Validated,
    Loose,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Records {
    agency: &'static [u8],
    pub job: Uid,
    space: Subspace,
}

impl Records {
    pub fn of(agency: &'static [u8], job: Uid) -> Self {
        let space = [agency, b"uid->config/", &job.bytes()].concat();
        Self {
            agency,
            job,
            space: Subspace::starting_with(space.into()),
        }
    }

    pub fn tag(&self) -> Property<Bytes> {
        self.property("tag")
    }

    pub fn last_error(&self) -> Property<Mishap> {
        self.property("lastError")
    }

    pub fn last_error_per_type(&self) -> Directory<i64, Mishap> {
        self.directory("lastErrorPerType")
    }

    pub fn clear(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        transaction.clear(&self.space.range())
    }

    pub fn property<T: Stored>(&self, name: &'static str) -> Property<T> {
        Property::at(self.space.pack(name.as_bytes()))
    }

    pub fn directory<K: Stored, V: Stored>(&self, name: &'static str) -> Directory<K, V> {
        Directory::at(self.space.pack(name.as_bytes()))
    }

    pub fn collection<T: Stored>(&self, name: &'static str) -> Collection<T> {
        Collection::at(self.space.pack(name.as_bytes()))
    }

    pub fn tally(&self, name: &'static str) -> Tally {
        Tally::at(self.space.pack(name.as_bytes()))
    }

    pub async fn bind(
        &self,
        transaction: &impl Transaction,
        task: &impl Task,
        binding: Binding,
    ) -> Result<(), Fault> {
        JOB.set(task, &self.job);
        match binding {
            Binding::Loose => Ok(()),
            Binding::Validated => {
                let tag = self.tag().get(transaction).await?.ok_or(UNKNOWN_TAG)?;
                let claim = Claim {
                    job: self.job,
                    standing: Standing::Active,
                };
                let key = claim_of(self.agency, &tag).key;
                bind(task, &key, &claim.packed());
                Ok(())
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackupRecords(pub Records);

impl BackupRecords {
    pub fn of(job: Uid) -> Self {
        Self(Records::of(BACKUP_AGENT, job))
    }

    pub fn of_task(task: &impl Task) -> Result<Self, Fault> {
        JOB.demand(task).map(Self::of)
    }

    pub fn job(&self) -> Uid {
        self.0.job
    }

    pub fn tag(&self) -> Property<Bytes> {
        self.0.tag()
    }

    pub fn range_files(&self) -> Directory<Bytes, Slice> {
        self.0.directory("snapshotRangeFileMap")
    }

    pub fn range_file_count(&self) -> Tally {
        self.0.tally("snapshotRangeFileCount")
    }

    pub fn dispatched_ranges(&self) -> Directory<Bytes, bool> {
        self.0.directory("snapshotRangeDispatchMap")
    }

    pub fn first_interval_seconds(&self) -> Property<i64> {
        self.0.property("initialSnapshotIntervalSeconds")
    }

    pub fn interval_seconds(&self) -> Property<i64> {
        self.0.property("snapshotIntervalSeconds")
    }

    pub fn snapshot_begin(&self) -> Property<Version> {
        self.0.property("snapshotBeginVersion")
    }

    pub fn snapshot_target_end(&self) -> Property<Version> {
        self.0.property("snapshotTargetEndVersion")
    }

    pub fn batch_size(&self) -> Property<i64> {
        self.0.property("snapshotBatchSize")
    }

    pub fn batch_milestone(&self) -> Property<Bytes> {
        self.0.property("snapshotBatchFuture")
    }

    pub fn batch_dispatched(&self) -> Property<Bytes> {
        self.0.property("snapshotBatchDispatchDoneKey")
    }

    pub fn last_shards_behind(&self) -> Property<i64> {
        self.0.property("snapshotDispatchLastShardsBehind")
    }

    pub fn last_dispatch(&self) -> Property<Version> {
        self.0.property("snapshotDispatchLastVersion")
    }

    pub fn range_bytes(&self) -> Tally {
        self.0.tally("rangeBytesWritten")
    }

    pub fn log_bytes(&self) -> Tally {
        self.0.tally("logBytesWritten")
    }

    pub fn state(&self) -> Property<BackupState> {
        self.0.property("stateEnum")
    }

    pub fn container(&self) -> Bytes {
        self.0.property::<Bytes>("backupContainer").key
    }

    pub fn all_workers_started(&self) -> Bytes {
        self.0.property::<bool>("allWorkerStarted").key
    }

    pub fn has_workers(&self) -> Property<bool> {
        self.0.property("backupWorkerEnabled")
    }

    pub fn has_partitioned_logs(&self) -> Property<bool> {
        self.0.property("partitionedLogEnabled")
    }

    pub fn is_incremental_only(&self) -> Property<bool> {
        self.0.property("incrementalBackupOnly")
    }

    pub fn worker_saved(&self) -> Property<Version> {
        self.0.property("latestBackupWorkerSavedVersion")
    }

    pub fn stops_when_done(&self) -> Property<bool> {
        self.0.property("stopWhenDone")
    }

    pub fn encrypts_snapshots(&self) -> Property<bool> {
        self.0.property("enableSnapshotBackupEncryption")
    }

    pub fn latest_log_end(&self) -> Property<Version> {
        self.0.property("latestLogEndVersion")
    }

    pub fn latest_snapshot_end(&self) -> Property<Version> {
        self.0.property("latestSnapshotEndVersion")
    }

    pub fn first_snapshot_end(&self) -> Property<Version> {
        self.0.property("firstSnapshotEndVersion")
    }

    pub fn destination(&self) -> Property<Bytes> {
        self.0.property("destUidValue")
    }

    pub fn ranges(&self) -> Property<Ranges> {
        self.0.property("backupRanges")
    }

    pub async fn latest_restorable(
        &self,
        transaction: &impl Transaction,
    ) -> Result<Option<Version>, Fault> {
        transaction.claim(Privilege::ReadSystemKeys)?;
        transaction.claim(Privilege::ReadLockAware)?;
        let (last_log, first_snapshot, workers, partitioned, saved, incremental) = futures::try_join!(
            self.latest_log_end().get(transaction),
            self.first_snapshot_end().get(transaction),
            self.has_workers().get(transaction),
            self.has_partitioned_logs().get(transaction),
            self.worker_saved().get(transaction),
            self.is_incremental_only().get(transaction),
        )?;
        let logs = match (workers, partitioned) {
            (Some(true), Some(true)) => saved,
            _ => last_log,
        };
        Ok(match (logs, first_snapshot, incremental) {
            (Some(logs), Some(snapshot), _) if logs > snapshot => {
                Some(snapshot.max(Version(logs.0 - 1)))
            }
            (Some(logs), _, Some(true)) => Some(Version(logs.0 - 1)),
            _ => None,
        })
    }

    pub async fn begin_snapshot(
        &self,
        transaction: &impl Transaction,
        knobs: &Knobs,
        interval: Interval,
    ) -> Result<(), Fault> {
        let seconds = async {
            match interval {
                Interval::Seconds(seconds) => Ok(seconds),
                Interval::Usual => self.interval_seconds().demand(transaction).await,
            }
        };
        let (begin, seconds) = futures::try_join!(transaction.read_version(), seconds)?;
        self.range_files().clear(transaction)?;
        self.dispatched_ranges().clear(transaction)?;
        self.batch_size().clear(transaction)?;
        self.batch_milestone().clear(transaction)?;
        self.batch_dispatched().clear(transaction)?;
        let end = Version(begin.0 + seconds * knobs.versions_per_second);
        self.snapshot_begin().set(transaction, &begin)?;
        self.snapshot_target_end().set(transaction, &end)?;
        self.range_file_count().set(transaction, 0)?;
        self.last_dispatch().clear(transaction)?;
        self.last_shards_behind().clear(transaction)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interval {
    Usual,
    Seconds(i64),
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
