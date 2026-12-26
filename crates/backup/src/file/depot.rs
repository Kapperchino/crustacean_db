use std::{cell::OnceCell, rc::Rc};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Operation},
};

use crate::{
    database::{Privilege, Transaction, transact},
    file::{decoding::Unsealer, encrypted::Vault},
    file::{
        logs::Blocks,
        records::{BackupRecords, Binding, JOB, Mishap, Records},
        restoring::{moving::Moving, records::RestoreFile},
        schema::{MISSING, Parameter, Setting},
        submission::{Founded, Place},
    },
    replica::grouping::Origin,
    services::LogFile,
    task_bucket::{
        bucket::Bucket,
        milestone::{Milestone, Milestones},
        task::{self, DONE, Description, KIND, Priority, Task, VERSION},
        workshop::{TransactionOf, Workshop},
    },
    trace::{Printable, blame, unsigned},
};

pub const ACCESS: [Privilege; 2] = [Privilege::SystemKeys, Privilege::LockAware];
pub const HELD_BACK: &[u8] = b"OnSetAddTask";
pub const SCHEDULED_AT: Parameter<Version> = Parameter::named("scheduledVersion");
const UNSUPPORTED: Fault = Fault::genuine(crustacean_core::error::ErrorCode(2381));

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Knobs {
    pub versions_per_second: i64,
    pub poll_versions_per_second: i64,
    pub least_wait_seconds: f64,
    pub block_versions: i64,
    pub row_limit: i64,
    pub lock_bytes: i64,
    pub row_bytes: i64,
    pub shard_tasks: i64,
    pub log_blocks: i64,
    pub range_file_block_bytes: i64,
    pub log_file_block_bytes: i64,
    pub dispatched_tasks: i64,
    pub dispatch_seconds: i64,
    pub poll_seconds: i64,
    pub restore_tasks: i64,
    pub restore_batch: i64,
    pub restore_write_bytes: i64,
    pub restore_ranges: i64,
    pub spin_seconds: f64,
    pub highest_priority: u32,
}

impl Knobs {
    pub fn blocks(&self) -> Blocks {
        Blocks {
            versions: self.block_versions,
            versions_per_hash: self.block_versions,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Encryption {
    Off,
    ClusterAware,
    DomainAware,
}

impl Encryption {
    pub fn text(self) -> &'static str {
        match self {
            Self::Off => "disabled",
            Self::ClusterAware => "cluster_aware",
            Self::DomainAware => "domain_aware",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Configuration {
    pub workers: Workers,
    pub encryption: Encryption,
    pub tenancy: Tenancy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tenancy {
    Required,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Workers {
    Enabled,
    Disabled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RangeFileName {
    pub snapshot_begin: Version,
    pub files_before: i64,
    pub version: Version,
    pub block_bytes: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyMap {
    Included,
    Omitted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    pub files: Vec<Bytes>,
    pub ranges: Vec<KeyRange>,
    pub bytes: i64,
    pub key_map: KeyMap,
}

pub trait Archive: Clone + 'static {
    type File: LogFile;
    type Source: Source;
    type Account: Account<Self::Database>;
    type Database;

    fn place(&self) -> Place;
    fn describe(&self, depth: Depth) -> Operation<Self::Account>;
    fn through_proxy(&self) -> Result<Self, Fault>;
    fn open(&self, name: &Bytes) -> Operation<Self::Source>;
    fn restorable(&self, wanted: Wanted<'_>) -> Operation<Option<Restorable>>;
    fn create_log(&self, begin: Version, end: Version, block_bytes: i64) -> Operation<Self::File>;
    fn create_range(&self, name: RangeFileName) -> Operation<Self::File>;
    fn conclude_snapshot(&self, manifest: &Manifest) -> Operation<()>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Block {
    pub offset: i64,
    pub bytes: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Depth {
    Surface,
    Deep,
}

pub trait Account<D>: 'static {
    fn date(&self, database: &D) -> Operation<()>;
    fn text(&self) -> String;
    fn last_restorable(&self) -> Option<Version>;
    fn logs_end(&self) -> Option<Version>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Consistency {
    LogsOnly,
    Complete,
}

pub struct Wanted<'a> {
    pub version: Version,
    pub begin: Version,
    pub ranges: &'a [KeyRange],
    pub consistency: Consistency,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Restorable {
    pub snapshot_begin: Version,
    pub ranges: Vec<RestoreFile>,
    pub logs: Vec<RestoreFile>,
}

pub trait Tenants: Clone + 'static {
    fn check(&self, key: &[u8]) -> Operation<()>;
    fn knows(&self, tenant: i64) -> Operation<Option<()>>;
}

pub trait Source: 'static {
    fn name(&self) -> String;
    fn read_ranges(&self, block: Block) -> Operation<Bytes>;
    fn read_logs(&self, block: Block) -> Operation<Bytes>;
}

pub type SourceOf<D> = <<D as Depot>::Archive as Archive>::Source;
pub type FileOf<D> = <<D as Depot>::Archive as Archive>::File;

pub trait Keeper: Workshop {
    fn read_limit(&self) -> i32;
    fn row_bytes(&self) -> i64;
    fn milestones(&self) -> &Milestones;
    fn explain(&self, fault: Fault) -> String;
    fn dated(&self, epochs: i64) -> String;
    fn database_of(&self, transaction: &TransactionOf<Self>) -> Self::Database;
}

impl<K: Keeper> Origin for K {
    type Host = K::Host;
    type Database = K::Database;

    fn host(&self) -> &K::Host {
        Workshop::host(self)
    }

    fn read_limit(&self) -> i32 {
        Keeper::read_limit(self)
    }
}

pub trait Depot: Keeper {
    type Archive: Archive<Database = Self::Database>;
    type Tenants: Tenants;
    type Vault: Vault + Unsealer;

    fn knobs(&self) -> &Knobs;
    fn meet_agent(&self);
    fn archive(&self, described: &Bytes) -> Result<Self::Archive, Fault>;
    fn open(&self, place: &Place) -> Result<Self::Archive, Fault>;
    fn order_text(&self, order: &Order<'_>) -> Bytes;
    fn found(&self, place: &Place) -> Operation<Founded>;
    fn describe(&self, place: &Place) -> Result<Bytes, Fault>;
    fn standard_ranges(&self) -> Vec<KeyRange>;
    fn configuration(&self, database: &Self::Database) -> Operation<Configuration>;
    fn enable_workers(&self, database: &Self::Database) -> Operation<()>;
    fn tenants(&self, database: &Self::Database) -> Operation<Self::Tenants>;
    fn vault(&self, database: &Self::Database) -> Self::Vault;
}

pub struct Order<'a> {
    pub index: i32,
    pub tag: Bytes,
    pub place: &'a Place,
    pub version: Version,
    pub range: &'a KeyRange,
    pub moving: &'a Moving,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Trade {
    pub name: &'static str,
    pub version: u32,
}

pub enum Completion {
    Joining(Milestone),
    Signalling(Bytes),
}

pub struct Errand<'a> {
    pub trade: Trade,
    pub priority: Priority,
    pub completion: Completion,
    pub after: Option<Milestone>,
    pub binding: Binding,
    pub records: &'a Records,
    pub settings: Vec<Setting>,
}

impl<'a> Errand<'a> {
    pub fn new(trade: Trade, records: &'a Records, completion: Completion) -> Self {
        Self {
            trade,
            priority: Priority::LOWEST,
            completion,
            after: None,
            binding: Binding::Validated,
            records,
            settings: Vec::new(),
        }
    }
}

pub struct Shop<D: Keeper> {
    pub depot: D,
    pub bucket: Rc<Bucket>,
}

impl<D: Keeper> Clone for Shop<D> {
    fn clone(&self) -> Self {
        Self {
            depot: self.depot.clone(),
            bucket: self.bucket.clone(),
        }
    }
}

impl<D: Keeper> Shop<D> {
    pub fn host(&self) -> &D::Host {
        self.depot.host()
    }

    pub fn milestone(&self, key: Bytes) -> Milestone {
        let key = match key.is_empty() {
            true => self.depot.unique_id().to_string().into(),
            false => key,
        };
        self.depot.milestones().find(key)
    }

    pub fn done(&self, task: &D::Task) -> Milestone {
        self.milestone(task.demand(DONE))
    }

    pub async fn current_version(&self, transaction: &TransactionOf<D>) -> Result<Version, Fault> {
        transaction.read_version().await
    }

    pub fn create_milestone(&self, transaction: &TransactionOf<D>) -> Result<Milestone, Fault> {
        self.depot.milestones().create(&self.depot, transaction)
    }

    pub async fn reach(
        &self,
        milestone: Milestone,
        transaction: &TransactionOf<D>,
    ) -> Result<(), Fault> {
        milestone
            .reach(self.depot.clone(), transaction.clone())
            .await
    }

    pub async fn settle(
        &self,
        transaction: &TransactionOf<D>,
        task: &D::Task,
    ) -> Result<(), Fault> {
        self.settle_with(self.done(task), transaction, task).await
    }

    pub async fn settle_with(
        &self,
        done: Milestone,
        transaction: &TransactionOf<D>,
        task: &D::Task,
    ) -> Result<(), Fault> {
        let reached = self.reach(done, transaction);
        futures::try_join!(reached, async { self.finish(transaction, task) }).map(|_| ())
    }

    pub fn finish(&self, transaction: &TransactionOf<D>, task: &D::Task) -> Result<(), Fault> {
        self.bucket.finish(transaction, task)
    }

    pub async fn keep_running(
        &self,
        transaction: &TransactionOf<D>,
        task: &D::Task,
    ) -> Result<(), Fault> {
        self.bucket
            .keep_running(&self.depot, transaction, task)
            .await
    }

    pub async fn completion_key(
        &self,
        transaction: &TransactionOf<D>,
        completion: Completion,
    ) -> Result<Bytes, Fault> {
        match completion {
            Completion::Signalling(key) => Ok(key),
            Completion::Joining(milestone) => {
                let milestones = self.depot.milestones().clone();
                milestone
                    .joined(milestones, self.depot.clone(), transaction.clone())
                    .await
            }
        }
    }
}

impl<D: Depot> Shop<D> {
    pub fn knobs(&self) -> &Knobs {
        self.depot.knobs()
    }

    pub async fn open_archive(
        &self,
        archive: &OnceCell<D::Archive>,
        transaction: &TransactionOf<D>,
        records: &BackupRecords,
    ) -> Result<(), Fault> {
        match archive.get() {
            Some(_) => Ok(()),
            None => {
                let described = transaction.property(&records.container()).await?;
                let opened = self.depot.archive(&described.ok_or(MISSING)?)?;
                archive.get_or_init(|| opened);
                Ok(())
            }
        }
    }

    pub fn priority_of(&self, task: &D::Task) -> Result<Priority, Fault> {
        let stored = task.find(task::PRIORITY);
        Priority::stored(stored.as_ref(), Priority(self.knobs().highest_priority))
    }

    pub async fn send(
        &self,
        transaction: &TransactionOf<D>,
        errand: Errand<'_>,
    ) -> Result<Bytes, Fault> {
        ACCESS
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        let done = self.completion_key(transaction, errand.completion).await?;
        let task = self.depot.blank_task();
        Description {
            kind: errand.trade.name.as_bytes(),
            version: errand.trade.version,
            done: &done,
            priority: errand
                .priority
                .limited(Priority(self.knobs().highest_priority)),
        }
        .describe(&task);
        errand
            .records
            .bind(transaction, &task, errand.binding)
            .await?;
        errand
            .settings
            .iter()
            .for_each(|setting| task.set(setting.name.as_bytes(), &setting.value));
        match errand.after {
            None => self.bucket.add(&self.depot, transaction, &task),
            Some(milestone) => {
                milestone
                    .react_by_adding(self.depot.clone(), transaction.clone(), task)
                    .await?;
                Ok(Bytes::from_static(HELD_BACK))
            }
        }
    }

    pub async fn check_version(
        &self,
        database: &D::Database,
        task: &D::Task,
        trade: Trade,
    ) -> Result<(), Fault> {
        let version = task::version(self.host(), task.find(VERSION).as_ref())?;
        match version > trade.version {
            false => Ok(()),
            true => {
                self.host().report(
                    unsigned(Severity::Warning, c"BA_BackupRangeTaskFuncExecute")
                        .detail(c"TaskVersion", i64::from(version))
                        .detail(c"Name", trade.name)
                        .detail(c"Version", i64::from(trade.version)),
                );
                if JOB.find(task)?.is_some() {
                    let message = format!(
                        "{} task version `{version}' is greater than supported version `{}'",
                        String::from_utf8_lossy(&task.demand(KIND)),
                        trade.version,
                    );
                    self.blame(
                        database,
                        &BackupRecords::of_task(task)?,
                        UNSUPPORTED,
                        message,
                    )
                    .await?;
                }
                Err(UNSUPPORTED)
            }
        }
    }

    pub fn complaint(&self, task: &D::Task, fault: Fault) -> String {
        let reason = self.depot.explain(fault);
        format!("'{reason}' on '{}'", Printable(&task.demand(KIND)))
    }

    pub async fn blame(
        &self,
        database: &D::Database,
        records: &BackupRecords,
        fault: Fault,
        message: String,
    ) -> Result<(), Fault> {
        match records.job().is_valid() {
            false => {
                blame(
                    self.host(),
                    unsigned(Severity::Error, c"FileBackupErrorNoUID")
                        .detail(c"Description", message),
                    fault,
                );
                Ok(())
            }
            true => {
                blame(
                    self.host(),
                    unsigned(Severity::Warning, c"FileBackupError")
                        .detail(c"BackupUID", records.job())
                        .detail(c"Description", message.clone())
                        .detail(c"TaskInstance", 0_i64),
                    fault,
                );
                self.record_error(database, &records.0, fault, message)
                    .await
            }
        }
    }

    pub async fn record_error(
        &self,
        database: &D::Database,
        records: &Records,
        fault: Fault,
        message: String,
    ) -> Result<(), Fault> {
        transact(database, async |transaction| {
            ACCESS
                .iter()
                .try_for_each(|privilege| transaction.claim(*privilege))?;
            let at = transaction.read_version().await?;
            let mishap = Mishap {
                message: message.clone(),
                at,
            };
            records.last_error().set(transaction, &mishap)?;
            let code = i64::from(fault.code.0);
            records
                .last_error_per_type()
                .entry(&code)
                .set(transaction, &mishap)
        })
        .await
    }
}
