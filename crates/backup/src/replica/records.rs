use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;

use crate::{
    database::Transaction,
    file::{schema::Tally, status::BackupState},
    subspace::Subspace,
    task_bucket::task::Task,
    uid::Uid,
    wire::Reader,
};

pub const REPLICATION: &[u8] = b"\xff\x02/db-backup-agent/";
pub const COPIED_LOGS: &[u8] = b"\xff\x02/alog/";
pub const APPLIED_END: &[u8] = b"\xff/applyMutationsEnd/";
pub const APPLIED_BEGIN: &[u8] = b"\xff/applyMutationsBegin/";
pub const ADDED_PREFIX: &[u8] = b"\xff/applyMutationsAddPrefix/";
pub const REMOVED_PREFIX: &[u8] = b"\xff/applyMutationsRemovePrefix/";
pub const RANGE_VERSIONS: &[u8] = b"\xff/applyMutationsKeyVersionMap/";
pub const RANGE_VERSION_COUNT: &[u8] = b"\xff\x02/applyMutationsKeyVersionCount/";

pub const LOG: &str = "config_log_uid";
pub const FOLDER: &str = "config_folderid";
pub const DESTINATION: &str = "destUid";
pub const ADDED: &str = "add_prefix";
pub const REMOVED: &str = "remove_prefix";
pub const RANGES: &str = "config_backup_ranges";
pub const TAG: &str = "tagname";
pub const BEGIN_VERSION: &str = "beginVersion";
pub const PREVIOUS_VERSION: &str = "prevBeginVersion";
pub const END_VERSION: &str = "endVersion";
pub const BEGIN_KEY: &str = "beginKey";
pub const END_KEY: &str = "endKey";

pub const STATUS: &str = "state_status";
pub const STOPPED_AT: &str = "state_stop";
pub const COPY_STOPS_AT: &str = "copy_stop";
pub const LOGS_BEGIN: &str = "last_begin_version";
pub const STATE_TAG: &str = "config_backup_tag";
pub const STOPS_WHEN_DONE: &str = "config_stop_when_done";
pub const DR_VERSION: &str = "drVersion";
pub const START_VERSION: &str = "backupStartVersion";
const COPIED_RANGES: &str = "range_versions";

pub const LATEST_DR_VERSION: i32 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaRecords {
    pub log: Bytes,
}

impl ReplicaRecords {
    pub fn of(job: Uid) -> Self {
        Self { log: job.bytes() }
    }

    pub fn of_task(task: &impl Task) -> Self {
        Self {
            log: task.demand(LOG.as_bytes()),
        }
    }

    pub fn job(&self) -> Result<Uid, Fault> {
        Uid::read(&mut Reader::new(&self.log))
    }

    pub fn states(&self) -> Subspace {
        self.space("state")
    }

    pub fn config(&self) -> Subspace {
        self.space("config")
    }

    pub fn source_states(&self) -> Subspace {
        self.space("source_states")
    }

    pub fn errors(&self) -> Subspace {
        self.space("errors")
    }

    pub fn state(&self, name: &'static str) -> Bytes {
        self.states().pack(name.as_bytes())
    }

    pub fn setting(&self, name: &'static str) -> Bytes {
        self.config().pack(name.as_bytes())
    }

    pub fn source_state(&self, name: &'static str) -> Bytes {
        self.source_states().pack(name.as_bytes())
    }

    pub fn error(&self) -> Bytes {
        agent_space("errors").pack(self.log.clone())
    }

    pub fn copied_ranges(&self) -> Subspace {
        self.config().within(COPIED_RANGES.as_bytes())
    }

    pub fn under(&self, prefix: &[u8]) -> Bytes {
        [prefix, &self.log].concat().into()
    }

    pub fn tallies(&self) -> Subspace {
        Subspace::starting_with([REPLICATION, b"uid->config/", &self.log].concat().into())
    }

    pub fn range_bytes(&self) -> Tally {
        self.tally("rangeBytesWritten")
    }

    pub fn log_bytes(&self) -> Tally {
        self.tally("logBytesWritten")
    }

    fn tally(&self, name: &'static str) -> Tally {
        Tally::at(self.tallies().pack(name.as_bytes()))
    }

    fn space(&self, name: &'static str) -> Subspace {
        agent_space(name).within(self.log.clone())
    }
}

pub fn agent_space(name: &'static str) -> Subspace {
    Subspace::starting_with(Bytes::from_static(REPLICATION)).within(name.as_bytes())
}

pub fn version_in(value: &[u8]) -> Result<Version, Fault> {
    Reader::new(value).version()
}

pub fn version_value(version: Version) -> [u8; 8] {
    version.0.to_le_bytes()
}

pub async fn version_at(
    transaction: &impl Transaction,
    key: &[u8],
) -> Result<Option<Version>, Fault> {
    let value = transaction.get(key).await?;
    value.as_deref().map(version_in).transpose()
}

pub fn version_of(task: &impl Task, name: &str) -> Result<Version, Fault> {
    version_in(&task.demand(name.as_bytes()))
}

pub fn set_status(
    transaction: &impl Transaction,
    key: &[u8],
    state: BackupState,
) -> Result<(), Fault> {
    transaction.set(key, state.text().as_bytes())
}
