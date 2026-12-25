use bytes::Bytes;
use crustacean_core::{key::KeyRange, tag::Tag, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{
    progress::Epoch,
    uid::Uid,
    wire::{Reader, Writer},
};

pub const INVALID: Version = Version(-1);

pub const STARTED: &[u8] = b"\xff\x02/backupStarted";
pub const PAUSED: &[u8] = b"\xff\x02/backupPaused";

const PROGRESS: &[u8] = b"\xff\x02/backupProgress/";
const STARTED_PROTOCOL: u64 = 0x0FDB_00B0_6201_0001;
const PROGRESS_PROTOCOL: u64 = 0x0FDB_00B0_6301_0000;

pub fn progress_of(worker: Uid) -> Bytes {
    worker.write(Writer::starting_with(PROGRESS)).finish()
}

pub fn all_progress() -> KeyRange {
    KeyRange::starting_with(Bytes::from_static(PROGRESS))
}

pub fn worker_of(progress_key: &[u8]) -> Result<Uid, Fault> {
    let id = progress_key
        .strip_prefix(PROGRESS)
        .ok_or_else(|| Fault::violated("a progress key has its prefix"))?;
    Uid::read(&mut Reader::new(id))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkerStatus {
    pub epoch: Epoch,
    pub version: Version,
    pub tag: Tag,
    pub total_tags: i32,
}

impl TryFrom<&Bytes> for WorkerStatus {
    type Error = Fault;

    fn try_from(encoded: &Bytes) -> Result<Self, Fault> {
        let mut reader = Reader::versioned(encoded)?;
        Ok(Self {
            epoch: Epoch(reader.u64()?),
            version: reader.version()?,
            tag: reader.tag()?,
            total_tags: reader.i32()?,
        })
    }
}

impl WorkerStatus {
    pub fn write(&self, writer: Writer) -> Writer {
        writer
            .u64(self.epoch.0)
            .version(self.version)
            .tag(self.tag)
            .i32(self.total_tags)
    }
}

impl From<&WorkerStatus> for Bytes {
    fn from(status: &WorkerStatus) -> Self {
        status
            .write(Writer::default().u64(PROGRESS_PROTOCOL))
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Job {
    pub id: Uid,
    pub version: Version,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Jobs(pub Vec<Job>);

impl From<&Jobs> for Bytes {
    fn from(jobs: &Jobs) -> Self {
        let writer = Writer::default()
            .u64(STARTED_PROTOCOL)
            .i32(jobs.0.len() as i32);
        jobs.0
            .iter()
            .fold(writer, |writer, job| {
                job.id.write(writer).version(job.version)
            })
            .finish()
    }
}

impl TryFrom<&Bytes> for Jobs {
    type Error = Fault;

    fn try_from(encoded: &Bytes) -> Result<Self, Fault> {
        match encoded.is_empty() {
            true => Ok(Self::default()),
            false => {
                let mut reader = Reader::versioned(encoded)?;
                let count = reader.i32()?;
                (0..count)
                    .map(|_| {
                        Ok(Job {
                            id: Uid::read(&mut reader)?,
                            version: reader.version()?,
                        })
                    })
                    .collect::<Result<_, _>>()
                    .map(Self)
            }
        }
    }
}
