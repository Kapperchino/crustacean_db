use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Transaction, persevere},
    wire::{Reader, Writer},
};
use crustacean_blob::migration::Phase;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{event::Event, fault::Fault, host::Host};

use crate::{
    paging::{PageRows, Pages},
    records::PROTOCOL,
};

const COMMANDS: &[u8] = b"\xff\x02/blobRestoreCommand/";
const ARGUMENTS: &[u8] = b"\xff\x02/blobRestoreArgs/";
const PHASES: usize = 8;
const RESTORE_ERROR: ErrorCode = ErrorCode(2301);
const PRIVILEGES: &[Privilege] = &[
    Privilege::FirstInLine,
    Privilege::SystemKeys,
    Privilege::LockAware,
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    pub phase: u32,
    pub progress: i32,
    pub started: Vec<i64>,
    pub error: Option<Bytes>,
}

fn phase_code(phase: Phase) -> u32 {
    match phase {
        Phase::Init => 0,
        Phase::StartingMigrator => 1,
        Phase::LoadingManifest => 2,
        Phase::LoadedManifest => 3,
        Phase::CopyingData => 4,
        Phase::ApplyingLogs => 5,
        Phase::Done => 6,
        Phase::Error => 7,
    }
}

impl From<Phase> for Status {
    fn from(phase: Phase) -> Self {
        Self {
            phase: phase_code(phase),
            progress: 0,
            started: Vec::new(),
            error: None,
        }
    }
}

impl Status {
    pub fn failed(message: Bytes) -> Self {
        Self {
            error: Some(message),
            ..Self::from(Phase::Error)
        }
    }

    pub fn phase(&self) -> Option<Phase> {
        Phase::new(self.phase)
    }

    pub fn is_unfinished(&self) -> bool {
        self.phase < phase_code(Phase::Done)
    }

    fn is_over(&self) -> bool {
        self.phase == phase_code(Phase::Done)
    }

    pub fn encoded(&self) -> Bytes {
        Writer::default()
            .u64(PROTOCOL)
            .bytes(&self.fields())
            .finish()
    }

    pub fn fields(&self) -> Bytes {
        let writer = Writer::default()
            .i32(self.phase as i32)
            .i32(self.progress)
            .i32(self.started.len() as i32);
        let writer = self
            .started
            .iter()
            .fold(writer, |writer, moment| writer.u64(*moment as u64));
        match &self.error {
            Some(error) => writer.bytes(&[1]).text(error).finish(),
            None => writer.bytes(&[0]).finish(),
        }
    }

    pub fn decoded(stored: &[u8]) -> Result<Self, Fault> {
        let mut reader = Reader::versioned(stored)?;
        let phase = reader.i32()? as u32;
        let progress = reader.i32()?;
        let started = (0..reader.i32()?)
            .map(|_| reader.u64().map(|moment| moment as i64))
            .collect::<Result<Vec<_>, _>>()?;
        let error = match reader.array()? {
            [0] => None,
            [_] => Some(Bytes::copy_from_slice(reader.text()?)),
        };
        Ok(Self {
            phase,
            progress,
            started,
            error,
        })
    }

    fn after(mut self, former: &Self, now: f64) -> Self {
        self.started = former.started.clone();
        if self.phase != former.phase {
            self.started.resize(PHASES, 0);
            if let Some(moment) = self.started.get_mut(self.phase as usize) {
                *moment = now as i64;
            }
        }
        self
    }
}

pub fn command_key(range: &KeyRange) -> Bytes {
    Writer::starting_with(COMMANDS).range(range).finish()
}

pub fn argument_key(range: &KeyRange) -> Bytes {
    Writer::starting_with(ARGUMENTS).range(range).finish()
}

pub fn encoded_argument(target: Option<Version>) -> Bytes {
    let writer = Writer::default().u64(PROTOCOL);
    match target {
        Some(version) => writer.bytes(&[1]).version(version),
        None => writer.bytes(&[0]),
    }
    .finish()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Progress {
    pub range: KeyRange,
    pub status: Status,
}

#[derive(Clone)]
pub struct Restoration<H, D> {
    pub host: H,
    pub database: D,
    pub range: KeyRange,
    pub page: PageRows,
}

struct Found {
    range: KeyRange,
    value: Bytes,
}

impl<H: Host, D: Database> Restoration<H, D> {
    async fn find(
        &self,
        transaction: &D::Transaction,
        section: &'static [u8],
    ) -> Result<Option<Found>, Fault> {
        let whole = KeyRange::starting_with(Bytes::from_static(section));
        let mut pages = Pages::new(transaction, &whole, self.page);
        let mut found = None;
        while let (None, Some(page)) = (&found, pages.next().await?) {
            for row in page {
                let range = Reader::new(&row.key[section.len()..]).range()?;
                if found.is_none() && self.range.intersects(&range) {
                    found = Some(Found {
                        range,
                        value: row.value,
                    });
                }
            }
        }
        Ok(found)
    }

    pub async fn progress(&self) -> Result<Option<Progress>, Fault> {
        persevere(
            &self.database.begin(Dialect::Native),
            PRIVILEGES,
            async |transaction| {
                self.find(transaction, COMMANDS)
                    .await?
                    .map(|found| {
                        Ok(Progress {
                            range: found
                                .range
                                .since(self.range.begin())
                                .until(self.range.end()),
                            status: Status::decoded(&found.value)?,
                        })
                    })
                    .transpose()
            },
        )
        .await
    }

    pub async fn is_running(&self) -> Result<bool, Fault> {
        let progress = self.progress().await?;
        Ok(progress
            .is_some_and(|progress| !progress.range.is_empty() && !progress.status.is_over()))
    }

    pub async fn target(&self, default: Version) -> Result<Version, Fault> {
        let argument = persevere(
            &self.database.begin(Dialect::Native),
            PRIVILEGES,
            async |transaction| {
                self.find(transaction, ARGUMENTS)
                    .await?
                    .map(|found| {
                        let mut reader = Reader::versioned(&found.value)?;
                        match reader.array()? {
                            [0] => Ok(None),
                            [_] => reader.version().map(Some),
                        }
                    })
                    .transpose()
            },
        )
        .await?;
        Ok(argument.flatten().unwrap_or(default))
    }

    pub async fn advance(&self, status: Status, expected: Option<Phase>) -> Result<(), Fault> {
        let key = command_key(&self.range);
        persevere(
            &self.database.begin(Dialect::Native),
            PRIVILEGES,
            async |transaction| {
                let former = transaction.get(&key).await?;
                let former = former.as_deref().map(Status::decoded).transpose()?;
                let status = match (&former, expected.map(phase_code)) {
                    (Some(former), Some(expected)) if former.phase != expected => {
                        self.host.report(
                            Event::info(c"BlobRestoreUnexpectedPhase")
                                .unnamed()
                                .detail(c"Expected", i64::from(expected))
                                .detail(c"Current", i64::from(former.phase)),
                        );
                        Err(Fault::genuine(RESTORE_ERROR))
                    }
                    (Some(former), _) => Ok(status.clone().after(former, self.host.now())),
                    (None, _) => Ok(status.clone()),
                }?;
                transaction.set(&key, &status.encoded())?;
                transaction.commit().await?;
                self.host.report(
                    Event::info(c"BlobRestoreUpdatePhase")
                        .unnamed()
                        .detail(c"Phase", i64::from(status.phase)),
                );
                Ok(())
            },
        )
        .await
    }
}
