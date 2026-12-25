use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{
    database::{Database, Dialect, Privilege, Transaction, persevere},
    packed::{Element, Packed},
    progress::Epoch,
    uid::Uid,
    wire::Writer,
};

const CONFIGURATIONS: &[u8] = b"\xff\x02/backup-agent/uid->config/";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config(Bytes);

impl Config {
    pub fn of(job: Uid) -> Self {
        Self(job.write(Writer::starting_with(CONFIGURATIONS)).finish())
    }

    pub fn started_workers(&self) -> Bytes {
        self.property("startedBackupWorkers")
    }

    pub fn all_started(&self) -> Bytes {
        self.property("allWorkerStarted")
    }

    pub fn saved_version(&self) -> Bytes {
        self.property("latestBackupWorkerSavedVersion")
    }

    pub fn log_bytes(&self) -> Bytes {
        self.property("logBytesWritten")
    }

    pub fn ranges(&self) -> Bytes {
        self.property("backupRanges")
    }

    fn property(&self, name: &'static str) -> Bytes {
        let name = Packed(vec![Element::Text(Bytes::from_static(name.as_bytes()))]);
        [self.0.as_ref(), &Bytes::from(&name)].concat().into()
    }
}

pub fn packed_number(number: i64) -> Bytes {
    Bytes::from(&Packed(vec![Element::Number(number)]))
}

pub fn unpacked_number(value: &Bytes) -> Result<i64, Fault> {
    Packed::try_from(value)?
        .0
        .first()
        .ok_or_else(|| Fault::violated("a packed value has an element"))?
        .number()
}

pub fn unpacked_version(value: &Bytes) -> Result<Version, Fault> {
    unpacked_number(value).map(Version)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Enrollment {
    pub epoch: Epoch,
    pub worker: u16,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Enrollments(pub Vec<Enrollment>);

impl From<&Enrollments> for Bytes {
    fn from(enrollments: &Enrollments) -> Self {
        let elements = enrollments.0.iter().map(|enrollment| {
            let pair = Packed(vec![
                Element::Number(enrollment.epoch.0 as i64),
                Element::Number(i64::from(enrollment.worker)),
            ]);
            Element::Text(Self::from(&pair))
        });
        Self::from(&Packed(elements.collect()))
    }
}

impl TryFrom<&Bytes> for Enrollments {
    type Error = Fault;

    fn try_from(value: &Bytes) -> Result<Self, Fault> {
        Packed::try_from(value)?
            .0
            .iter()
            .map(|element| {
                let Packed(pair) = Packed::try_from(element.text()?)?;
                match pair.as_slice() {
                    [epoch, worker] => Ok(Enrollment {
                        epoch: Epoch(epoch.number()? as u64),
                        worker: worker.number()? as u16,
                    }),
                    _ => Err(Fault::violated("an enrollment is a pair")),
                }
            })
            .collect::<Result<_, _>>()
            .map(Self)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ranges(pub Vec<KeyRange>);

impl From<&Ranges> for Bytes {
    fn from(ranges: &Ranges) -> Self {
        let elements = ranges.0.iter().map(|range| {
            let ends = [range.begin(), range.end()];
            let pair = Packed(ends.map(|end| Element::Text(end.clone())).into());
            Element::Text(Self::from(&pair))
        });
        Self::from(&Packed(elements.collect()))
    }
}

impl TryFrom<&Bytes> for Ranges {
    type Error = Fault;

    fn try_from(value: &Bytes) -> Result<Self, Fault> {
        Packed::try_from(value)?
            .0
            .iter()
            .map(|element| {
                let Packed(pair) = Packed::try_from(element.text()?)?;
                match pair.as_slice() {
                    [begin, end] => KeyRange::new(begin.text()?.clone(), end.text()?.clone())
                        .map_err(Fault::genuine),
                    _ => Err(Fault::violated("a backup range is a pair")),
                }
            })
            .collect::<Result<_, _>>()
            .map(Self)
    }
}

impl Ranges {
    pub async fn load(database: impl Database, job: Uid) -> Result<Option<Self>, Fault> {
        persevere(
            &database.begin(Dialect::ReadsItsWrites),
            &[Privilege::SystemKeys, Privilege::LockAware],
            async |transaction| {
                let ranges = transaction.property(&Config::of(job).ranges()).await?;
                let ranges = ranges.as_ref().map(Self::try_from).transpose()?;
                transaction.commit().await?;
                Ok(ranges)
            },
        )
        .await
    }
}
