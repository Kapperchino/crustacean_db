use bytes::{Buf, Bytes};
use crustacean_core::{error::ErrorCode, system::IDEMPOTENCY_IDS};
use crustacean_runtime::{
    coded,
    fault::Fault,
    host::{Host, Operation},
    witness::{unless_abandoned, witnessed},
};
use futures::future::{Either, select};

use crate::{journey::Shard, retreat::CommitFailure};

const MISFORTUNES: [ErrorCode; 5] = [
    ErrorCode::NOT_COMMITTED,
    ErrorCode::TRANSACTION_TOO_OLD,
    ErrorCode::COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED,
    ErrorCode::GRV_PROXY_MEMORY_LIMIT_EXCEEDED,
    ErrorCode::COMMIT_UNKNOWN_RESULT,
];
const LIFE_OF_A_WRITE: f64 = 5e6;
const NO_VERSION: i64 = -1;
const EARLIEST_PROTOCOL: u64 = 0x0FDB_00A2_0006_0001;
const FIRST_FUTURE_PROTOCOL: u64 = 0x0FDB_00B0_7500_0000;
const PROTOCOL_BITS: u64 = 0x0FFF_FFFF_FFFF_FFFF;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Moment {
    BeforeStart,
    AfterCommit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Receipt {
    Committed,
    Conflicting,
}

impl From<i64> for Receipt {
    fn from(version: i64) -> Self {
        match version {
            NO_VERSION => Self::Conflicting,
            _ => Self::Committed,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct CommitRecord {
    pub version: i64,
    pub batch: u16,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub key: Bytes,
    pub value: Bytes,
}

coded!(Row { key, value });

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rows {
    pub rows: Vec<Row>,
    pub more: bool,
}

coded!(Rows { rows, more });

fn malformed<T>(_: T) -> Fault {
    Fault::violated("a record of idempotency ids is complete")
}

fn next_id(record: &mut Bytes) -> Result<(Bytes, u8), Fault> {
    let len = usize::from(record.try_get_u8().map_err(malformed)?);
    let id = (len <= record.len())
        .then(|| record.split_to(len))
        .ok_or_else(|| malformed(()))?;
    Ok((id, record.try_get_u8().map_err(malformed)?))
}

impl Row {
    fn mentions(&self, id: &[u8]) -> bool {
        self.value.windows(id.len()).any(|part| part == id)
    }

    fn recorded_as(&self, low: u8) -> Result<CommitRecord, Fault> {
        let mut key = self.key.slice(IDEMPOTENCY_IDS.len().min(self.key.len())..);
        let version = key.try_get_i64().map_err(malformed)?;
        let high = key.try_get_u8().map_err(malformed)?;
        Ok(CommitRecord {
            version,
            batch: u16::from_be_bytes([high, low]),
        })
    }

    fn ids(&self) -> Result<impl Iterator<Item = Result<(Bytes, u8), Fault>>, Fault> {
        let mut record = self.value.clone();
        let protocol = record.try_get_u64_le().map_err(malformed)?;
        let _recorded_at = record.try_get_i64_le().map_err(malformed)?;
        (EARLIEST_PROTOCOL..FIRST_FUTURE_PROTOCOL)
            .contains(&(protocol & PROTOCOL_BITS))
            .then_some(std::iter::from_fn(move || {
                (!record.is_empty()).then(|| next_id(&mut record))
            }))
            .ok_or(Fault::genuine(ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION))
    }

    pub fn commit_of(&self, id: &[u8]) -> Result<Option<CommitRecord>, Fault> {
        match self.mentions(id) {
            false => Ok(None),
            true => self
                .ids()?
                .find(|entry| entry.as_ref().map_or(true, |(found, _)| found == id))
                .transpose()?
                .map(|(_, low)| self.recorded_as(low))
                .transpose(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Period {
    pub first: i64,
    pub last: i64,
}

impl Period {
    pub fn since(snapshot: i64) -> Self {
        Self {
            first: snapshot,
            last: (snapshot as f64 + LIFE_OF_A_WRITE) as i64,
        }
    }

    pub fn records(&self) -> Shard {
        let key = |version: i64| Bytes::from([IDEMPOTENCY_IDS, &version.to_be_bytes()].concat());
        Shard {
            begin: key(self.first),
            end: key(self.last + 1),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Sighting {
    pub retries: i32,
    pub read: i64,
    pub expired: i64,
    pub period: Period,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Finding {
    Absent,
    Committed,
}

pub trait Decoy: Host {
    fn commit(&self, retries: i32) -> Operation<()>;
    fn lament(&self, fault: Fault, retries: i32);
    fn recover(&self, fault: Fault) -> Operation<()>;
}

pub trait Inquest: Host {
    fn expired_version(&self) -> Operation<i64>;
    fn read_version(&self) -> Operation<i64>;
    fn sight(&self, sighting: Sighting);
    fn rows(&self, keys: &Shard) -> Operation<Rows>;
    fn conclude(&self, finding: Finding, retries: i32);
    fn lament(&self, fault: Fault, retries: i32);
    fn recover(&self, fault: Fault) -> Operation<()>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Repetition {
    Harmless,
    Harmful,
}

pub trait Submitter: Host {
    type Decoy: Decoy;
    type Inquest: Inquest;

    fn start(&self) -> Operation<()>;
    fn misfires(&self, moment: Moment) -> bool;
    fn estimate_cost(&self) -> Option<Operation<()>>;
    fn prepare(&self) -> Result<(), Fault>;
    fn send(&self) -> Operation<i64>;
    fn proxies_changed(&self) -> Operation<()>;
    fn accept(&self);
    fn reject(&self);
    fn lament(&self, fault: Fault);
    fn repetition(&self) -> Repetition;
    fn idempotency_id(&self) -> Option<Bytes>;
    fn snapshot(&self) -> i64;
    fn decoy(&self) -> Self::Decoy;
    fn inquest(&self) -> Self::Inquest;
    fn stamp(&self, record: CommitRecord);
}

async fn retried<T>(
    attempt: impl AsyncFn(i32) -> Result<T, Fault>,
    recover: impl Fn(Fault) -> Operation<()>,
) -> Result<T, Fault> {
    let abandon = |fault| drop(recover(fault));
    let mut retries = 0;
    let mut outcome = unless_abandoned(abandon, attempt(retries)).await;
    while let Err(fault) = outcome {
        recover(fault).await?;
        retries += 1;
        outcome = unless_abandoned(abandon, attempt(retries)).await;
    }
    outcome
}

pub async fn exclude(decoy: impl Decoy) -> Result<(), Fault> {
    let attempt = async |retries| {
        let lament = |fault: Fault| {
            if fault.code != ErrorCode::TENANT_NOT_FOUND {
                decoy.lament(fault, retries);
            }
        };
        match witnessed(lament, decoy.commit(retries)).await {
            Err(fault) if fault.code == ErrorCode::TENANT_NOT_FOUND => Ok(()),
            outcome => outcome,
        }
    };
    retried(attempt, |fault| decoy.recover(fault)).await
}

async fn look_up(
    inquest: &impl Inquest,
    period: Period,
    id: &[u8],
    retries: i32,
) -> Result<Option<CommitRecord>, Fault> {
    let expired = inquest.expired_version().await?;
    (expired < period.first)
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::COMMIT_UNKNOWN_RESULT_FATAL))?;
    let read = inquest.read_version().await?;
    inquest.sight(Sighting {
        retries,
        read,
        expired,
        period,
    });
    let Rows { rows, more } = inquest.rows(&period.records()).await?;
    (!more)
        .then_some(())
        .ok_or_else(|| Fault::violated("the records of a period fit in one read"))?;
    let record = rows
        .iter()
        .find_map(|row| row.commit_of(id).transpose())
        .transpose()?;
    let finding = record.map_or(Finding::Absent, |_| Finding::Committed);
    inquest.conclude(finding, retries);
    Ok(record)
}

pub async fn find_commit(
    inquest: impl Inquest,
    period: Period,
    id: Bytes,
) -> Result<Option<CommitRecord>, Fault> {
    let attempt = async |retries| {
        let lament = |fault| inquest.lament(fault, retries);
        witnessed(lament, look_up(&inquest, period, &id, retries)).await
    };
    retried(attempt, |fault| inquest.recover(fault)).await
}

async fn deliver(desk: &impl Submitter, start: &mut Operation<()>) -> Result<(), Fault> {
    match desk.misfires(Moment::BeforeStart) {
        true => {
            let misfortune = desk.between(0..MISFORTUNES.len() as i64);
            Err(Fault::genuine(MISFORTUNES[misfortune as usize]))
        }
        false => Ok(()),
    }?;
    let cost = desk.estimate_cost();
    start.await?;
    if let Some(cost) = cost {
        cost.await?;
    }
    desk.prepare()?;
    let answer = desk.send();
    let receipt = match select(desk.proxies_changed(), answer).await {
        Either::Left((changed, _)) => {
            changed.and(Err(Fault::genuine(ErrorCode::REQUEST_MAYBE_DELIVERED)))
        }
        Either::Right((version, _)) => version.map(Receipt::from),
    }?;
    match receipt {
        Receipt::Conflicting => {
            desk.reject();
            Err(Fault::genuine(ErrorCode::NOT_COMMITTED))
        }
        Receipt::Committed => match desk.misfires(Moment::AfterCommit) {
            true => Err(Fault::genuine(ErrorCode::COMMIT_UNKNOWN_RESULT)),
            false => {
                desk.accept();
                Ok(())
            }
        },
    }
}

async fn resolve(desk: &impl Submitter) -> Result<(), Fault> {
    let unknown = Err(Fault::genuine(ErrorCode::COMMIT_UNKNOWN_RESULT));
    match (desk.idempotency_id(), desk.repetition()) {
        (None, Repetition::Harmless) => unknown,
        (None, Repetition::Harmful) => {
            exclude(desk.decoy()).await?;
            unknown
        }
        (Some(id), _) => {
            exclude(desk.decoy()).await?;
            let period = Period::since(desk.snapshot());
            find_commit(desk.inquest(), period, id)
                .await?
                .map(|record| desk.stamp(record))
                .ok_or(Fault::genuine(ErrorCode::TRANSACTION_TOO_OLD))
        }
    }
}

pub async fn submit(desk: impl Submitter) -> Result<(), Fault> {
    let mut start = desk.start();
    let is_uncertain = |fault: &Fault| CommitFailure::from(fault.code) == CommitFailure::Uncertain;
    let lament = |fault: Fault| {
        if !is_uncertain(&fault) {
            desk.lament(fault);
        }
    };
    match witnessed(lament, deliver(&desk, &mut start)).await {
        Err(fault) if is_uncertain(&fault) => resolve(&desk).await,
        outcome => outcome,
    }
}
