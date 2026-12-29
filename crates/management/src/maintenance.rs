use std::cell::Cell;

use bytes::Bytes;
use crustacean_backup::{
    database::{Attempt, Database, Dialect, Privilege, Transaction, persevere},
    uid::Uid,
    wire::{Reader, Writer},
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::Operation,
};
use futures::{FutureExt, future::pending};

use crate::office::{Office, announce_version};

pub const HEALTHY_ZONE: &[u8] = b"\xff\x02/healthyZone";
pub const EVERY_FAILURE: &[u8] = b"IgnoreSSFailures";
const ZONE_PROTOCOL: u64 = 0x0FDB_00B0_6201_0001;
pub const DISTRIBUTION_MODE: &[u8] = b"\xff/dataDistributionMode";
const DISTRIBUTION_LOCK: Uid = Uid([6345, 3425]);
const MOVE_OWNER: &[u8] = b"\xff/moveKeysLock/Owner";
const MOVE_WRITE: &[u8] = b"\xff/moveKeysLock/Write";
pub const REBALANCE_IGNORED: &[u8] = b"\xff\x02/rebalanceDDIgnored";
const TIME_KEEPER_DISABLED: &[u8] = b"\xff\x02/timeKeeper/disable";
pub const LEAST_COMMIT: &[u8] = b"\xff/minRequiredCommitVersion";
const PRIMARY_DATACENTER: &[u8] = b"\xff/primaryDatacenter";
const DISTRIBUTION_IS_OFF: &str = "ERROR: Maintenance mode cannot be used while data distribution is disabled for storage \
server failures. Use 'datadistribution on' to reenable data distribution.\n";

const OPERATOR: &[Privilege] = &[
    Privilege::LockAware,
    Privilege::SystemKeys,
    Privilege::FirstInLine,
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Maintenance {
    pub zone: Bytes,
    pub until: Version,
}

impl Maintenance {
    pub fn write(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        transaction.set(HEALTHY_ZONE, &self.encode())
    }

    pub async fn read(transaction: &impl Transaction) -> Result<Option<Self>, Fault> {
        let stored = transaction.get(HEALTHY_ZONE).await?;
        stored.as_deref().map(Self::decode).transpose()
    }

    pub fn decode(stored: &[u8]) -> Result<Self, Fault> {
        let mut reader = Reader::versioned(stored)?;
        let length = reader.i32()?;
        Ok(Self {
            zone: Bytes::copy_from_slice(reader.bytes(length as usize)?),
            until: reader.version()?,
        })
    }

    fn encode(&self) -> Bytes {
        Writer::default()
            .u64(ZONE_PROTOCOL)
            .text(&self.zone)
            .version(self.until)
            .finish()
    }

    pub fn covers_every_failure(&self) -> bool {
        Self::covers_every_failure_of(&self.zone)
    }

    pub fn covers_every_failure_of(zone: &[u8]) -> bool {
        zone == EVERY_FAILURE
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Manner {
    Silent,
    Spoken,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Scope {
    Zones,
    ZonesAndEveryFailure,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Refused,
    Done,
}

fn refuse(office: &impl Office, manner: Manner) -> Verdict {
    match manner {
        Manner::Spoken => office.announce(DISTRIBUTION_IS_OFF),
        Manner::Silent => (),
    }
    Verdict::Refused
}

pub async fn announce_zone(office: impl Office, database: impl Database) -> Result<(), Fault> {
    let privileges = [Privilege::ReadLockAware, Privilege::ReadSystemKeys];
    let transaction = database.begin(Dialect::Native);
    persevere(&transaction, &privileges, async |transaction| {
        let maintenance = Maintenance::read(transaction).await?;
        let message = match maintenance {
            Some(maintenance) if maintenance.covers_every_failure() => {
                "Data distribution has been disabled for all storage server failures in this \
                 cluster and thus maintenance mode is not active.\n"
                    .to_owned()
            }
            None => "No ongoing maintenance.\n".to_owned(),
            Some(Maintenance { zone, until }) => {
                let left = until.0 - transaction.read_version().await?.0;
                match left {
                    ..=0 => "No ongoing maintenance.\n".to_owned(),
                    _ => format!(
                        "Maintenance for zone {} will continue for {} seconds.\n",
                        String::from_utf8_lossy(&zone),
                        left / office.limits().versions_per_second as i64,
                    ),
                }
            }
        };
        office.announce(&message);
        Ok(())
    })
    .await
}

pub async fn end(
    office: impl Office,
    database: impl Database,
    manner: Manner,
    scope: Scope,
) -> Result<Verdict, Fault> {
    let transaction = database.begin(Dialect::Native);
    office.report(
        Event::info(c"ClearHealthyZone")
            .by(Reporter::Nobody)
            .detail(
                c"ClearSSFailureZoneString",
                i64::from(scope == Scope::ZonesAndEveryFailure),
            ),
    );
    persevere(&transaction, OPERATOR, async |transaction| {
        let maintenance = Maintenance::read(transaction).await?;
        let protected = maintenance.filter(Maintenance::covers_every_failure);
        match (scope, protected) {
            (Scope::Zones, Some(_)) => Ok(refuse(&office, manner)),
            (Scope::ZonesAndEveryFailure, _) | (Scope::Zones, None) => {
                transaction.clear(&KeyRange::single(HEALTHY_ZONE.into()))?;
                transaction.commit().await?;
                Ok(Verdict::Done)
            }
        }
    })
    .await
}

pub async fn begin(
    office: impl Office,
    database: impl Database,
    zone: Bytes,
    seconds: f64,
    manner: Manner,
) -> Result<Verdict, Fault> {
    let transaction = database.begin(Dialect::Native);
    office.report(
        Event::info(c"SetHealthyZone")
            .by(Reporter::Nobody)
            .detail(c"Zone", &zone)
            .detail(c"DurationSeconds", seconds),
    );
    persevere(&transaction, OPERATOR, async |transaction| {
        let maintenance = Maintenance::read(transaction).await?;
        match maintenance.filter(Maintenance::covers_every_failure) {
            Some(_) => Ok(refuse(&office, manner)),
            None => {
                let now = transaction.read_version().await?.0 as f64;
                let maintenance = Maintenance {
                    zone: zone.clone(),
                    until: Version((now + seconds * office.limits().versions_per_second) as i64),
                };
                transaction.set(HEALTHY_ZONE, &maintenance.encode())?;
                transaction.commit().await?;
                Ok(Verdict::Done)
            }
        }
    })
    .await
}

async fn resume_distribution(transaction: &impl Transaction) -> Result<(), Fault> {
    let maintenance = Maintenance::read(transaction).await?;
    maintenance
        .filter(Maintenance::covers_every_failure)
        .map_or(Ok(()), |_| {
            transaction.clear(&KeyRange::single(HEALTHY_ZONE.into()))
        })?;
    transaction.clear(&KeyRange::single(REBALANCE_IGNORED.into()))
}

pub fn switch_distribution(
    office: &impl Office,
    transaction: &impl Transaction,
    mode: i32,
) -> Result<(), Fault> {
    transaction.set(MOVE_OWNER, &DISTRIBUTION_LOCK.bytes())?;
    transaction.set(MOVE_WRITE, &office.unique_id().bytes())?;
    transaction.set(DISTRIBUTION_MODE, &mode.to_le_bytes())
}

async fn redirect_distribution(
    office: &impl Office,
    transaction: &impl Transaction,
    mode: i32,
    previous: &Cell<Option<i32>>,
) -> Result<(), Fault> {
    let stored = transaction.get(DISTRIBUTION_MODE).await?;
    let stored = stored.as_deref().map(|mode| Reader::new(mode).i32());
    let known = previous.get().map_or_else(|| stored.unwrap_or(Ok(1)), Ok)?;
    previous.set(Some(known));
    switch_distribution(office, transaction, mode)?;
    match mode {
        0 => Ok(()),
        _ => resume_distribution(transaction).await,
    }?;
    transaction.commit().await
}

pub async fn set_distribution(
    office: impl Office,
    database: impl Database,
    mode: i32,
) -> Result<i32, Fault> {
    let previous = Cell::new(None);
    let transaction = database.begin(Dialect::Native);
    let privileges = [Privilege::LockAware, Privilege::SystemKeys];
    persevere(&transaction, &privileges, async |transaction| {
        redirect_distribution(&office, transaction, mode, &previous)
            .await
            .inspect_err(|fault| {
                office.report(
                    Event::info(c"SetDDModeRetrying")
                        .by(Reporter::Nobody)
                        .because(*fault),
                )
            })
    })
    .await?;
    Ok(previous.get().unwrap_or(1))
}

async fn stop_time_keeper(transaction: &impl Transaction) -> Result<(), Fault> {
    transaction.claim(Privilege::SystemKeys)?;
    transaction.claim(Privilege::LockAware)?;
    transaction.set(TIME_KEEPER_DISABLED, b"")?;
    transaction.commit().await
}

pub async fn disable_time_keeper(database: impl Database) -> Result<(), Fault> {
    database.discard_unbound(Dialect::Native);
    let mut transaction = database.begin_untraced(Dialect::Native);
    while let Err(fault) = stop_time_keeper(&transaction).await {
        transaction.recover(fault).await?;
        transaction = database.begin_untraced(Dialect::Native);
    }
    Ok(())
}

async fn raise_version(
    transaction: &impl Transaction,
    target: Version,
) -> Result<Option<Version>, Fault> {
    let version = transaction.read_version().await?;
    match version <= target {
        true => {
            transaction.set(LEAST_COMMIT, &(target.0 + 1).to_le_bytes())?;
            transaction.commit().await?;
            Ok(None)
        }
        false => Ok(Some(version)),
    }
}

pub async fn advance(
    office: impl Office,
    database: impl Database,
    target: Version,
) -> Result<(), Fault> {
    let transaction = database.begin(Dialect::Native);
    let mut reached = None;
    while reached.is_none() {
        transaction.claim(Privilege::SystemKeys)?;
        transaction.claim(Privilege::LockAware)?;
        reached = match raise_version(&transaction, target).await {
            Ok(reached) => reached,
            Err(fault) => {
                transaction.recover(fault).await?;
                None
            }
        };
    }
    reached
        .into_iter()
        .for_each(|version| announce_version(&office, version));
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Primary {
    Elsewhere,
    Reached,
}

async fn await_primary(
    transaction: &impl Transaction,
    id: &[u8],
    changed: &mut Operation<()>,
) -> Result<Primary, Fault> {
    transaction.claim(Privilege::SystemKeys)?;
    match transaction.get(PRIMARY_DATACENTER).await? {
        Some(primary) if primary == id => Ok(Primary::Reached),
        Some(_) | None => {
            *changed = transaction.watch(PRIMARY_DATACENTER);
            transaction.commit().await?;
            changed.await?;
            transaction.reset()?;
            Ok(Primary::Elsewhere)
        }
    }
}

pub async fn reach_primary(database: impl Database, id: Bytes) -> Result<(), Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let mut primary = Primary::Elsewhere;
    let mut changed = pending().boxed_local();
    while primary == Primary::Elsewhere {
        let awaited = await_primary(&transaction, &id, &mut changed);
        primary = match Attempt::on(&transaction).settle(awaited).await {
            Ok(primary) => primary,
            Err(fault) => {
                transaction.recover(fault).await?;
                Primary::Elsewhere
            }
        };
    }
    Ok(())
}
