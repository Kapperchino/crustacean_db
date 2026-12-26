use bytes::Bytes;
use crustacean_backup::database::{Row, Transaction};
use crustacean_core::{key::KeyRange, number::General};
use crustacean_management::maintenance::EVERY_FAILURE;
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::Host,
};

use crate::{
    commands::attempts::{MOST_ROWS, OPERATOR, attempt, module},
    desk::{Desk, Verdict},
    number,
};

const ZONES: &[u8] = b"\xff\xff/management/maintenance/";
const ZONES_END: &[u8] = b"\xff\xff/management/maintenance0";
const IDLE: &str = "No ongoing maintenance.\n";
const DISTRIBUTION_IS_OFF: &str = "Data distribution has been disabled for all storage server \
                                   failures in this cluster and thus maintenance mode is not \
                                   active.\n";
const REFUSAL: &str = "ERROR: Maintenance mode cannot be used while data distribution is disabled \
                       for storage server failures. Use 'datadistribution on' to reenable data \
                       distribution.\n";

#[derive(Clone, Debug, PartialEq, Eq)]
enum Current {
    Nothing,
    EveryFailure,
    Zone(Row),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope {
    Zones,
    ZonesAndEveryFailure,
}

impl Current {
    async fn read(transaction: &impl Transaction) -> Result<Self, Fault> {
        let rows = transaction.properties(&zones()?, MOST_ROWS).await?.every();
        let mut rows = rows.into_iter();
        match (rows.next(), rows.next()) {
            (None, _) => Ok(Self::Nothing),
            (Some(row), None) if &row.key[ZONES.len()..] == EVERY_FAILURE => Ok(Self::EveryFailure),
            (Some(row), None) => Ok(Self::Zone(row)),
            (Some(_), Some(_)) => Err(Fault::violated("one zone is maintained at a time")),
        }
    }
}

fn zones() -> Result<KeyRange, Fault> {
    module(ZONES, ZONES_END)
}

pub async fn resume(transaction: &impl Transaction) -> Result<(), Fault> {
    match Current::read(transaction).await? {
        Current::EveryFailure => transaction.clear(&zones()?),
        Current::Nothing | Current::Zone(_) => Ok(()),
    }
}

async fn show<D: Desk>(desk: &D) -> Result<Verdict, Fault> {
    attempt(desk, OPERATOR, async |transaction| {
        let text = match Current::read(transaction).await? {
            Current::Nothing => IDLE.to_owned(),
            Current::EveryFailure => DISTRIBUTION_IS_OFF.to_owned(),
            Current::Zone(row) => {
                let zone = String::from_utf8_lossy(&row.key[ZONES.len()..]);
                match number::real(&row.value) {
                    Some(seconds) if seconds > 0.0 => {
                        let seconds = seconds as i64;
                        format!(
                            "Maintenance for zone {zone} will continue for {seconds} seconds.\n"
                        )
                    }
                    Some(_) => IDLE.to_owned(),
                    None => Err(Fault::violated("maintenance lasts for some seconds"))?,
                }
            }
        };
        desk.tell(&text);
        Ok(Verdict::Done)
    })
    .await
}

pub async fn begin<D: Desk>(desk: &D, zone: &[u8], seconds: f64) -> Result<Verdict, Fault> {
    let zone_key = [ZONES, zone].concat();
    let duration = General::exact(seconds).to_string();
    desk.host().report(
        Event::info(c"SetHealthyZone")
            .by(Reporter::Nobody)
            .detail(c"Zone", zone)
            .detail(c"DurationSeconds", seconds),
    );
    attempt(desk, OPERATOR, async |transaction| {
        match Current::read(transaction).await? {
            Current::EveryFailure => Ok(Verdict::Failed),
            Current::Nothing | Current::Zone(_) => {
                transaction.set(&zone_key, duration.as_bytes())?;
                transaction.commit().await?;
                Ok(Verdict::Done)
            }
        }
    })
    .await
}

pub async fn end<D: Desk>(desk: &D, scope: Scope) -> Result<Verdict, Fault> {
    let ends_all = i64::from(scope == Scope::ZonesAndEveryFailure);
    desk.host().report(
        Event::info(c"ClearHealthyZone")
            .by(Reporter::Nobody)
            .detail(c"ClearSSFailureZoneString", ends_all),
    );
    attempt(desk, OPERATOR, async |transaction| {
        match (scope, Current::read(transaction).await?) {
            (Scope::Zones, Current::EveryFailure) => Ok(Verdict::Failed),
            _ => {
                transaction.clear(&zones()?)?;
                transaction.commit().await?;
                Ok(Verdict::Done)
            }
        }
    })
    .await
}

fn explained<D: Desk>(desk: &D, verdict: Verdict) -> Verdict {
    if verdict == Verdict::Failed {
        desk.warn(REFUSAL);
    }
    verdict
}

pub async fn run<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [_] => show(desk).await,
        [_, action] if action == "off" => Ok(explained(desk, end(desk, Scope::Zones).await?)),
        [_, action, zone, seconds] if action == "on" => match number::real(seconds) {
            Some(seconds) => Ok(explained(desk, begin(desk, zone, seconds).await?)),
            None => Ok(Verdict::Misused),
        },
        _ => Ok(Verdict::Misused),
    }
}
