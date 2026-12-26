use bytes::Bytes;
use crustacean_backup::database::{Privilege, Row, Transaction};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_management::{
    maintenance::{HEALTHY_ZONE, Maintenance},
    office::Office,
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    draft::{Change, Draft, merged, row_within},
    locks::claim_raw,
    refusal::{Refusal, Verdict},
    session::Session,
    versions::parsed,
};

pub const ZONES: &[u8] = b"\xff\xff/management/maintenance/";
const COMMAND: &str = "maintenance";
const SEVERAL: &str = "Multiple zones given for maintenance, only one allowed at the same time";
const DISTRIBUTION_IS_OFF: &str = "Maintenance mode cannot be used while data distribution is disabled for storage server \
failures.";

fn zone_key(zone: &[u8]) -> Bytes {
    [ZONES, zone].concat().into()
}

async fn remaining(
    session: &impl Session,
    transaction: &impl Transaction,
    maintenance: &Maintenance,
) -> Result<Option<i64>, Fault> {
    match maintenance.covers_every_failure() {
        true => Ok(Some(0)),
        false => {
            let now = transaction.read_version().await?;
            let per_second = session.clerk().limits().versions_per_second as i64;
            Ok((maintenance.until > now).then(|| (maintenance.until.0 - now.0) / per_second))
        }
    }
}

pub async fn read(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    let transaction = session.transaction();
    claim_raw(&transaction)?;
    let row = match Maintenance::read(&transaction).await? {
        None => None,
        Some(maintenance) => remaining(session, &transaction, &maintenance)
            .await?
            .and_then(|seconds| {
                let value = seconds.to_string().into();
                row_within(range, zone_key(&maintenance.zone), value)
            }),
    };
    Ok(merged(session, range, row.into_iter().collect()))
}

#[derive(Clone, Debug, PartialEq)]
struct Wish {
    zone: Bytes,
    seconds: f64,
}

#[derive(Clone, Debug, PartialEq)]
enum Plan {
    Nothing,
    Begin(Wish),
    Several,
}

impl Plan {
    fn with(
        self,
        transaction: &impl Transaction,
        current: Option<&Maintenance>,
        draft: &Draft,
    ) -> Result<Self, Fault> {
        match (self, &draft.change) {
            (Self::Several, _) | (Self::Begin(_), Some(Change::Set(_))) => Ok(Self::Several),
            (Self::Nothing, Some(Change::Set(value))) => Ok(Self::Begin(Wish {
                zone: draft.range.begin().slice(ZONES.len()..),
                seconds: parsed(value).ok_or(Fault::genuine(ErrorCode::UNKNOWN_ERROR))?,
            })),
            (Self::Nothing, Some(Change::Clear)) => {
                let ends =
                    current.is_some_and(|current| draft.range.contains(&zone_key(&current.zone)));
                match ends {
                    true => transaction.clear(&KeyRange::single(HEALTHY_ZONE.into())),
                    false => Ok(()),
                }?;
                Ok(Self::Nothing)
            }
            (plan, _) => Ok(plan),
        }
    }
}

fn shown(number: f64) -> String {
    let digits = format!("{number:.16e}");
    let (mantissa, exponent) = digits.split_once('e').unwrap_or((&digits, "0"));
    let exponent = exponent.parse::<i32>().unwrap_or_default();
    let trimmed = |text: String| match text.contains('.') {
        true => text.trim_end_matches('0').trim_end_matches('.').to_owned(),
        false => text,
    };
    match exponent {
        -4..17 => trimmed(format!("{number:.*}", (16 - exponent) as usize)),
        _ => {
            let sign = match exponent < 0 {
                true => '-',
                false => '+',
            };
            let mantissa = trimmed(mantissa.to_owned());
            format!("{mantissa}e{sign}{:02}", exponent.abs())
        }
    }
}

async fn begin(
    session: &impl Session,
    transaction: &impl Transaction,
    current: Option<&Maintenance>,
    wish: Wish,
) -> Verdict {
    let is_blocked = current.is_some_and(Maintenance::covers_every_failure);
    match (is_blocked, wish.seconds < 0.0) {
        (true, _) => Ok(Some(Refusal::of(COMMAND, DISTRIBUTION_IS_OFF))),
        (false, true) => {
            let seconds = shown(wish.seconds);
            let message = format!("The specified maintenance time {seconds} is a negative value");
            Ok(Some(Refusal::of(COMMAND, message)))
        }
        (false, false) => {
            let event = Event::new(Severity::Debug, c"SKSMaintenanceSet").by(Reporter::Nobody);
            session.clerk().mention(event, |event| {
                event.detail(c"ZoneId", String::from_utf8_lossy(&wish.zone).into_owned())
            });
            let now = transaction.read_version().await?;
            let per_second = session.clerk().limits().versions_per_second;
            Maintenance {
                zone: wish.zone,
                until: Version((now.0 as f64 + wish.seconds * per_second) as i64),
            }
            .write(transaction)?;
            Ok(None)
        }
    }
}

pub async fn commit(session: &impl Session) -> Verdict {
    let transaction = session.transaction();
    claim_raw(&transaction)?;
    transaction.claim(Privilege::FirstInLine)?;
    let current = Maintenance::read(&transaction).await?;
    let plan = session
        .drafts(&KeyRange::starting_with(ZONES.into()))
        .iter()
        .try_fold(Plan::Nothing, |plan, draft| {
            plan.with(&transaction, current.as_ref(), draft)
        })?;
    match plan {
        Plan::Nothing => Ok(None),
        Plan::Several => Ok(Some(Refusal::of(COMMAND, SEVERAL))),
        Plan::Begin(wish) => begin(session, &transaction, current.as_ref(), wish).await,
    }
}

#[cfg(test)]
mod tests {
    use super::shown;

    #[test]
    fn numbers_are_shown_with_seventeen_digits() {
        let shown = [-1.0, -0.1, -2.5, -1e17, -1e-5, -123456.75].map(shown);
        let expected = [
            "-1",
            "-0.10000000000000001",
            "-2.5",
            "-1e+17",
            "-1.0000000000000001e-05",
            "-123456.75",
        ];
        assert_eq!(shown, expected);
    }
}
