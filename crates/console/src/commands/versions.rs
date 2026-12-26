use bytes::Bytes;
use crustacean_backup::{
    database::{Privilege, Transaction, persevere},
    wire::Reader,
};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{fault::Fault, host::Host};

use crate::{
    commands::attempts::{OPERATOR, attempt, attempt_until},
    desk::{Desk, Place, Verdict},
    number,
};

const LEAST_COMMIT: &[u8] = b"\xff\xff/management/min_required_commit_version";
const EPOCH: &[u8] = b"\xff\xff/management/version_epoch";
const STORED_EPOCH: &[u8] = b"\xff/versionEpoch";
const VERSIONS_PER_SECOND: f64 = 1e6;
const UNSET: &str = "Version epoch is unset\n";
const ENABLED: &str = "Version epoch enabled. Run `versionepoch commit` to irreversibly jump to \
                       the target version\n";
const NEEDED: &str =
    "Must set the version epoch before committing it (see `versionepoch enable`)\n";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Clock {
    current: Version,
    expected: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wish {
    AnyEpoch,
    Epoch(i64),
}

impl Wish {
    fn epoch(self) -> i64 {
        match self {
            Self::AnyEpoch => 0,
            Self::Epoch(epoch) => epoch,
        }
    }

    fn is_granted_by(self, epoch: Option<i64>) -> bool {
        match (self, epoch) {
            (_, None) => false,
            (Self::AnyEpoch, Some(_)) => true,
            (Self::Epoch(wanted), Some(epoch)) => wanted == epoch,
        }
    }
}

pub async fn advance<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    let target = match words {
        [_, target] => number::whole(target),
        _ => None,
    };
    match target {
        None => Ok(Verdict::Misused),
        Some(target) => {
            let reached = attempt_until(desk, OPERATOR, async |transaction| {
                let version = transaction.read_version().await?;
                match version.0 <= target {
                    true => {
                        transaction.set(LEAST_COMMIT, target.to_string().as_bytes())?;
                        transaction.commit().await?;
                        Ok(None)
                    }
                    false => Ok(Some(version)),
                }
            })
            .await?;
            desk.tell(&format!("Current read version is {}\n", reached.0));
            Ok(Verdict::Done)
        }
    }
}

async fn clock<D: Desk>(desk: &D) -> Result<Option<Clock>, Fault> {
    attempt(desk, &[Privilege::ReadSystemKeys], async |transaction| {
        let current = transaction.read_version().await?;
        let stored = transaction.get(STORED_EPOCH).await?;
        let epoch = stored.map(|stored| Reader::new(&stored).version());
        Ok(epoch.transpose()?.map(|epoch| Clock {
            current,
            expected: Version((desk.host().timer() * VERSIONS_PER_SECOND - epoch.0 as f64) as i64),
        }))
    })
    .await
}

async fn epoch(transaction: &impl Transaction) -> Result<Option<i64>, Fault> {
    persevere(transaction, &[], async |transaction| {
        let stored = transaction.property(EPOCH).await?;
        let read =
            |stored: Bytes| number::whole(&stored).ok_or(Fault::genuine(ErrorCode::UNKNOWN_ERROR));
        stored.map(read).transpose()
    })
    .await
}

async fn describe<D: Desk>(desk: &D) -> Result<Verdict, Fault> {
    desk.tell(&match clock(desk).await? {
        None => UNSET.to_owned(),
        Some(Clock { current, expected }) => {
            let difference = expected.0 - current.0;
            let seconds = difference as f64 / VERSIONS_PER_SECOND;
            format!(
                "Version:    {}\nExpected:   {}\nDifference: {difference} ({seconds:.2}s)\n",
                current.0, expected.0
            )
        }
    });
    Ok(Verdict::Done)
}

async fn show_epoch<D: Desk>(desk: &D) -> Result<Verdict, Fault> {
    desk.tell(&match epoch(&desk.begin(Place::Cluster)).await? {
        None => UNSET.to_owned(),
        Some(epoch) => format!("Current version epoch is {epoch}\n"),
    });
    Ok(Verdict::Done)
}

async fn disable<D: Desk>(desk: &D) -> Result<Verdict, Fault> {
    attempt_until(desk, OPERATOR, async |transaction| {
        match epoch(&desk.begin(Place::Cluster)).await? {
            None => Ok(Some(Verdict::Done)),
            Some(_) => {
                transaction.clear(&KeyRange::single(EPOCH.into()))?;
                transaction.commit().await?;
                Ok(None)
            }
        }
    })
    .await
}

async fn enable<D: Desk>(desk: &D, wish: Wish) -> Result<Verdict, Fault> {
    let verdict = attempt_until(desk, OPERATOR, async |transaction| {
        match wish.is_granted_by(epoch(transaction).await?) {
            true => Ok(Some(Verdict::Done)),
            false => {
                transaction.set(EPOCH, &wish.epoch().to_le_bytes())?;
                transaction.commit().await?;
                Ok(None)
            }
        }
    })
    .await?;
    desk.tell(ENABLED);
    Ok(verdict)
}

async fn jump<D: Desk>(desk: &D) -> Result<Verdict, Fault> {
    match clock(desk).await? {
        None => desk.tell(NEEDED),
        Some(clock) => desk.advance(clock.expected).await?,
    }
    Ok(Verdict::Done)
}

pub async fn manage_epoch<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [_] => describe(desk).await,
        [_, action] if action == "get" => show_epoch(desk).await,
        [_, action] if action == "disable" => disable(desk).await,
        [_, action] if action == "enable" => enable(desk, Wish::AnyEpoch).await,
        [_, action] if action == "commit" => jump(desk).await,
        [_, action, epoch] if action == "set" => match number::whole(epoch) {
            Some(epoch) => enable(desk, Wish::Epoch(epoch)).await,
            None => Ok(Verdict::Misused),
        },
        _ => Ok(Verdict::Misused),
    }
}
