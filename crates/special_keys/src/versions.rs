use bytes::Bytes;
use crustacean_backup::{
    database::{Privilege, Row, Transaction},
    wire::Reader,
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_management::{maintenance::LEAST_COMMIT, office::Office};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    draft::{Change, drafted},
    locks::claim_raw,
    refusal::{Refusal, Verdict},
    session::Session,
};

pub const LEAST: &[u8] = b"\xff\xff/management/min_required_commit_version";
pub const EPOCH: &[u8] = b"\xff\xff/management/version_epoch";
const STORED_EPOCH: &[u8] = b"\xff/versionEpoch";
const COMMAND: &str = "advanceversion";
const MILLENNIUM: i64 = 3600 * 24 * 365 * 1000;

async fn stored(session: &impl Session, range: &KeyRange, key: &[u8]) -> Result<Vec<Row>, Fault> {
    let transaction = session.transaction();
    claim_raw(&transaction)?;
    let version = transaction
        .get(key)
        .await?
        .map(|stored| Reader::new(&stored).version())
        .transpose()?;
    Ok(version
        .map(|version| Row {
            key: range.begin().clone(),
            value: version.0.to_string().into(),
        })
        .into_iter()
        .collect())
}

pub async fn read_least(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    match drafted(session, range.begin()) {
        Some(rows) => Ok(rows),
        None => stored(session, range, LEAST_COMMIT).await,
    }
}

pub async fn read_epoch(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    stored(session, range, STORED_EPOCH).await
}

async fn advance(session: &impl Session, target: Version) -> Result<Option<&'static str>, Fault> {
    let transaction = session.transaction();
    match transaction.get(STORED_EPOCH).await? {
        Some(_) => Ok(Some(
            "Illegal to modify the version while the version epoch is enabled",
        )),
        None => {
            let per_second = session.clerk().limits().versions_per_second as i64;
            let most = i64::MAX - 1 - per_second * MILLENNIUM;
            claim_raw(&transaction)?;
            let event = Event::new(Severity::Debug, c"AdvanceVersion").by(Reporter::Nobody);
            session
                .clerk()
                .mention(event, |event| event.detail(c"MaxAllowedVersion", most));
            match target.0 > most {
                true => Ok(Some(
                    "The given version is larger than the maximum allowed \
value(2**63-1-version_per_second*3600*24*365*1000)",
                )),
                false => raise(&transaction, target).await,
            }
        }
    }
}

async fn raise(
    transaction: &impl Transaction,
    target: Version,
) -> Result<Option<&'static str>, Fault> {
    match transaction.read_version().await? <= target {
        true => {
            transaction.set(LEAST_COMMIT, &(target.0 + 1).to_le_bytes())?;
            Ok(None)
        }
        false => Ok(Some(
            "Current read version is larger than the given version",
        )),
    }
}

pub fn parsed<T: std::str::FromStr>(text: &[u8]) -> Option<T> {
    std::str::from_utf8(text).ok()?.parse().ok()
}

pub async fn commit_least(session: &impl Session) -> Verdict {
    let transaction = session.transaction();
    transaction.claim(Privilege::RawAccess)?;
    match session.draft(LEAST) {
        Some(Change::Set(text)) => match parsed(&text) {
            Some(target) => Ok(advance(session, Version(target))
                .await?
                .map(|message| Refusal::of(COMMAND, message))),
            None => {
                let message = [b"Invalid version(int64_t) argument: ", text.as_ref()].concat();
                Ok(Some(Refusal::of(COMMAND, message)))
            }
        },
        Some(Change::Clear) | None => {
            transaction.clear(&KeyRange::single(LEAST_COMMIT.into()))?;
            Ok(None)
        }
    }
}

pub fn commit_epoch(session: &impl Session) -> Verdict {
    let transaction = session.transaction();
    match session.draft(EPOCH) {
        Some(Change::Set(epoch)) => {
            let epoch: Bytes = Reader::new(&epoch)
                .version()?
                .0
                .to_le_bytes()
                .to_vec()
                .into();
            claim_raw(&transaction)?;
            transaction.set(STORED_EPOCH, &epoch)
        }
        Some(Change::Clear) | None => transaction.clear(&KeyRange::single(STORED_EPOCH.into())),
    }
    .map(|()| None)
}
