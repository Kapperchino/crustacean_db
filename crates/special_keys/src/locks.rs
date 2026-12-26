use bytes::Bytes;
use crustacean_backup::{
    database::{Privilege, Row, Transaction},
    uid::Uid,
};
use crustacean_core::{key::KeyRange, system::DATABASE_LOCKED};
use crustacean_management::lock::{Holder, LOCKED, owner, seize};
use crustacean_runtime::fault::Fault;

use crate::{
    draft::{Change, drafted},
    refusal::{Refusal, Verdict},
    session::Session,
};

pub const LOCK: &[u8] = b"\xff\xff/management/db_locked";
pub const CHECK: &[u8] = b"\xff\xff/management/consistency_check_suspended";
const CHECK_SUSPENDED: &[u8] = b"\xff\x02/ConsistencyCheck/Suspend";

fn single(key: &[u8], value: Bytes) -> Row {
    Row {
        key: Bytes::copy_from_slice(key),
        value,
    }
}

pub fn claim_raw(transaction: &impl Transaction) -> Result<(), Fault> {
    transaction.claim(Privilege::LockAware)?;
    transaction.claim(Privilege::RawAccess)
}

async fn stored_lock(session: &impl Session) -> Result<Vec<Row>, Fault> {
    let transaction = session.transaction();
    claim_raw(&transaction)?;
    let owner = owner(&transaction).await?;
    Ok(owner
        .map(|owner| single(LOCK, owner.to_string().into()))
        .into_iter()
        .collect())
}

pub async fn read_lock(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    match drafted(session, range.begin()) {
        Some(rows) => Ok(rows),
        None => stored_lock(session).await,
    }
}

fn parsed(text: &[u8]) -> Result<Uid, Fault> {
    let half = |range| {
        std::str::from_utf8(&text[range])
            .ok()
            .filter(|digits| digits.bytes().all(|digit| digit.is_ascii_hexdigit()))
            .and_then(|digits| u64::from_str_radix(digits, 16).ok())
    };
    (text.len() == 32)
        .then(|| Some(Uid([half(0..16)?, half(16..32)?])))
        .flatten()
        .ok_or_else(|| Fault::violated("an id has thirty-two hexadecimal digits"))
}

async fn lock(session: &impl Session, asker: Uid) -> Result<(), Fault> {
    let transaction = session.transaction();
    claim_raw(&transaction)?;
    match Holder::of(owner(&transaction).await?, asker) {
        Holder::Asker => Ok(()),
        Holder::Another => Err(LOCKED),
        Holder::Nobody => seize(&transaction, asker),
    }
}

async fn unlock(session: &impl Session) -> Result<(), Fault> {
    let transaction = session.transaction();
    claim_raw(&transaction)?;
    match transaction.get(DATABASE_LOCKED).await? {
        Some(_) => transaction.clear(&KeyRange::single(DATABASE_LOCKED.into())),
        None => Ok(()),
    }
}

pub async fn commit_lock(session: &impl Session) -> Verdict {
    match session.draft(LOCK) {
        Some(Change::Set(text)) => match parsed(&text) {
            Ok(asker) => lock(session, asker).await.map(|()| None),
            Err(_) => {
                let message = [b"Invalid UID hex string: ", text.as_ref()].concat();
                Ok(Some(Refusal::of("lock", message)))
            }
        },
        Some(Change::Clear) | None => unlock(session).await.map(|()| None),
    }
}

async fn stored_check(session: &impl Session) -> Result<Vec<Row>, Fault> {
    let transaction = session.transaction();
    claim_raw(&transaction)?;
    transaction.claim(Privilege::FirstInLine)?;
    let stored = transaction.get(CHECK_SUSPENDED).await?;
    let is_suspended = stored
        .map(|stored| {
            stored
                .first()
                .map(|flag| *flag != 0)
                .ok_or_else(|| Fault::violated("a stored flag has a byte"))
        })
        .transpose()?
        .unwrap_or_default();
    Ok(is_suspended
        .then(|| single(CHECK, Bytes::new()))
        .into_iter()
        .collect())
}

pub async fn read_check(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    match drafted(session, range.begin()) {
        Some(rows) => Ok(rows),
        None => stored_check(session).await,
    }
}

pub fn commit_check(session: &impl Session) -> Verdict {
    let is_suspended = matches!(session.draft(CHECK), Some(Change::Set(_)));
    let transaction = session.transaction();
    transaction.claim(Privilege::FirstInLine)?;
    claim_raw(&transaction)?;
    transaction.set(CHECK_SUSPENDED, &[u8::from(is_suspended)])?;
    Ok(None)
}
