use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction, persevere, persevere_unless};
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_encryption::json::{Json, Spelling};
use crustacean_runtime::fault::Fault;

use crate::desk::{Desk, Place, Verdict};

pub const MOST_ROWS: usize = 1_000_000;
pub const OPERATOR: &[Privilege] = &[Privilege::SpecialWrites];
pub const WRITER: &[Privilege] = &[Privilege::SystemKeys, Privilege::FirstInLine];
const COMPLAINT: &[u8] = b"\xff\xff/error_message";

pub async fn attempt<D: Desk, T>(
    desk: &D,
    privileges: &[Privilege],
    work: impl AsyncFn(&D::Transaction) -> Result<T, Fault>,
) -> Result<T, Fault> {
    persevere(&desk.begin(Place::Cluster), privileges, work).await
}

pub async fn attempt_until<D: Desk, T>(
    desk: &D,
    privileges: &[Privilege],
    work: impl AsyncFn(&D::Transaction) -> Result<Option<T>, Fault>,
) -> Result<T, Fault> {
    let transaction = desk.begin(Place::Cluster);
    let mut settled = None;
    while settled.is_none() {
        settled = persevere(&transaction, privileges, &work).await?;
    }
    settled.ok_or_else(|| Fault::violated("the work is settled"))
}

pub async fn complaint(transaction: &impl Transaction) -> Result<String, Fault> {
    let document = transaction.property(COMPLAINT).await?.unwrap_or_default();
    let document = Json::read(&document, Spelling::Bytes).unwrap_or(Json::Null);
    let message = document.member("message").and_then(Json::as_text);
    message
        .map(|message| String::from_utf8_lossy(message).into_owned())
        .ok_or_else(|| Fault::violated("a refusal has a message"))
}

fn is_final(fault: &Fault) -> bool {
    [
        ErrorCode::SPECIAL_KEYS_API_FAILURE,
        ErrorCode::DATABASE_LOCKED,
    ]
    .contains(&fault.code)
}

pub async fn attempt_or_explain<D: Desk>(
    desk: &D,
    ending: &str,
    work: impl AsyncFn(&D::Transaction) -> Result<Verdict, Fault>,
) -> Result<Verdict, Fault> {
    let describe = |complaint: &str| format!("{complaint}{ending}");
    attempt_and_describe(desk, OPERATOR, describe, work).await
}

pub async fn attempt_and_describe<D: Desk>(
    desk: &D,
    privileges: &[Privilege],
    describe: impl Fn(&str) -> String,
    work: impl AsyncFn(&D::Transaction) -> Result<Verdict, Fault>,
) -> Result<Verdict, Fault> {
    let transaction = desk.begin(Place::Cluster);
    match persevere_unless(&transaction, privileges, is_final, work).await {
        Err(fault) if fault.code == ErrorCode::SPECIAL_KEYS_API_FAILURE => {
            desk.warn(&describe(&complaint(&transaction).await?));
            Ok(Verdict::Failed)
        }
        settled => settled,
    }
}

pub fn module(begin: &'static [u8], end: &'static [u8]) -> Result<KeyRange, Fault> {
    KeyRange::new(Bytes::from_static(begin), Bytes::from_static(end)).map_err(Fault::genuine)
}
