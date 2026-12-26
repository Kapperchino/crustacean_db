use bytes::Bytes;
use crustacean_backup::{database::Transaction, file::schema::Stored, uid::Uid, wire::Reader};
use crustacean_core::key::KeyRange;
use crustacean_management::exclusion::SERVERS;
use crustacean_runtime::fault::Fault;

use crate::{
    commands::attempts::{MOST_ROWS, WRITER, attempt, module},
    desk::{Desk, Verdict},
};

const QUARANTINED: &[u8] = b"\xff/tssQ/";
const QUARANTINED_END: &[u8] = b"\xff/tssQ0";
const PARTNERS: &[u8] = b"\xff/tss/";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Change {
    Start,
    Stop,
}

impl Change {
    fn read(word: &[u8]) -> Option<Self> {
        match word {
            b"start" => Some(Self::Start),
            b"stop" => Some(Self::Stop),
            _ => None,
        }
    }

    fn done(self) -> &'static str {
        match self {
            Self::Start => "quarantined",
            Self::Stop => "removed",
        }
    }
}

async fn list<D: Desk>(desk: &D) -> Result<Verdict, Fault> {
    let quarantined = module(QUARANTINED, QUARANTINED_END)?;
    attempt(desk, WRITER, async |transaction| {
        let rows = transaction
            .scan(&quarantined, MOST_ROWS)
            .await?
            .complete()?;
        let ending = match rows.is_empty() {
            true => ".",
            false => ":",
        };
        let count = rows.len();
        desk.tell(&format!(
            "Found {count} quarantined TSS processes{ending}\n"
        ));
        rows.iter().try_for_each(|row| {
            let id = Uid::read(&mut Reader::new(&row.key[QUARANTINED.len()..]))?;
            desk.tell(&format!("  {id}\n"));
            Ok(())
        })
    })
    .await?;
    Ok(Verdict::Done)
}

async fn obstacle<D: Desk>(
    desk: &D,
    transaction: &impl Transaction,
    change: Change,
    id: Uid,
) -> Result<Result<Uid, String>, Fault> {
    let listing = transaction.get(&[SERVERS, &id.bytes()].concat()).await?;
    let partner = listing.map(|listing| desk.partner(&listing)).transpose()?;
    match partner {
        None => Ok(Err(format!("No TSS {id} found in cluster!\n"))),
        Some(None) => Ok(Err(format!("Cannot quarantine Non-TSS storage ID {id}!\n"))),
        Some(Some(partner)) => {
            let key = [QUARANTINED, &id.bytes()].concat();
            let current = transaction.get(&key).await?;
            Ok(match (change, current) {
                (Change::Start, Some(_)) => {
                    Err(format!("TSS {id} already in quarantine, doing nothing.\n"))
                }
                (Change::Stop, None) => Err(format!(
                    "TSS {id} is not in quarantine, cannot remove from quarantine!.\n"
                )),
                (Change::Start, None) | (Change::Stop, Some(_)) => Ok(partner),
            })
        }
    }
}

async fn perform<D: Desk>(desk: &D, change: Change, id: Uid) -> Result<Verdict, Fault> {
    let key: Bytes = [QUARANTINED, &id.bytes()].concat().into();
    attempt(desk, WRITER, async |transaction| {
        match obstacle(desk, transaction, change, id).await? {
            Err(complaint) => {
                desk.tell(&complaint);
                Ok(Verdict::Failed)
            }
            Ok(partner) => {
                match change {
                    Change::Start => {
                        let partner = [PARTNERS, &partner.packed()].concat();
                        transaction.set(&key, b"")?;
                        transaction.clear(&KeyRange::single(partner.into()))?;
                    }
                    Change::Stop => transaction.clear(&KeyRange::single(key.clone()))?,
                }
                transaction.commit().await?;
                desk.tell(&format!("Successfully {} TSS {id}\n", change.done()));
                Ok(Verdict::Done)
            }
        }
    })
    .await
}

pub async fn run<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [_, action] if action == "list" => list(desk).await,
        [_, action, id] => match (Change::read(action), Uid::parse(id)) {
            (Some(change), Some(id)) => perform(desk, change, id).await,
            _ => Ok(Verdict::Misused),
        },
        _ => Ok(Verdict::Misused),
    }
}
