use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction};
use crustacean_core::tuple;
use crustacean_options::amount::ByteCount;
use crustacean_runtime::fault::Fault;

use crate::{
    commands::{
        attempts::{MOST_ROWS, module},
        workers::{WORKERS, WORKERS_END, unencrypted},
    },
    desk::{Desk, Sampling, Verdict},
    number,
    session::Extent,
    text::printable,
};

const RATE: &[u8] = b"\xff\xff/global_config/config/fdb_client_info/client_txn_sample_rate";
const SIZE: &[u8] = b"\xff\xff/global_config/config/fdb_client_info/client_txn_size_limit";
const USUAL: &[u8] = b"default";
const USUAL_RATE: f64 = f64::INFINITY;
const USUAL_SIZE: i64 = -1;

fn refuse<D: Desk>(desk: &D, complaint: &str) -> Result<Verdict, Fault> {
    desk.warn(&format!("ERROR: {complaint}\n"));
    Ok(Verdict::Failed)
}

async fn show<D: Desk>(desk: &D) -> Result<Verdict, Fault> {
    let Sampling { rate, size } = desk.sampling().await?;
    let usual = || "default".to_owned();
    let rate = match rate.is_infinite() {
        true => usual(),
        false => format!("{rate:.6}"),
    };
    let size = match size {
        USUAL_SIZE => usual(),
        size => size.to_string(),
    };
    desk.tell(&format!(
        "Client profiling rate is set to {rate} and size limit is set to {size}.\n"
    ));
    Ok(Verdict::Done)
}

fn rate_of(word: &[u8]) -> Option<f64> {
    match word {
        USUAL => Some(USUAL_RATE),
        word => number::real(word),
    }
}

fn size_of(word: &[u8]) -> Option<i64> {
    match word {
        USUAL => Some(USUAL_SIZE),
        word => {
            let count = ByteCount::parse(&String::from_utf8_lossy(word), "")?;
            Some(count.0 as i64)
        }
    }
}

async fn change<D: Desk>(
    desk: &D,
    transaction: &D::Transaction,
    extent: Extent,
    [rate, size]: [&Bytes; 2],
) -> Result<Verdict, Fault> {
    match (rate_of(rate), size_of(size)) {
        (None, _) => refuse(desk, &format!("{} failed to parse.", printable(rate))),
        (Some(_), None) => refuse(desk, &format!("`{}` failed to parse.", printable(size))),
        (Some(rate), Some(size)) => {
            transaction.claim(Privilege::SpecialWrites)?;
            transaction.set(RATE, &tuple::of_real(rate))?;
            transaction.set(SIZE, &tuple::of_integer(size))?;
            match extent {
                Extent::Single => transaction.commit().await?,
                Extent::Open => {}
            }
            Ok(Verdict::Done)
        }
    }
}

async fn list<D: Desk>(desk: &D, transaction: &D::Transaction) -> Result<Verdict, Fault> {
    let workers = module(WORKERS, WORKERS_END)?;
    let rows = transaction.properties(&workers, MOST_ROWS).await?;
    rows.complete()?.iter().for_each(|row| {
        let address = unencrypted(&row.key[WORKERS.len()..]);
        desk.tell(&format!("{}\n", printable(address)));
    });
    Ok(Verdict::Done)
}

async fn manage_clients<D: Desk>(
    desk: &D,
    transaction: &D::Transaction,
    extent: Extent,
    words: &[Bytes],
) -> Result<Verdict, Fault> {
    match words {
        [action] if action == "get" => show(desk).await,
        [action, ..] if action == "get" => {
            refuse(desk, "Addtional arguments to `get` are not supported.")
        }
        [action, rate, size] if action == "set" => {
            change(desk, transaction, extent, [rate, size]).await
        }
        [action, ..] if action == "set" => refuse(
            desk,
            "Usage: profile client set <RATE|default> <SIZE|default>",
        ),
        [action, ..] => refuse(desk, &format!("Unknown action: {}", printable(action))),
        [] => refuse(desk, "Usage: profile client <get|set>"),
    }
}

pub async fn run<D: Desk>(
    desk: &D,
    transaction: &D::Transaction,
    extent: Extent,
    words: &[Bytes],
) -> Result<Verdict, Fault> {
    match &words[1..] {
        [] => Ok(Verdict::Misused),
        [subject, words @ ..] if subject == "client" => {
            manage_clients(desk, transaction, extent, words).await
        }
        [subject] if subject == "list" => list(desk, transaction).await,
        [subject, ..] if subject == "list" => refuse(desk, "Usage: profile list"),
        [subject, ..] => refuse(desk, &format!("Unknown type: {}", printable(subject))),
    }
}
