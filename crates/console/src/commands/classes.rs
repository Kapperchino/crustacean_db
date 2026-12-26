use bytes::Bytes;
use crustacean_backup::database::Transaction;
use crustacean_runtime::fault::Fault;
use futures::future::try_join;

use crate::{
    commands::attempts::{MOST_ROWS, OPERATOR, attempt, attempt_or_explain, module},
    desk::{Desk, Verdict},
};

const TYPES: &[u8] = b"\xff\xff/configuration/process/class_type/";
const TYPES_END: &[u8] = b"\xff\xff/configuration/process/class_type0";
const SOURCES: &[u8] = b"\xff\xff/configuration/process/class_source/";
const SOURCES_END: &[u8] = b"\xff\xff/configuration/process/class_source0";

async fn list<D: Desk>(desk: &D) -> Result<Verdict, Fault> {
    let (types, sources) = (module(TYPES, TYPES_END)?, module(SOURCES, SOURCES_END)?);
    attempt(desk, OPERATOR, async |transaction| {
        let types = transaction.properties(&types, MOST_ROWS);
        let sources = transaction.properties(&sources, MOST_ROWS);
        let (types, sources) = try_join(types, sources).await?;
        let (types, sources) = (types.every(), sources.every());
        let addresses = types.iter().map(|row| &row.key[TYPES.len()..]);
        match addresses.eq(sources.iter().map(|row| &row.key[SOURCES.len()..])) {
            true => Ok(()),
            false => Err(Fault::violated("every process has a class and its source")),
        }?;
        if types.is_empty() {
            desk.tell("No processes are registered in the database.\n");
        }
        let count = types.len();
        desk.tell(&format!(
            "There are currently {count} processes in the database:\n"
        ));
        types.iter().zip(&sources).for_each(|(class, source)| {
            let [address, class, source] = [&class.key[TYPES.len()..], &class.value, &source.value]
                .map(String::from_utf8_lossy);
            desk.tell(&format!("  {address}: {class} ({source})\n"));
        });
        Ok(Verdict::Done)
    })
    .await
}

async fn change<D: Desk>(desk: &D, address: &[u8], class: &[u8]) -> Result<Verdict, Fault> {
    let key = [TYPES, address].concat();
    attempt_or_explain(desk, "", async |transaction| {
        match transaction.property(&key).await? {
            None => {
                desk.tell("No matching addresses found\n");
                Ok(Verdict::Failed)
            }
            Some(_) => {
                transaction.set(&key, class)?;
                transaction.commit().await?;
                Ok(Verdict::Done)
            }
        }
    })
    .await
}

pub async fn run<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [_] => list(desk).await,
        [_, address, class] => change(desk, address, class).await,
        _ => Ok(Verdict::Misused),
    }
}
