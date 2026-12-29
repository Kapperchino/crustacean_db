use std::cell::RefCell;

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Row, Rows, Transaction, persevere_unless},
    file::logs::{DESTINATIONS, LOG_RANGES},
    uid::Uid,
    wire::Reader,
};
use crustacean_consistency::text::printable;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{eventual::Eventual, fault::Fault};
use crustacean_status::settings::{Destination, LogRange, separate_stream};
use futures::future::try_join;

use crate::{
    notebook::Notebook,
    patience::{before, deadline},
    settings::{is_late, unfetched},
};

const PATIENCE: f64 = 5.0;

fn destination(id: Uid) -> Destination {
    let [first, second] = id.0;
    Destination { first, second }
}

fn logged(row: &Row) -> Result<LogRange, Fault> {
    let mut key = Reader::new(&row.key[LOG_RANGES.len()..]);
    let id = Uid::read(&mut key)?;
    Ok(LogRange {
        begin: Bytes::copy_from_slice(key.rest()),
        end: Bytes::copy_from_slice(Reader::versioned(&row.value)?.text()?),
        destination: destination(id),
    })
}

fn shared(row: &Row) -> Result<LogRange, Fault> {
    let mut key = Reader::versioned(&row.key[DESTINATIONS.len()..])?;
    let range = key.range()?;
    Ok(LogRange {
        begin: range.begin().clone(),
        end: range.end().clone(),
        destination: destination(Uid::read(&mut Reader::new(&row.value))?),
    })
}

fn described(range: &LogRange) -> String {
    match range.begin.is_empty() && range.end.is_empty() {
        true => "the default backup set".to_owned(),
        false => format!(
            "`{}` - `{}`",
            printable(&range.begin),
            printable(&range.end)
        ),
    }
}

fn note_separate_streams(
    notebook: &impl Notebook,
    logging: Rows,
    destinations: Rows,
) -> Result<(), Fault> {
    let logging = logging.every();
    let logging: Vec<_> = logging.iter().map(logged).collect::<Result<_, _>>()?;
    let destinations = destinations.every();
    let destinations: Vec<_> = destinations.iter().map(shared).collect::<Result<_, _>>()?;
    let separate = separate_stream(&logging, &destinations).map(|index| &destinations[index]);
    separate.into_iter().for_each(|range| {
        let description = format!(
            "Backup and DR are not sharing the same stream of mutations for {}",
            described(range)
        );
        notebook.note("duplicate_mutation_streams", &description);
    });
    Ok(())
}

pub async fn shared_streams(
    notebook: impl Notebook,
    database: impl Database,
    rows: usize,
) -> Result<(), Fault> {
    database.discard_unbound(Dialect::Native);
    let transaction = database.begin_untraced(Dialect::Native);
    let deadline = deadline(&notebook, PATIENCE);
    let reads = RefCell::new(Vec::new());
    let privileges = [
        Privilege::FirstInLine,
        Privilege::LockAware,
        Privilege::SystemKeys,
    ];
    let checked = persevere_unless(&transaction, &privileges, is_late, async |transaction| {
        let [destinations, logging] = [DESTINATIONS, LOG_RANGES].map(|prefix| {
            let range = KeyRange::starting_with(Bytes::from_static(prefix));
            Eventual::launch(transaction.scan(&range, rows))
        });
        reads.replace(vec![logging.clone(), destinations.clone()]);
        let both = try_join(destinations.into_future(), logging.into_future());
        let (destinations, logging) = before(&deadline, both).await?.timely()?;
        note_separate_streams(&notebook, logging, destinations)?;
        before(&deadline, transaction.commit()).await?.timely()
    })
    .await;
    match checked {
        Ok(()) => Ok(()),
        Err(fault) if is_late(&fault) => {
            notebook.note("duplicate_mutation_fetch_timeout", &unfetched(DESTINATIONS));
            Ok(())
        }
        Err(fault) => notebook.gives_up_on("Unable to retrieve log ranges", fault),
    }
}
