use std::rc::Rc;

use bytes::Bytes;
use crustacean_backup::database::Transaction;
use crustacean_blob::{boundary::Window, container::Zstd};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::{Host, Operation},
    witness::witnessed,
};

use crate::{
    depot::{Connection, Opener},
    reading::{Chunk, read_chunk},
    rows::RowPage,
};

const MOST_RETRIES: usize = 10;
const NOTHING_STORED: Fault = Fault::genuine(ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD);
const FINISHED: Fault = Fault::genuine(ErrorCode::END_OF_STREAM);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Remainder {
    Nothing,
    After(Bytes),
}

pub trait Supply: Host + Zstd {
    type Transaction: Transaction;
    type Chunk: Chunk;
    type Opener: Opener;

    fn transaction(&self) -> &Self::Transaction;
    fn chunks(&self, range: &KeyRange, version: Version) -> Operation<Vec<Self::Chunk>>;
    fn read_at(&self, version: Version);
    fn send(&self, rows: &RowPage, remainder: Remainder);
    fn close(&self, fault: Fault);
    fn explain(&self, fault: Fault) -> String;
}

fn debug(kind: &'static std::ffi::CStr) -> Event {
    Event::new(Severity::Debug, kind).unnamed()
}

async fn list_chunks<S: Supply>(
    supply: &S,
    range: &KeyRange,
    version: Version,
) -> Result<Vec<S::Chunk>, Fault> {
    let mut retries = 0;
    let mut listed = supply.chunks(range, version).await;
    while let Err(fault) = listed {
        match fault != Fault::CANCELLED && retries < MOST_RETRIES {
            true => supply.transaction().recover(fault).await,
            false => Err(fault),
        }?;
        retries += 1;
        listed = supply.chunks(range, version).await;
    }
    listed.inspect(|chunks| {
        supply.report(
            debug(c"ReadBlobGranules")
                .detail(c"Keys", range)
                .detail(c"Chunks", chunks.len())
                .detail(c"FetchVersion", version.0),
        );
    })
}

pub fn covers<'a>(ranges: impl IntoIterator<Item = &'a KeyRange>, wanted: &KeyRange) -> bool {
    let reached = ranges
        .into_iter()
        .scan(wanted.begin().clone(), |reached, range| {
            let adjoins = range.begin() <= reached;
            *reached = reached.clone().max(range.end().clone());
            adjoins.then(|| reached.clone())
        })
        .last();
    reached.is_some_and(|reached| reached >= *wanted.end())
}

async fn copy<S: Supply>(
    supply: &S,
    connection: Option<Rc<Connection<S::Opener>>>,
    range: &KeyRange,
    version: Version,
) -> Result<(), Fault> {
    let connection =
        connection.ok_or_else(|| Fault::violated("restored granules have a location"))?;
    let chunks = list_chunks(supply, range, version).await?;
    let ranges: Vec<KeyRange> = chunks.iter().map(Chunk::range).collect();
    covers(&ranges, range).then_some(()).ok_or(NOTHING_STORED)?;
    let window = Window {
        since: Version(0),
        until: version,
    };
    let last = chunks.len() - 1;
    for (place, (chunk, portion)) in chunks.iter().zip(&ranges).enumerate() {
        let rows = read_chunk(supply.clone(), connection.clone(), chunk, range, window).await?;
        supply.report(
            debug(c"ReadBlobData")
                .detail(c"Rows", rows.len())
                .detail(c"ChunkRange", portion)
                .detail(c"FetchVersion", version.0),
        );
        let remainder = match place == last {
            true => Remainder::Nothing,
            false => Remainder::After(portion.end().clone()),
        };
        supply.send(&rows, remainder);
    }
    supply.close(FINISHED);
    Ok(())
}

pub async fn fetch<S: Supply>(
    supply: S,
    connection: Option<Rc<Connection<S::Opener>>>,
    range: KeyRange,
    version: Version,
) -> Result<(), Fault> {
    let fail = |fault| {
        supply.report(
            Event::new(Severity::Warning, c"ReadBlobDataFailure")
                .unnamed()
                .repeated(Repetition::OncePerFiveSeconds)
                .detail(c"Keys", &range)
                .detail(c"FetchVersion", version.0)
                .detail(c"Error", supply.explain(fault)),
        );
        let _ = supply.transaction().reset();
        supply.read_at(version);
        supply.close(fault);
    };
    match witnessed(fail, copy(&supply, connection, &range, version)).await {
        Err(Fault::CANCELLED) => Err(Fault::CANCELLED),
        Ok(()) | Err(_) => Ok(()),
    }
}
