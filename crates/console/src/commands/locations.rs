use std::cell::Cell;

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Rows, Selection, Transaction};
use crustacean_core::{error::ErrorCode, key::KeyRange, selector::KeySelector};
use crustacean_runtime::fault::Fault;
use crustacean_shard_movement::{
    identity::Id,
    keyspace::{KEY_SERVERS, SERVER_KEYS, SERVER_LIST, SERVER_TAGS, all_under, owned_by},
    placement::{Naming, Placement, TagBook},
    region_map::Boundary,
};
use futures::future::try_join_all;

use crate::{
    commands::attempts::{MOST_ROWS, attempt},
    desk::{Desk, Verdict},
    number,
    text::printable_range,
};

const LAST_KEY: &[u8] = b"\xff\xff";
const MOST_CUTS: i32 = 100_000;
const MOST_CUT_BYTES: i32 = 100_000_000;
const STAMPED_ID: usize = 24;
const READER: &[Privilege] = &[
    Privilege::FirstInLine,
    Privilege::ReadSystemKeys,
    Privilege::LockAware,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Physical,
    Logical,
}

#[derive(Clone, Copy)]
pub struct Limits {
    rows: i32,
    bytes: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Piece {
    pub range: KeyRange,
    pub value: Bytes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Holding {
    shard: Id,
    is_assigned: bool,
}

impl Limits {
    const TABLE: Self = Self {
        rows: MOST_ROWS as i32,
        bytes: MOST_ROWS as i32,
    };
    pub const CUTS: Self = Self {
        rows: MOST_CUTS,
        bytes: MOST_CUT_BYTES,
    };
}

impl Kind {
    fn of(placement: &Placement) -> Self {
        match placement.source_move == Id::ANONYMOUS_MOVE {
            true => Self::Logical,
            false => Self::Physical,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Physical => "Physical",
            Self::Logical => "Non-physical",
        }
    }
}

impl TryFrom<&Bytes> for Holding {
    type Error = Fault;

    fn try_from(value: &Bytes) -> Result<Self, Fault> {
        let shard = match &value[..] {
            b"" => Id::NONE,
            b"1" | b"3" => Id::ANONYMOUS_MOVE,
            stamped => stamped[..stamped.len().min(STAMPED_ID)]
                .last_chunk()
                .filter(|_| stamped.len() >= STAMPED_ID)
                .map(Id::decoded)
                .ok_or_else(|| Fault::violated("a holding names its shard"))?,
        };
        Ok(Self {
            shard,
            is_assigned: shard.0[1] != 0,
        })
    }
}

fn pieces(prefix: &[u8], range: &KeyRange, rows: Rows) -> Result<Vec<Piece>, Fault> {
    let is_limited = matches!(rows, Rows::Limited(_));
    let rows = rows.every();
    let place = |key: &Bytes| {
        key.starts_with(prefix)
            .then(|| key.slice(prefix.len()..))
            .filter(|key| key < range.end())
    };
    let placed: Vec<_> = rows
        .iter()
        .filter_map(|row| Some((place(&row.key)?, row.value.clone())))
        .collect();
    let reaches_end = !is_limited || rows.last().is_some_and(|row| place(&row.key).is_none());
    let first = placed.iter().rfind(|(key, _)| key <= range.begin());
    let first = first.map_or_else(Bytes::new, |(_, value)| value.clone());
    let later = placed.into_iter().filter(|(key, _)| key > range.begin());
    let end = reaches_end.then(|| (range.end().clone(), Bytes::new()));
    let cuts: Vec<_> = std::iter::once((range.begin().clone(), first))
        .chain(later)
        .chain(end)
        .collect();
    let pairs = cuts.windows(2);
    pairs
        .map(|pair| {
            Ok(Piece {
                range: KeyRange::new(pair[0].0.clone(), pair[1].0.clone())
                    .map_err(Fault::genuine)?,
                value: pair[0].1.clone(),
            })
        })
        .collect()
}

pub async fn read_pieces(
    transaction: &impl Transaction,
    prefix: &[u8],
    range: &KeyRange,
    limits: Limits,
) -> Result<Vec<Piece>, Fault> {
    let [begin, end] = [range.begin(), range.end()].map(|key| [prefix, key].concat().into());
    let whole = KeyRange::new(begin, end).map_err(Fault::genuine)?;
    let selection = Selection {
        begin: KeySelector::last_at_or_before(whole.begin().clone()),
        end: KeySelector::first_after(whole.end().clone()),
        rows: Some(limits.rows),
        bytes: Some(limits.bytes),
        least_rows: 2,
        ..Selection::from(&whole)
    };
    pieces(prefix, range, transaction.select(&selection).await?)
}

async fn tags(transaction: &impl Transaction) -> Result<TagBook, Fault> {
    let rows = transaction.scan(&all_under(SERVER_TAGS), MOST_ROWS).await?;
    let rows = rows.complete()?.into_iter().map(|row| Boundary {
        key: row.key,
        value: row.value,
    });
    Ok(TagBook::new(Naming::Tags, &rows.collect::<Vec<_>>()))
}

async fn describe<D: Desk>(
    desk: &D,
    transaction: &D::Transaction,
    servers: &[Id],
) -> Result<String, Fault> {
    let listings = servers
        .iter()
        .map(|id| transaction.get(&owned_by(SERVER_LIST, *id)));
    let listings = try_join_all(listings).await?;
    let described = servers.iter().zip(listings).map(|(id, listing)| {
        let listing = listing.ok_or_else(|| Fault::violated("a holder is listed"))?;
        let address = desk.stable_address(&listing)?;
        let address = String::from_utf8_lossy(&address);
        Ok(format!("ServerID: {id}, Addr: {address}"))
    });
    Ok(described.collect::<Result<Vec<_>, Fault>>()?.join(", "))
}

async fn tell_placement<D: Desk>(
    desk: &D,
    transaction: &D::Transaction,
    range: &KeyRange,
    placement: &Placement,
) -> Result<(), Fault> {
    let sources = describe(desk, transaction, &placement.sources).await?;
    let destinations = describe(desk, transaction, &placement.destinations).await?;
    desk.tell(&format!(
        "Range: {}, ShardID: {}, Src Servers: {sources}, Dest Servers: {destinations}\n",
        printable_range(range),
        placement.source_move
    ));
    Ok(())
}

async fn walk<D: Desk>(
    desk: &D,
    range: &KeyRange,
    is_enough: impl Fn() -> bool,
    step: impl AsyncFn(&D::Transaction, &KeyRange) -> Result<Vec<Piece>, Fault>,
) -> Result<(), Fault> {
    let mut left = range.clone();
    while !left.is_empty() && !is_enough() {
        let walked = attempt(desk, READER, async |transaction| {
            step(transaction, &left).await
        });
        let reached = walked.await?.last().map(|piece| piece.range.end().clone());
        let begin = reached.unwrap_or_else(|| left.begin().clone());
        left = KeyRange::new(begin, left.end().clone()).map_err(Fault::genuine)?;
    }
    Ok(())
}

fn everything() -> Result<KeyRange, Fault> {
    KeyRange::new(Bytes::new(), Bytes::from_static(LAST_KEY)).map_err(Fault::genuine)
}

async fn count_physical<D: Desk>(desk: &D) -> Result<Verdict, Fault> {
    let (every, physical) = (Cell::new(0), Cell::new(0));
    walk(
        desk,
        &everything()?,
        || false,
        async |transaction, left| {
            let tags = tags(transaction).await?;
            let pieces = read_pieces(transaction, KEY_SERVERS, left, Limits::TABLE).await?;
            pieces.iter().try_for_each(|piece| {
                let kind = Kind::of(&tags.decode(&piece.value)?);
                physical.set(physical.get() + i32::from(kind == Kind::Physical));
                Ok(())
            })?;
            every.set(every.get() + pieces.len());
            Ok(pieces)
        },
    )
    .await?;
    desk.tell(&format!(
        "Total number of shards: {}, number of physical shards: {}\n",
        every.get(),
        physical.get()
    ));
    Ok(Verdict::Done)
}

async fn resolve<D: Desk>(desk: &D, range: &KeyRange) -> Result<Verdict, Fault> {
    walk(
        desk,
        range,
        || false,
        async |transaction, left| {
            let tags = tags(transaction).await?;
            let pieces = read_pieces(transaction, KEY_SERVERS, left, Limits::TABLE).await?;
            for piece in &pieces {
                let placement = tags.decode(&piece.value)?;
                tell_placement(desk, transaction, &piece.range, &placement).await?;
            }
            Ok(pieces)
        },
    )
    .await?;
    Ok(Verdict::Done)
}

async fn list_shards<D: Desk>(desk: &D, wanted: i32, kind: Kind) -> Result<Verdict, Fault> {
    let found = Cell::new(0);
    let is_enough = || found.get() >= wanted;
    let limits = Limits {
        rows: wanted,
        ..Limits::TABLE
    };
    walk(
        desk,
        &everything()?,
        is_enough,
        async |transaction, left| {
            let tags = tags(transaction).await?;
            let pieces = read_pieces(transaction, KEY_SERVERS, left, limits).await?;
            for piece in &pieces {
                if !is_enough() {
                    let placement = tags.decode(&piece.value)?;
                    if Kind::of(&placement) == kind {
                        tell_placement(desk, transaction, &piece.range, &placement).await?;
                        found.set(found.get() + 1);
                    }
                }
            }
            Ok(pieces)
        },
    )
    .await?;
    desk.tell(&format!("Found {} {} shards\n", found.get(), kind.name()));
    Ok(Verdict::Done)
}

async fn list_holdings<D: Desk>(desk: &D, server: Id) -> Result<Verdict, Fault> {
    let prefix = [&owned_by(SERVER_KEYS, server)[..], b"/"].concat();
    walk(
        desk,
        &everything()?,
        || false,
        async |transaction, left| {
            let pieces = read_pieces(transaction, &prefix, left, Limits::CUTS).await?;
            pieces.iter().try_for_each(|piece| {
                let Holding { shard, is_assigned } = Holding::try_from(&piece.value)?;
                desk.tell(&format!(
                    "Range: {}, ShardID: {shard}, Assigned: {is_assigned}\n",
                    printable_range(&piece.range)
                ));
                Ok(())
            })?;
            Ok(pieces)
        },
    )
    .await?;
    Ok(Verdict::Done)
}

fn id(word: &[u8]) -> Result<Id, Fault> {
    let id = crustacean_backup::uid::Uid::parse(word);
    id.map(|id| Id(id.0))
        .ok_or_else(|| Fault::violated("an id has 32 digits"))
}

pub fn count(word: &[u8]) -> Result<i32, Fault> {
    number::leading(word)
        .and_then(|count| i32::try_from(count).ok())
        .ok_or_else(|| Fault::genuine(ErrorCode::UNKNOWN_ERROR))
}

pub async fn run<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    let texts: Vec<&[u8]> = words[1..].iter().map(|word| &word[..]).collect();
    match (&texts[..], &words[1..]) {
        ([b"physicalshards"], _) => count_physical(desk).await,
        ([b"resolve", _], [_, key]) => resolve(desk, &KeyRange::single(key.clone())).await,
        ([b"resolve", _, _], [_, begin, end]) => {
            let range = KeyRange::new(begin.clone(), end.clone()).map_err(Fault::genuine)?;
            resolve(desk, &range).await
        }
        ([b"servershards", server], _) => list_holdings(desk, id(server)?).await,
        ([b"listshards", wanted], _) => list_shards(desk, count(wanted)?, Kind::Logical).await,
        ([b"listshards", wanted, b"physical"], _) => {
            list_shards(desk, count(wanted)?, Kind::Physical).await
        }
        _ => Ok(Verdict::Misused),
    }
}

#[cfg(test)]
mod tests {
    use crustacean_backup::database::Row;

    use super::*;

    fn rows(keys: &[&'static str]) -> Vec<Row> {
        let row = |key: &&'static str| Row {
            key: Bytes::from_static(key.as_bytes()),
            value: Bytes::from_static(key.as_bytes()),
        };
        keys.iter().map(row).collect()
    }

    fn found(rows: Rows) -> Vec<(Bytes, Bytes, Bytes)> {
        let range = KeyRange::new("c".into(), "x".into()).expect("an ordered range");
        let pieces = pieces(b"p/", &range, rows).expect("pieces");
        let parts = pieces.into_iter().map(|piece| {
            let (begin, end) = (piece.range.begin().clone(), piece.range.end().clone());
            (begin, end, piece.value)
        });
        parts.collect()
    }

    fn piece(begin: &'static str, end: &'static str, value: &'static str) -> (Bytes, Bytes, Bytes) {
        (begin.into(), end.into(), value.into())
    }

    #[test]
    fn pieces_start_with_the_value_before_the_range() {
        let whole = Rows::Complete(rows(&["p/a", "p/m", "p/z"]));
        let wanted = [piece("c", "m", "p/a"), piece("m", "x", "p/m")];
        assert_eq!(found(whole), wanted);
        let stranger = Rows::Complete(rows(&["o/a"]));
        assert_eq!(found(stranger), [piece("c", "x", "")]);
    }

    #[test]
    fn a_limited_read_stops_at_its_last_row() {
        let part = Rows::Limited(rows(&["p/a", "p/m"]));
        assert_eq!(found(part), [piece("c", "m", "p/a")]);
        let past = Rows::Limited(rows(&["p/a", "p/z"]));
        assert_eq!(found(past), [piece("c", "x", "p/a")]);
    }
}
