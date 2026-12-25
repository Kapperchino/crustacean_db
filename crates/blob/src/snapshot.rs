use crustacean_core::{error::ErrorCode, interval::Interval, key::successor};
use crustacean_runtime::fault::Fault;

use crate::{
    boundary::{Action, Gap, Step},
    chunker::{ChunkBytes, Chunker},
    container::{Chunk, Container, Contents, Kind, Unwrapping, Wrapping},
    merge::Stream,
    packed::{Unpacker, put_text},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Row<'a> {
    pub key: &'a [u8],
    pub value: &'a [u8],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arrangement {
    Sorted,
    Unsorted,
}

pub fn write<'a>(
    rows: impl IntoIterator<Item = Row<'a>>,
    arrangement: Arrangement,
    target: ChunkBytes,
    wrapping: Wrapping,
) -> Result<Contents, ErrorCode> {
    let mut chunker = Chunker::new(Kind::Snapshot, target, wrapping);
    let last = rows.into_iter().try_fold(None, |previous, row| {
        let ordered = previous.is_none_or(|previous| previous < row.key);
        match (arrangement, ordered) {
            (Arrangement::Sorted, false) => Err(Fault::violated("snapshot rows are sorted").code),
            (Arrangement::Sorted, true) | (Arrangement::Unsorted, _) => {
                chunker.add(row.key, row.key.len() + row.value.len(), |contents| {
                    put_text(contents, row.key);
                    put_text(contents, row.value);
                })
            }
        }
        .map(|()| Some(row.key))
    })?;
    chunker.finish(last.map(successor).as_deref())
}

pub fn open<'a>(
    file: &'a [u8],
    range: Interval,
    unwrapping: Unwrapping<'a>,
) -> Result<Vec<Chunk<'a>>, ErrorCode> {
    Container::open(file, Kind::Snapshot, unwrapping)?.chunks_touching(range)
}

fn unpack_row<'c>(source: &mut Unpacker<'c>) -> Option<Row<'c>> {
    Some(Row {
        key: source.text()?,
        value: source.text()?,
    })
}

pub fn rows<'c>(chunks: &'c [Chunk], range: Interval) -> Result<Vec<Row<'c>>, ErrorCode> {
    let mut rows = Vec::new();
    for chunk in chunks {
        let mut source = chunk.unpack()?;
        let count = source
            .count()
            .ok_or_else(|| Fault::violated("a snapshot chunk counts its rows").code)?;
        let start = rows.len();
        for _ in 0..count {
            rows.push(
                unpack_row(&mut source)
                    .ok_or_else(|| Fault::violated("a snapshot chunk holds every row").code)?,
            );
        }
        chunk.starts_with(rows.get(start).map(|row: &Row| row.key))?;
    }
    rows.truncate(rows.partition_point(|row| row.key < range.end()));
    rows.drain(..rows.partition_point(|row| row.key < range.begin()));
    Ok(rows)
}

pub fn stream<'a>(rows: &[Row<'a>]) -> Stream<'a> {
    Stream {
        opening: Gap::Kept,
        steps: rows
            .iter()
            .map(|row| Step {
                key: row.key,
                action: Some(Action::Set(row.value)),
                gap: Gap::Kept,
            })
            .collect(),
    }
}
