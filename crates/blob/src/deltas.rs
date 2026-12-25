use crustacean_core::{error::ErrorCode, interval::Interval, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{
    boundary::{Action, Boundary, Change, Gap, Mutation, Step, Window},
    chunker::{ChunkBytes, Chunker},
    container::{Chunk, Container, Contents, Kind, Unwrapping, Wrapping},
    merge::Stream,
    packed::Unpacker,
    sweep::Sweep,
};

pub fn write(
    mutations: &[Mutation],
    range: Interval,
    target: ChunkBytes,
    wrapping: Wrapping,
) -> Result<Contents, ErrorCode> {
    let mut chunker = Chunker::new(Kind::Deltas, target, wrapping);
    Sweep::new(range, mutations)?.try_for_each(|boundary| {
        chunker.add(boundary.key, boundary.bytes(), |contents| {
            boundary.pack(contents)
        })
    })?;
    chunker.finish(Some(range.end()))
}

pub fn write_empty(wrapping: Wrapping) -> Result<Contents, ErrorCode> {
    Chunker::new(Kind::Deltas, ChunkBytes(0), wrapping).finish(None)
}

pub fn open<'a>(
    file: &'a [u8],
    range: Interval,
    unwrapping: Unwrapping<'a>,
) -> Result<Vec<Chunk<'a>>, ErrorCode> {
    Container::open(file, Kind::Deltas, unwrapping)?.chunks_touching(range)
}

pub fn open_whole<'a>(
    file: &'a [u8],
    unwrapping: Unwrapping<'a>,
) -> Result<Vec<Chunk<'a>>, ErrorCode> {
    Container::open(file, Kind::Deltas, unwrapping)?.chunks()
}

fn unpack_all<'c, T>(
    chunks: &'c [Chunk],
    unpack: impl Fn(&mut Unpacker<'c>) -> Option<T>,
    key: impl Fn(&T) -> &'c [u8],
) -> Result<Vec<T>, ErrorCode> {
    let mut entries = Vec::new();
    for chunk in chunks {
        let mut source = chunk.unpack()?;
        let count = source
            .count()
            .ok_or_else(|| Fault::violated("a delta chunk counts its entries").code)?;
        let start = entries.len();
        for _ in 0..count {
            entries.push(
                unpack(&mut source)
                    .ok_or_else(|| Fault::violated("a delta chunk holds every entry").code)?,
            );
        }
        chunk.starts_with(entries.get(start).map(&key))?;
    }
    Ok(entries)
}

pub fn stream<'c>(
    chunks: &'c [Chunk],
    range: Interval,
    window: Window,
) -> Result<Stream<'c>, ErrorCode> {
    let steps = unpack_all(
        chunks,
        |source| Step::unpack(source, window),
        |step| step.key,
    )?;
    let first = steps.partition_point(|step| step.key < range.begin());
    let end = steps.partition_point(|step| step.key < range.end());
    let opening = steps[..first].last().map_or(Gap::Kept, |step| step.gap);
    steps[first..end]
        .is_sorted_by(|one, other| one.key < other.key)
        .then(|| Stream::condensed(opening, steps[first..end].iter().copied()))
        .ok_or_else(|| Fault::violated("delta entries ascend").code)
}

pub fn recent_stream<'a>(
    mutations: impl Iterator<Item = Mutation<'a>>,
    range: Interval<'a>,
    window: Window,
) -> Result<Stream<'a>, ErrorCode> {
    let visible: Vec<Mutation> = mutations
        .filter_map(|Mutation { version, change }| {
            clipped(change, range).map(|change| Mutation { version, change })
        })
        .collect();
    let steps = Sweep::new(range, &visible)?.map(|boundary| boundary.within(window));
    Ok(Stream::condensed(Gap::Kept, steps))
}

fn clipped<'a>(change: Change<'a>, range: Interval<'a>) -> Option<Change<'a>> {
    let holds = |key| range.begin() <= key && key < range.end();
    match change {
        Change::Set { key, .. } | Change::ClearKey(key) => holds(key).then_some(change),
        Change::ClearRange(cleared) => {
            let begin = cleared.begin().max(range.begin());
            let end = cleared.end().min(range.end());
            (begin < end)
                .then(|| Interval::new(begin, end).ok().map(Change::clear))
                .flatten()
        }
    }
}

struct OpenClear<'a> {
    begin: &'a [u8],
    version: Version,
}

pub fn history<'c>(chunks: &'c [Chunk]) -> Result<Vec<Mutation<'c>>, ErrorCode> {
    let boundaries = unpack_all(chunks, Boundary::unpack, |boundary| boundary.key)?;
    let mut mutations = Vec::new();
    let mut open: Option<OpenClear> = None;
    for Boundary {
        key,
        updates,
        cleared,
    } in boundaries
    {
        if let Some(OpenClear { begin, version }) = open {
            mutations.push(Mutation {
                version,
                change: Change::ClearRange(Interval::new(begin, key)?),
            });
        }
        open = cleared.map(|version| OpenClear {
            begin: key,
            version,
        });
        mutations.extend(updates.iter().filter_map(|update| match update.action {
            Action::Set(value) => Some(Mutation {
                version: update.version,
                change: Change::Set { key, value },
            }),
            Action::Clear => (cleared != Some(update.version)).then_some(Mutation {
                version: update.version,
                change: Change::ClearKey(key),
            }),
        }));
    }
    Ok(mutations)
}
