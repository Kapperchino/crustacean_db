use crustacean_core::{error::ErrorCode, interval::Interval, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{
    boundary::{Mutation, Window},
    container::{Chunk, Cipher, Unwrapping, Zstd},
    deltas,
    merge::{Bottom, Merged, Stream, merge},
    snapshot::{self, Row},
};

#[derive(Clone, Copy)]
pub struct File<'a> {
    pub bytes: &'a [u8],
    pub version: Version,
    pub cipher: Option<&'a dyn Cipher>,
}

impl<'a> File<'a> {
    fn unwrapping(&self, zstd: &'a dyn Zstd) -> Unwrapping<'a> {
        Unwrapping {
            zstd,
            cipher: self.cipher,
        }
    }
}

pub struct Granule<'a> {
    window: Window,
    snapshot: Option<File<'a>>,
    deltas: Vec<File<'a>>,
    recent: Vec<Mutation<'a>>,
}

impl<'a> Granule<'a> {
    pub fn new(
        window: Window,
        snapshot: Option<File<'a>>,
        deltas: Vec<File<'a>>,
        recent: Vec<Mutation<'a>>,
    ) -> Result<Self, ErrorCode> {
        let visible = recent
            .iter()
            .all(|mutation| window.contains(mutation.version));
        visible
            .then_some(Self {
                window,
                snapshot,
                deltas,
                recent,
            })
            .ok_or_else(|| Fault::violated("recent mutations are visible at the version read").code)
    }

    pub fn open(
        &self,
        range: Interval<'a>,
        zstd: &'a dyn Zstd,
    ) -> Result<Layers<'a, '_>, ErrorCode> {
        let snapshot = self
            .snapshot
            .iter()
            .map(|file| snapshot::open(file.bytes, range, file.unwrapping(zstd)))
            .next()
            .transpose()?;
        let deltas = self
            .deltas
            .iter()
            .map(|file| deltas::open(file.bytes, range, file.unwrapping(zstd)))
            .collect::<Result<_, _>>()?;
        Ok(Layers {
            range,
            window: self.window,
            snapshot,
            deltas,
            recent: &self.recent,
        })
    }
}

pub struct Layers<'a, 'r> {
    range: Interval<'a>,
    window: Window,
    snapshot: Option<Vec<Chunk<'a>>>,
    deltas: Vec<Vec<Chunk<'a>>>,
    recent: &'r [Mutation<'a>],
}

pub struct Materialized<'a> {
    pub merged: Merged<'a>,
    pub snapshot_rows: usize,
}

impl Layers<'_, '_> {
    pub fn materialize(&self) -> Result<Materialized<'_>, ErrorCode> {
        let base = self
            .snapshot
            .iter()
            .map(|chunks| snapshot::rows(chunks, self.range))
            .next()
            .transpose()?
            .unwrap_or_default();
        let snapshot_rows = base.len();
        let merged = match (self.deltas.as_slice(), self.recent) {
            ([], []) => Merged {
                rows: base,
                ..Merged::default()
            },
            _ => merge(&self.streams(&base)?, self.bottom()),
        };
        Ok(Materialized {
            merged,
            snapshot_rows,
        })
    }

    fn bottom(&self) -> Bottom {
        match self.snapshot {
            Some(_) => Bottom::Snapshot,
            None => Bottom::Deltas,
        }
    }

    fn streams<'s>(&'s self, base: &[Row<'s>]) -> Result<Vec<Stream<'s>>, ErrorCode> {
        let recent = (!self.recent.is_empty())
            .then(|| deltas::recent_stream(self.recent.iter().copied(), self.range, self.window));
        std::iter::once(Ok(snapshot::stream(base)))
            .chain(
                self.deltas
                    .iter()
                    .map(|chunks| deltas::stream(chunks, self.range, self.window)),
            )
            .chain(recent)
            .filter(|stream| !stream.as_ref().is_ok_and(Stream::is_blank))
            .collect()
    }
}
