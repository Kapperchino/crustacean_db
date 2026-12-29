use std::collections::VecDeque;

use crustacean_core::{error::ErrorCode, interval::Interval, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{
    boundary::{Mutation, Window},
    container::{Cipher, Zstd},
    materialize::{File, Granule, Materialized},
};

pub trait Loader {
    fn start(&self, stored: &Stored<'_>) -> i64;
    fn contents(&self, load: i64, length: usize) -> Option<&[u8]>;
    fn release(&self, load: i64);
}

#[derive(Clone, Copy)]
pub struct Stored<'a> {
    pub name: &'a [u8],
    pub offset: i64,
    pub length: i64,
    pub whole_length: i64,
    pub version: Version,
    pub cipher: Option<&'a dyn Cipher>,
}

pub struct Portion<'a> {
    pub included: Version,
    pub range: Interval<'a>,
    pub snapshot: Option<Stored<'a>>,
    pub deltas: Vec<Stored<'a>>,
    pub recent: Vec<Mutation<'a>>,
}

struct Load<'a, L: Loader> {
    loader: &'a L,
    id: i64,
    stored: Stored<'a>,
}

impl<L: Loader> Drop for Load<'_, L> {
    fn drop(&mut self) {
        self.loader.release(self.id);
    }
}

impl<'a, L: Loader> Load<'a, L> {
    fn start(loader: &'a L, stored: Stored<'a>) -> Result<Self, ErrorCode> {
        match stored.offset == 0 && stored.length == stored.whole_length {
            true => Ok(Self {
                loader,
                id: loader.start(&stored),
                stored,
            }),
            false => Err(Fault::violated("a granule file is loaded whole").code),
        }
    }

    fn finish(&self) -> Result<File<'_>, ErrorCode> {
        let length = self.stored.length as usize;
        self.loader
            .contents(self.id, length)
            .map(|bytes| File {
                bytes,
                version: self.stored.version,
                cipher: self.stored.cipher,
            })
            .ok_or(ErrorCode::BLOB_GRANULE_FILE_LOAD_ERROR)
    }
}

struct Loads<'a, L: Loader> {
    snapshot: Option<Load<'a, L>>,
    deltas: Vec<Load<'a, L>>,
}

impl<'a, L: Loader> Loads<'a, L> {
    fn start(loader: &'a L, portion: &Portion<'a>) -> Result<Self, ErrorCode> {
        Ok(Self {
            snapshot: portion
                .snapshot
                .map(|stored| Load::start(loader, stored))
                .transpose()?,
            deltas: portion
                .deltas
                .iter()
                .map(|stored| Load::start(loader, *stored))
                .collect::<Result<_, _>>()?,
        })
    }
}

pub fn load_all<'a, L: Loader>(
    portions: &[Portion<'a>],
    window: Window,
    parallelism: usize,
    loader: &'a L,
    zstd: &dyn Zstd,
    mut accept: impl FnMut(&Portion<'a>, &Materialized<'_>),
) -> Result<(), ErrorCode> {
    let ahead = parallelism.max(1) - 1;
    let mut following = portions.iter().map(|portion| Loads::start(loader, portion));
    let mut started: VecDeque<Loads<'a, L>> = following
        .by_ref()
        .take(ahead)
        .collect::<Result<_, ErrorCode>>()?;
    for portion in portions {
        started.extend(following.next().transpose()?);
        let loads = started
            .pop_front()
            .ok_or_else(|| Fault::violated("each granule was started").code)?;
        match portion.included == window.until {
            true => Ok(()),
            false => Err(Fault::violated("a granule includes the version read").code),
        }?;
        let snapshot = loads.snapshot.as_ref().map(Load::finish).transpose()?;
        let deltas = loads
            .deltas
            .iter()
            .map(Load::finish)
            .collect::<Result<Vec<_>, _>>()?;
        let granule = Granule::new(window, snapshot, deltas, portion.recent.clone())?;
        let layers = granule.open(portion.range, zstd)?;
        accept(portion, &layers.materialize()?);
    }
    Ok(())
}
