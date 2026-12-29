use std::rc::Rc;

use bytes::Bytes;
use crustacean_blob::{
    boundary::{Mutation, Window},
    container::{Cipher, Zstd},
    materialize::{File, Granule},
};
use crustacean_core::{interval::Interval, key::KeyRange, version::Version};
use crustacean_runtime::{eventual::Eventual, fault::Fault};

use crate::{
    depot::{Connection, Opener, Store},
    records::StoredFile,
    rows::RowPage,
};

pub struct Sealed<C> {
    pub file: StoredFile,
    pub cipher: Option<C>,
}

pub trait Chunk: 'static {
    type Cipher: Cipher;

    fn range(&self) -> KeyRange;
    fn included(&self) -> Version;
    fn snapshot(&self) -> Option<Sealed<Self::Cipher>>;
    fn deltas(&self) -> Vec<Sealed<Self::Cipher>>;
    fn recent(&self) -> Result<Vec<Mutation<'_>>, Fault>;
}

pub struct Layers<C> {
    pub window: Window,
    pub snapshot: Option<Sealed<C>>,
    pub deltas: Vec<Sealed<C>>,
}

struct Fetched<C> {
    version: Version,
    contents: Bytes,
    cipher: Option<C>,
}

impl<C: Cipher> Fetched<C> {
    fn as_file(&self) -> File<'_> {
        File {
            bytes: &self.contents,
            version: self.version,
            cipher: self.cipher.as_ref().map(|cipher| cipher as &dyn Cipher),
        }
    }
}

async fn read_file<O: Opener>(
    connection: Rc<Connection<O>>,
    file: StoredFile,
) -> Result<Bytes, Fault> {
    let name = std::str::from_utf8(&file.name)
        .map_err(|_| Fault::violated("a file name is readable text"))?;
    let store = connection.store_of(name)?;
    store.read(name, file.offset, file.length).await
}

struct Pending<C> {
    version: Version,
    contents: Eventual<Bytes>,
    cipher: Option<C>,
}

impl<C> Pending<C> {
    fn start<O: Opener>(
        connection: &Rc<Connection<O>>,
        sealed: Sealed<C>,
        started: &impl Fn(),
    ) -> Self {
        let version = sealed.file.version;
        let contents = Eventual::launch(read_file(connection.clone(), sealed.file));
        started();
        Self {
            version,
            contents,
            cipher: sealed.cipher,
        }
    }

    async fn finish(self) -> Result<Fetched<C>, Fault> {
        Ok(Fetched {
            version: self.version,
            contents: self.contents.await?,
            cipher: self.cipher,
        })
    }
}

pub async fn read_granule<O: Opener, C: Cipher>(
    zstd: impl Zstd,
    connection: Rc<Connection<O>>,
    layers: Layers<C>,
    range: KeyRange,
    started: impl Fn(),
) -> Result<RowPage, Fault> {
    materialize(zstd, connection, layers, Vec::new(), range, started).await
}

pub async fn read_chunk<O: Opener, K: Chunk>(
    zstd: impl Zstd,
    connection: Rc<Connection<O>>,
    chunk: &K,
    range: &KeyRange,
    window: Window,
) -> Result<RowPage, Fault> {
    match chunk.included() == window.until {
        true => Ok(()),
        false => Err(Fault::violated("a chunk includes the version read")),
    }?;
    let layers = Layers {
        window,
        snapshot: chunk.snapshot(),
        deltas: chunk.deltas(),
    };
    let recent = chunk.recent()?;
    materialize(zstd, connection, layers, recent, range.clone(), || ()).await
}

async fn materialize<O: Opener, C: Cipher>(
    zstd: impl Zstd,
    connection: Rc<Connection<O>>,
    layers: Layers<C>,
    recent: Vec<Mutation<'_>>,
    range: KeyRange,
    started: impl Fn(),
) -> Result<RowPage, Fault> {
    let snapshot = layers
        .snapshot
        .map(|sealed| Pending::start(&connection, sealed, &started));
    let waiting: Vec<Pending<C>> = layers
        .deltas
        .into_iter()
        .map(|sealed| Pending::start(&connection, sealed, &started))
        .collect();
    let snapshot = match snapshot {
        Some(pending) => Some(pending.finish().await?),
        None => None,
    };
    let mut deltas = Vec::with_capacity(waiting.len());
    for pending in waiting {
        deltas.push(pending.finish().await?);
    }
    let granule = Granule::new(
        layers.window,
        snapshot.as_ref().map(Fetched::as_file),
        deltas.iter().map(Fetched::as_file).collect(),
        recent,
    )
    .map_err(Fault::genuine)?;
    let range = Interval::new(range.begin(), range.end()).map_err(Fault::genuine)?;
    let opened = granule.open(range, &zstd).map_err(Fault::genuine)?;
    let materialized = opened.materialize().map_err(Fault::genuine)?;
    Ok(materialized.merged.rows.into_iter().collect())
}
