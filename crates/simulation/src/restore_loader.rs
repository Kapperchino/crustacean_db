use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    change::{Change, Decoded},
    database::Row,
    file::{
        decoding::{read_ranges, read_shaky},
        depot::{self, Block},
    },
    restore::{
        asset::Asset,
        duty::Mailbox,
        loader::{
            Cargo, Consignment, Knobs, LoadRequest, Loader, LoaderLetter, SendRequest, Shipping,
        },
        parsing::{Chunk, Container, File, Loading, Sample, Source},
        role::{Surroundings, Tenure, Title, Usage},
        routes::Routes,
        worker::Post,
    },
    uid::Uid,
};
use crustacean_core::version::Version;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::FlowDatabase,
    file_backup::{FlowRegistry, FlowSource},
    flow::{Outcome, RawOperation, fetched, finished, started},
    host::FlowHost,
    memory::{Items, flagged},
    restore::{
        FlowBatch, FlowCounters, FlowSurroundings, RawAsset, RawBatch, RawDated, RawRangeVersion,
        RawReply, RawRoute, RawSample, novelty,
    },
};

pub type FlowLoader = Loader<FlowLoading>;
type RawPeers = c_void;
type RawOrigin = c_void;

#[repr(C)]
struct RawParcel {
    applier: Uid,
    changes: Items<RawDated>,
}

#[repr(C)]
struct RawConsignment {
    index: i64,
    parcels: Items<RawParcel>,
    batch: i32,
}

unsafe extern "C-unwind" {
    fn crustacean_loader_peers_release(peers: *mut RawPeers);
    fn crustacean_loader_origin_drop(origin: *mut RawOrigin);
    fn crustacean_loader_open(peers: *mut RawPeers, name: Items<u8>) -> *mut RawOperation;
    fn crustacean_loader_unseal(
        peers: *mut RawPeers,
        header: Items<u8>,
        sealed: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_loader_sample(key: Items<u8>, bytes: i64) -> i64;
    fn crustacean_loader_send_samples(
        peers: *mut RawPeers,
        batch: i32,
        samples: Items<RawSample>,
    ) -> *mut RawOperation;
    fn crustacean_loader_ship(
        peers: *mut RawPeers,
        origin: *const RawOrigin,
        consignment: RawConsignment,
    ) -> *mut RawBatch;
    fn crustacean_loader_visit(peers: *mut RawPeers, url: Items<u8>, proxy: Items<u8>) -> Outcome;
}

struct Peers(*mut RawPeers);

impl Drop for Peers {
    fn drop(&mut self) {
        unsafe { crustacean_loader_peers_release(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowLoading {
    surroundings: FlowSurroundings,
    peers: Rc<Peers>,
}

impl FlowLoading {
    fn raw(&self) -> *mut RawPeers {
        self.peers.0
    }

    fn source(&self, asset: &Asset) -> Operation<FlowSource> {
        started(unsafe { crustacean_loader_open(self.raw(), asset.name.as_ref().into()) })
            .map_ok(FlowSource::received)
            .boxed_local()
    }
}

fn block_of(asset: &Asset) -> Block {
    Block {
        offset: asset.offset,
        bytes: asset.length,
    }
}

impl Surroundings for FlowLoading {
    type Host = FlowHost;
    type Database = FlowDatabase;
    type Counters = FlowCounters;

    fn host(&self) -> &FlowHost {
        self.surroundings.host()
    }

    fn database(&self) -> &FlowDatabase {
        self.surroundings.database()
    }

    fn counters(&self, batch: i32) -> FlowCounters {
        self.surroundings.counters(batch)
    }

    fn usage(&self) -> Option<Usage> {
        self.surroundings.usage()
    }

    fn process_memory(&self) -> i64 {
        self.surroundings.process_memory()
    }

    fn unique_id(&self) -> Uid {
        self.surroundings.unique_id()
    }
}

impl Loading for FlowLoading {
    type Opened = FlowSource;

    fn read(&self, asset: &Asset) -> Operation<Chunk<FlowSource>> {
        let (host, block, opened) = (self.host().clone(), block_of(asset), self.source(asset));
        async move {
            let source = opened.await?;
            Ok(Chunk {
                contents: read_shaky(&host, &source, block).await?,
                path: depot::Source::name(&source).into(),
                opened: source,
            })
        }
        .boxed_local()
    }

    fn read_rows(&self, asset: &Asset) -> Operation<Vec<Row>> {
        let (host, block, opened) = (self.host().clone(), block_of(asset), self.source(asset));
        let database = self.database().clone();
        async move {
            let source = opened.await?;
            read_ranges(&host, &FlowRegistry, &database, &source, block).await
        }
        .boxed_local()
    }

    fn unseal(&self, change: &Change) -> Operation<Change> {
        let (header, sealed) = (change.first.as_ref(), change.second.as_ref());
        let unsealed =
            fetched(unsafe { crustacean_loader_unseal(self.raw(), header.into(), sealed.into()) });
        async move { Decoded::try_from(&Bytes::from(unsealed.await?)).map(|decoded| decoded.change) }
            .boxed_local()
    }

    fn sampled_bytes(&self, key: &Bytes, bytes: i64) -> Option<i64> {
        let sampled = unsafe { crustacean_loader_sample(key.as_ref().into(), bytes) };
        (sampled >= 0).then_some(sampled)
    }
}

pub struct FlowOrigin(*mut RawOrigin);

impl Drop for FlowOrigin {
    fn drop(&mut self) {
        unsafe { crustacean_loader_origin_drop(self.0) };
    }
}

impl Shipping for FlowLoading {
    type Origin = FlowOrigin;

    fn open(&self, container: &Container) -> Result<(), Fault> {
        let (url, proxy) = (container.url.as_ref(), container.proxy.as_ref());
        unsafe { crustacean_loader_visit(self.raw(), url.into(), proxy.into()) }.finished()
    }

    fn send_samples(&self, batch: i32, samples: &[Sample]) -> Operation<()> {
        let samples: Vec<RawSample> = samples
            .iter()
            .map(|sample| RawSample {
                key: sample.key.as_ref().into(),
                bytes: sample.bytes,
            })
            .collect();
        finished(unsafe {
            crustacean_loader_send_samples(self.raw(), batch, samples.as_slice().into())
        })
    }

    fn ship(&self, origin: &FlowOrigin, consignment: Consignment) -> Operation<()> {
        let changes: Vec<Vec<RawDated>> = consignment
            .parcels
            .iter()
            .map(|parcel| {
                parcel
                    .changes
                    .iter()
                    .map(|dated| RawDated {
                        version: dated.at.version.0,
                        sub: dated.at.sub,
                        kind: dated.change.kind.0.into(),
                        first: dated.change.first.as_ref().into(),
                        second: dated.change.second.as_ref().into(),
                    })
                    .collect()
            })
            .collect();
        let parcels: Vec<RawParcel> = consignment
            .parcels
            .iter()
            .zip(&changes)
            .map(|(parcel, changes)| RawParcel {
                applier: parcel.applier,
                changes: changes.as_slice().into(),
            })
            .collect();
        let raw = RawConsignment {
            index: consignment.index,
            parcels: parcels.as_slice().into(),
            batch: consignment.batch,
        };
        let batch = unsafe { crustacean_loader_ship(self.raw(), origin.0, raw) };
        FlowBatch::received(batch, novelty).deliver(self.host())
    }
}

#[repr(C)]
pub struct RawFile {
    asset: RawAsset,
    url: Items<u8>,
    proxy: Items<u8>,
    block_bytes: i64,
    version: i64,
    source: i32,
}

impl RawFile {
    unsafe fn to_file(&self) -> Result<File, Fault> {
        let sources = [
            Source::PartitionedLog,
            Source::Log,
            Source::Rows {
                version: Version(self.version),
            },
        ];
        Ok(File {
            source: sources[self.source as usize],
            block_bytes: self.block_bytes,
            container: unsafe {
                Container {
                    url: self.url.to_bytes(),
                    proxy: self.proxy.to_bytes(),
                }
            },
            asset: unsafe { self.asset.to_asset() }?,
        })
    }
}

type RawPost = c_void;
type RawLetter = c_void;

#[derive(Clone, Copy)]
#[repr(i32)]
#[allow(dead_code)]
enum Topic {
    Heartbeat,
    Configure,
    Load,
    Send,
    Initialize,
    FinishBatch,
    Finish,
}

#[repr(C)]
struct RawPage {
    topic: Topic,
    batch: i32,
    choice: i32,
    reply: RawReply,
    file: RawFile,
    origin: *mut RawOrigin,
    versions: Items<RawRangeVersion>,
    routes: Items<RawRoute>,
}

unsafe extern "C-unwind" {
    fn crustacean_loader_knobs() -> Knobs;
    fn crustacean_loader_post_id(post: *const RawPost) -> Uid;
    fn crustacean_loader_peers(post: *const RawPost) -> *mut RawPeers;
    fn crustacean_loader_next(post: *const RawPost) -> *mut RawOperation;
    fn crustacean_loader_open_letter(post: *const RawPost, letter: *mut RawLetter) -> RawPage;
    fn crustacean_loader_letter_drop(letter: *mut RawLetter);
    fn crustacean_loader_drop(post: *mut RawPost);
}

struct Letter(*mut RawLetter);

impl Drop for Letter {
    fn drop(&mut self) {
        unsafe { crustacean_loader_letter_drop(self.0) };
    }
}

struct Owned(*mut RawPost);

impl Drop for Owned {
    fn drop(&mut self) {
        unsafe { crustacean_loader_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowLoaderMail(Rc<Owned>);

impl FlowLoaderMail {
    pub fn hired(post: *mut RawPost, database: FlowDatabase) -> Post<FlowLoader, Self> {
        let id = unsafe { crustacean_loader_post_id(post) };
        let loading = FlowLoading {
            surroundings: FlowSurroundings {
                title: Title::Loader,
                id,
                host: FlowHost { id: id.0 },
                database,
            },
            peers: Rc::new(Peers(unsafe { crustacean_loader_peers(post) })),
        };
        Post {
            role: Loader::new(loading, id, unsafe { crustacean_loader_knobs() }),
            mail: Self(Rc::new(Owned(post))),
        }
    }

    fn open(&self, letter: u64) -> LoaderLetter<FlowOrigin> {
        let letter = Letter(letter as *mut RawLetter);
        let page = unsafe { crustacean_loader_open_letter(self.0.0, letter.0) };
        let batch = page.batch;
        match page.topic {
            Topic::Heartbeat => LoaderLetter::Heartbeat(page.reply.with_novelty()),
            Topic::Configure => {
                let versions = unsafe { page.versions.as_slice() }.iter();
                let versions = versions
                    .map(|known| (unsafe { known.range.to_range() }, Version(known.version)));
                LoaderLetter::Configure(versions.collect(), page.reply.with_novelty())
            }
            Topic::Load => {
                let (origin, reply) = (FlowOrigin(page.origin), page.reply.with_novelty());
                LoaderLetter::Load(unsafe { page.file.to_file() }.map(|file| LoadRequest {
                    batch,
                    file,
                    origin,
                    reply,
                }))
            }
            Topic::Send => {
                let routes = unsafe { page.routes.as_slice() }
                    .iter()
                    .map(|route| (unsafe { route.begin.to_bytes() }, route.applier));
                LoaderLetter::Send(SendRequest {
                    batch,
                    cargo: flagged(page.choice, Cargo::Rows, Cargo::Logs),
                    routes: Routes::from_iter(routes),
                    reply: page.reply.with_novelty(),
                })
            }
            Topic::Initialize => LoaderLetter::Initialize(batch, page.reply.with_novelty()),
            Topic::FinishBatch => LoaderLetter::FinishBatch(batch, page.reply.with_novelty()),
            Topic::Finish => {
                let tenure = flagged(page.choice, Tenure::Ends, Tenure::Continues);
                LoaderLetter::Finish(tenure, page.reply.with_novelty())
            }
        }
    }
}

impl Mailbox for FlowLoaderMail {
    type Letter = LoaderLetter<FlowOrigin>;

    fn next(&self) -> Operation<LoaderLetter<FlowOrigin>> {
        let mail = self.clone();
        started(unsafe { crustacean_loader_next(self.0.0) })
            .map_ok(move |letter| mail.open(letter))
            .boxed_local()
    }
}
