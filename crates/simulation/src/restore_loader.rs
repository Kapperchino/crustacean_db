use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    change::{Change, Decoded},
    database::Row,
    restore::{
        asset::Asset,
        loader::{Cargo, Consignment, Knobs, LoadRequest, Loader, SendRequest, Shipping},
        parsing::{Chunk, Container, File, Loading, Sample, Source},
        role::{Surroundings, Tenure, Title, Usage},
        routes::Routes,
    },
    uid::Uid,
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::{FlowDatabase, scanned},
    flow::{Outcome, RawCompletion, RawOperation, fetched, finished},
    host::FlowHost,
    memory::Items,
    restore::{
        FlowCounters, FlowSurroundings, RawAsset, RawDated, RawRangeVersion, RawReply, RawRoute,
        RawSample,
    },
};

type FlowLoader = Loader<FlowLoading>;
type RawPeers = c_void;
type RawOrigin = c_void;

#[repr(C)]
struct RawBlock {
    name: Items<u8>,
    offset: i64,
    length: i64,
}

impl From<&Asset> for RawBlock {
    fn from(asset: &Asset) -> Self {
        Self {
            name: asset.name.as_ref().into(),
            offset: asset.offset,
            length: asset.length,
        }
    }
}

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
    fn crustacean_loader_peers_retain(peers: *mut RawPeers);
    fn crustacean_loader_peers_release(peers: *mut RawPeers);
    fn crustacean_loader_origin_drop(origin: *mut RawOrigin);
    fn crustacean_loader_read(peers: *mut RawPeers, block: RawBlock) -> *mut RawOperation;
    fn crustacean_loader_read_rows(peers: *mut RawPeers, block: RawBlock) -> *mut RawOperation;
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
    ) -> *mut RawOperation;
}

struct Peers(NonNull<RawPeers>);

impl Peers {
    unsafe fn retained(peers: NonNull<RawPeers>) -> Self {
        unsafe { crustacean_loader_peers_retain(peers.as_ptr()) };
        Self(peers)
    }
}

impl Drop for Peers {
    fn drop(&mut self) {
        unsafe { crustacean_loader_peers_release(self.0.as_ptr()) };
    }
}

#[derive(Clone)]
pub struct FlowLoading {
    surroundings: FlowSurroundings,
    peers: Rc<Peers>,
}

impl FlowLoading {
    fn raw(&self) -> *mut RawPeers {
        self.peers.0.as_ptr()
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
    fn read(&self, asset: &Asset) -> Operation<Chunk> {
        let length = asset.length as usize;
        fetched(unsafe { crustacean_loader_read(self.raw(), asset.into()) })
            .map_ok(move |fetched| {
                let mut contents = Bytes::from(fetched);
                let path = contents.split_off(length);
                Chunk { contents, path }
            })
            .boxed_local()
    }

    fn read_rows(&self, asset: &Asset) -> Operation<Vec<Row>> {
        scanned(unsafe { crustacean_loader_read_rows(self.raw(), asset.into()) })
            .map_ok(Vec::from)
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
        finished(unsafe { crustacean_loader_ship(self.raw(), origin.0, raw) })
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

#[derive(Clone, Copy)]
#[repr(i32)]
#[allow(dead_code)]
pub enum LoaderChore {
    Dispatch,
    RefreshUsage,
    ReportUsage,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_loader_new(
    id: Uid,
    database: NonNull<c_void>,
    peers: NonNull<c_void>,
    knobs: Knobs,
) -> *mut FlowLoader {
    let loading = FlowLoading {
        surroundings: FlowSurroundings {
            title: Title::Loader,
            id,
            host: FlowHost { id: id.0 },
            database: unsafe { FlowDatabase::retained(database) },
        },
        peers: Rc::new(unsafe { Peers::retained(peers) }),
    };
    Box::into_raw(Box::new(Loader::new(loading, id, knobs)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_loader_drop(loader: *mut FlowLoader) {
    drop(unsafe { Box::from_raw(loader) });
}

#[exported]
pub extern "C-unwind" fn crustacean_loader_perform(
    loader: &FlowLoader,
    chore: LoaderChore,
    completion: RawCompletion,
) -> u64 {
    let loader = loader.clone();
    completion.run(match chore {
        LoaderChore::Dispatch => loader.dispatch().boxed_local(),
        LoaderChore::RefreshUsage => loader.refresh_usage().boxed_local(),
        LoaderChore::ReportUsage => loader.report_usage().boxed_local(),
    })
}

#[exported]
pub extern "C-unwind" fn crustacean_loader_heartbeat(
    loader: &FlowLoader,
    reply: RawReply,
    completion: RawCompletion,
) -> u64 {
    let answered = loader.clone().answer_heartbeat(reply.with_novelty());
    completion.run(answered.boxed_local())
}

#[exported]
pub extern "C-unwind" fn crustacean_loader_initialize(
    loader: &FlowLoader,
    batch: i32,
    reply: RawReply,
    completion: RawCompletion,
) -> u64 {
    let initialized = loader.clone().initialize(batch, reply.with_novelty());
    completion.run(initialized.boxed_local())
}

#[exported]
pub extern "C-unwind" fn crustacean_loader_finish_batch(
    loader: &FlowLoader,
    batch: i32,
    reply: RawReply,
    completion: RawCompletion,
) -> u64 {
    let finished = loader.clone().finish_batch(batch, reply.with_novelty());
    completion.run(finished.boxed_local())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_loader_configure(
    loader: &FlowLoader,
    versions: Items<RawRangeVersion>,
    reply: RawReply,
) {
    let versions: Vec<(KeyRange, Version)> = unsafe { versions.as_slice() }
        .iter()
        .map(|known| (unsafe { known.range.to_range() }, Version(known.version)))
        .collect();
    loader.configure(&versions, reply.with_novelty());
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_loader_load(
    loader: &FlowLoader,
    batch: i32,
    file: RawFile,
    origin: *mut RawOrigin,
    reply: RawReply,
) -> Outcome {
    let origin = FlowOrigin(origin);
    unsafe { file.to_file() }
        .map(|file| {
            loader.request_load(LoadRequest {
                batch,
                file,
                origin,
                reply: reply.with_novelty(),
            });
        })
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_loader_send(
    loader: &FlowLoader,
    batch: i32,
    cargo: i32,
    routes: Items<RawRoute>,
    reply: RawReply,
) {
    let routes = unsafe { routes.as_slice() }
        .iter()
        .map(|route| (unsafe { route.begin.to_bytes() }, route.applier));
    loader.request_send(SendRequest {
        batch,
        cargo: [Cargo::Logs, Cargo::Rows][cargo as usize],
        routes: Routes::from_iter(routes),
        reply: reply.with_novelty(),
    });
}

#[exported]
pub extern "C-unwind" fn crustacean_loader_finish(
    loader: &FlowLoader,
    tenure: Tenure,
    reply: RawReply,
) {
    loader.finish(tenure, reply.with_novelty());
}
