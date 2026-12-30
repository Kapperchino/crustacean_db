use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    change::{Change, Kind},
    container::shelf::Shelf,
    database::Row,
    file::{
        decoding::{read_ranges, read_shaky},
        depot::{Block, Shop, Source},
        submission::Place,
    },
    restore::{
        asset::Asset,
        loader::{Consignment, Shipping},
        parsing::{Chunk, Container, Loading, Sample},
        role::{Surroundings, Usage},
    },
    uid::Uid as OfficialId,
};
use crustacean_core::version::Version;
use crustacean_native_backup::{depot::NativeDepot, shelves::NativeShelf, storeroom::Storeroom};
use crustacean_native_database::{
    ciphers::{self, Ring},
    database::NativeDatabase,
};
use crustacean_native_network::station::NativeNetwork;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::sample::Sampling;
use crustacean_wire::{
    interface::{
        proxy::MutationRecord,
        restore::{
            LogMessageVersion, LoggedMutation, RestoreApplierInterface, RestoreControllerInterface,
            RestoreSamplesRequest, RestoreSystemInfo, RestoreVersionedMutationsRequest,
            SampledMutation,
        },
    },
    uid::Uid,
};
use futures::{FutureExt, TryFutureExt};

use crate::{blob_manager::peers::official, insistence::insist, voice::Voice};

use super::{
    errands::{Errand, Errands, novelty},
    mail::Origin,
    settings::RestoreSettings,
    surroundings::{BatchCounters, NativeSurroundings},
};

const SAMPLING: Sampling = Sampling {
    overhead: 100,
    factor: 250,
    least_probability: 0.0,
};

struct Visited {
    container: Container,
    shelf: NativeShelf,
}

struct Acquaintances {
    controller: RestoreControllerInterface,
    appliers: RefCell<BTreeMap<OfficialId, RestoreApplierInterface>>,
}

#[derive(Clone)]
pub struct Peers(Rc<Acquaintances>);

impl Peers {
    pub fn new(controller: RestoreControllerInterface) -> Self {
        Self(Rc::new(Acquaintances {
            controller,
            appliers: RefCell::default(),
        }))
    }

    pub fn meet(&self, system: &RestoreSystemInfo) {
        let mut appliers = self.0.appliers.borrow_mut();
        if appliers.is_empty() {
            let known = system.appliers.iter();
            let known = known.map(|known| (official(known.id), known.interface.clone()));
            appliers.extend(known);
        }
    }

    fn door(&self, applier: OfficialId) -> Option<RestoreApplierInterface> {
        self.0.appliers.borrow().get(&applier).cloned()
    }
}

#[derive(Clone)]
pub struct NativeLoading {
    pub surroundings: NativeSurroundings,
    pub network: NativeNetwork,
    pub storeroom: Storeroom,
    pub shop: Rc<Shop<NativeDepot>>,
    pub peers: Peers,
    pub settings: RestoreSettings,
    visited: Rc<RefCell<Option<Visited>>>,
}

impl NativeLoading {
    pub fn new(
        surroundings: NativeSurroundings,
        network: &NativeNetwork,
        storeroom: &Storeroom,
        peers: Peers,
        settings: RestoreSettings,
    ) -> Self {
        let shop = NativeDepot::open(surroundings.voice.host.clone(), storeroom.clone());
        Self {
            surroundings,
            network: network.clone(),
            storeroom: storeroom.clone(),
            shop: Rc::new(shop),
            peers,
            settings,
            visited: Rc::default(),
        }
    }

    fn shelf(&self) -> Result<NativeShelf, Fault> {
        let visited = self.visited.borrow();
        let visited = visited.as_ref();
        visited
            .map(|visited| visited.shelf.clone())
            .ok_or_else(|| Fault::violated("a loader opens its container first"))
    }
}

fn block_of(asset: &Asset) -> Block {
    Block {
        offset: asset.offset,
        bytes: asset.length,
    }
}

impl Surroundings for NativeLoading {
    type Host = Voice;
    type Database = NativeDatabase;
    type Counters = BatchCounters;

    fn host(&self) -> &Voice {
        self.surroundings.host()
    }

    fn database(&self) -> &NativeDatabase {
        self.surroundings.database()
    }

    fn counters(&self, batch: i32) -> BatchCounters {
        self.surroundings.counters(batch)
    }

    fn usage(&self) -> Option<Usage> {
        self.surroundings.usage()
    }

    fn process_memory(&self) -> i64 {
        self.surroundings.process_memory()
    }

    fn unique_id(&self) -> OfficialId {
        self.surroundings.unique_id()
    }
}

impl Loading for NativeLoading {
    type Opened = <NativeShelf as Shelf>::Contents;

    fn read(&self, asset: &Asset) -> Operation<Chunk<Self::Opened>> {
        let (shelf, block, host) = (self.shelf(), block_of(asset), self.host().clone());
        let name = String::from_utf8_lossy(&asset.name).into_owned();
        async move {
            let opened = shelf?.open(&name).await?;
            Ok(Chunk {
                contents: read_shaky(&host, &opened, block).await?,
                path: Source::name(&opened).into(),
                opened,
            })
        }
        .boxed_local()
    }

    fn read_rows(&self, asset: &Asset) -> Operation<Vec<Row>> {
        let (shelf, block, host) = (self.shelf(), block_of(asset), self.host().clone());
        let name = String::from_utf8_lossy(&asset.name).into_owned();
        let (shop, database) = (self.shop.clone(), self.database().clone());
        async move {
            let opened = shelf?.open(&name).await?;
            read_ranges(&host, &shop.depot, &database, &opened, block).await
        }
        .boxed_local()
    }

    fn unseal(&self, change: &Change) -> Operation<Change> {
        let ring = Ring::new(self.database().clone(), ciphers::Usage::Backup);
        let (header, sealed) = (change.first.clone(), change.second.clone());
        async move {
            let mutation = ring.unsealed(&header, &sealed).await?;
            Ok(Change {
                kind: Kind(mutation.kind),
                first: mutation.first,
                second: mutation.second,
            })
        }
        .boxed_local()
    }

    fn sampled_bytes(&self, key: &Bytes, bytes: i64) -> Option<i64> {
        SAMPLING.weigh(key, bytes).sampled()
    }
}

impl Shipping for NativeLoading {
    type Origin = Origin;

    fn open(&self, container: &Container) -> Result<(), Fault> {
        let mut visited = self.visited.borrow_mut();
        let is_open = visited
            .as_ref()
            .is_some_and(|visited| visited.container.url == container.url);
        if !is_open {
            let place = Place {
                url: container.url.clone(),
                key_file: None,
                proxy: Some(container.proxy.clone()).filter(|proxy| !proxy.is_empty()),
            };
            *visited = Some(Visited {
                container: container.clone(),
                shelf: self.storeroom.shelf(&place)?,
            });
        }
        Ok(())
    }

    fn send_samples(&self, batch: i32, samples: &[Sample]) -> Operation<()> {
        let samples = samples.iter().map(|sample| SampledMutation {
            key: sample.key.clone(),
            size: sample.bytes,
        });
        let (samples, id) = (samples.collect::<Vec<_>>(), Uid::random());
        let door = &self.peers.0.controller.samples;
        let place = self.network.station().place(door);
        insist(self.network.clone(), place, move |reply| {
            RestoreSamplesRequest {
                id,
                batch_index: batch,
                samples: samples.clone(),
                reply,
            }
        })
        .map_ok(drop)
        .boxed_local()
    }

    fn ship(&self, origin: &Origin, consignment: Consignment) -> Operation<()> {
        let Consignment {
            batch,
            index,
            parcels,
        } = consignment;
        let errands = parcels.into_iter().map(|parcel| {
            let changes = parcel.changes.into_iter().map(|dated| LoggedMutation {
                mutation: MutationRecord {
                    kind: dated.change.kind.0,
                    first: dated.change.first,
                    second: dated.change.second,
                },
                version: LogMessageVersion {
                    version: dated.at.version,
                    sub: dated.at.sub,
                },
            });
            let changes: Rc<[LoggedMutation]> = changes.collect();
            let applier = self.peers.door(parcel.applier);
            let applier = applier.ok_or_else(|| Fault::violated("a loader knows every applier"));
            let (asset, is_range_file) = (origin.asset.clone(), origin.is_range_file);
            applier.map(|applier| Errand {
                to: parcel.applier,
                door: applier.send_mutation_vector,
                request: Rc::new(move |reply| RestoreVersionedMutationsRequest {
                    batch_index: batch,
                    asset: asset.clone(),
                    message_index: Version(index),
                    is_range_file,
                    mutations: changes.to_vec(),
                    reply,
                }),
            })
        });
        let network = self.network.clone();
        match errands.collect::<Result<Vec<_>, Fault>>() {
            Err(fault) => std::future::ready(Err(fault)).boxed_local(),
            Ok(errands) => Errands {
                network,
                name: "RestoreSendVersionedMutationsRequest",
                errands,
                answer: novelty,
            }
            .deliver(self.host(), self.settings.requests),
        }
    }
}
