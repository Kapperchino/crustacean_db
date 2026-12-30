use std::{cell::RefCell, collections::BTreeMap, future::ready, ops::Range, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    container::{
        shelf::Shelf,
        spanning::{Blocks, RangeSource, span_of},
    },
    database::Row,
    file::{
        decoding::read_ranges,
        depot::{Block, Shop},
        submission::Place,
    },
    restore::{
        asset::Asset,
        controller::{Appointment, Brief, Ending, Fleet, Inventory, Load, Recruit},
        inventory::{Errand as Search, FileUses, take_inventory},
        loader::Cargo,
        order::RestoreOrder,
        plan::{BackupFile, Contents},
        ranges::RangeVersions,
        role::{Novelty, Surroundings, Title, Usage},
        routes::Routes,
    },
    uid::Uid as OfficialId,
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_native_backup::{
    depot::NativeDepot, shelves::NativeShelf, storeroom::Storeroom, terminal::WallCalendar,
};
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_network::station::{Native, NativeNetwork};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_wire::{
    address::RequestStream,
    domain::Flag,
    interface::restore::{
        ApplierOfRange, KnownApplier, LoadingParameters, RecruitRestoreRoleReply,
        RecruitRestoreRoleRequest, RestoreApplierInterface, RestoreAsset,
        RestoreControllerInterface, RestoreFinishRequest, RestoreLoadFileReply,
        RestoreLoadFileRequest, RestoreLoaderInterface, RestoreRole, RestoreSendMutationsRequest,
        RestoreSystemInfo, RestoreSystemInfoRequest, RestoreUpdateRateReply,
        RestoreUpdateRateRequest, RestoreVersionBatchRequest, RestoreWorkerInterface,
        VersionedRange,
    },
};
use futures::FutureExt;

use crate::{
    blob_manager::peers::{official, wire},
    voice::Voice,
};

use super::{
    errands::{Errand, Errands, novelty},
    settings::RestoreSettings,
    surroundings::{BatchCounters, NativeSurroundings},
};

const VERSIONS_PER_SECOND: i64 = 1_000_000;
const NO_ROW_VERSION: Version = Version(-1);

struct Visited {
    url: Bytes,
    shelf: NativeShelf,
}

struct Company {
    controller: RestoreControllerInterface,
    workers: BTreeMap<OfficialId, RestoreWorkerInterface>,
    loaders: RefCell<BTreeMap<OfficialId, RestoreLoaderInterface>>,
    appliers: RefCell<BTreeMap<OfficialId, RestoreApplierInterface>>,
    visited: RefCell<Option<Visited>>,
    ids: Vec<OfficialId>,
}

#[derive(Clone)]
pub struct NativeFleet {
    surroundings: NativeSurroundings,
    network: NativeNetwork,
    storeroom: Storeroom,
    shop: Rc<Shop<NativeDepot>>,
    settings: RestoreSettings,
    company: Rc<Company>,
}

struct RangeFile {
    shelf: NativeShelf,
    shop: Rc<Shop<NativeDepot>>,
    database: NativeDatabase,
    path: String,
}

impl RangeSource for RangeFile {
    type Host = Native;
    type File = <NativeShelf as Shelf>::Contents;

    fn host(&self) -> &Native {
        self.shelf.host()
    }

    fn open(&self) -> Operation<Self::File> {
        self.shelf.open(&self.path)
    }

    async fn rows(&self, file: &Self::File, extent: Range<i64>) -> Result<Vec<Row>, Fault> {
        let block = Block {
            offset: extent.start,
            bytes: extent.end - extent.start,
        };
        let host = self.shelf.host();
        read_ranges(host, &self.shop.depot, &self.database, file, block).await
    }
}

fn stored_asset(asset: &Asset, order: &RestoreOrder) -> RestoreAsset {
    RestoreAsset {
        id: wire(asset.id),
        begin_version: asset.begin,
        end_version: asset.end,
        range: order.range.clone(),
        file_name: asset.name.clone(),
        file_index: asset.file,
        partition: asset.partition,
        offset: asset.offset,
        length: asset.length,
        added_prefix: order.added.clone(),
        removed_prefix: order.removed.clone(),
        batch_index: asset.batch,
    }
}

fn parameters(load: &Load, order: &RestoreOrder) -> LoadingParameters {
    let (is_range_file, version) = match load.file.contents {
        Contents::Rows => (Flag::On, load.file.version),
        Contents::Log => (Flag::Off, NO_ROW_VERSION),
    };
    LoadingParameters {
        is_range_file,
        url: order.url.clone(),
        proxy: None,
        range_version: Some(version),
        block_size: load.file.block_bytes,
        asset: stored_asset(&load.asset, order),
    }
}

fn doors<I>(
    roles: &RefCell<BTreeMap<OfficialId, I>>,
    door: impl Fn(&I) -> &RequestStream,
) -> Vec<(OfficialId, RequestStream)> {
    let roles = roles.borrow();
    let doors = roles.iter().map(|(id, role)| (*id, door(role).clone()));
    doors.collect()
}

fn missing() -> Fault {
    Fault::violated("a restore's controller knows every role")
}

impl NativeFleet {
    pub fn new(
        surroundings: NativeSurroundings,
        network: &NativeNetwork,
        storeroom: &Storeroom,
        controller: RestoreControllerInterface,
        workers: BTreeMap<OfficialId, RestoreWorkerInterface>,
        settings: RestoreSettings,
    ) -> Self {
        let shop = NativeDepot::open(surroundings.voice.host.clone(), storeroom.clone());
        Self {
            network: network.clone(),
            storeroom: storeroom.clone(),
            shop: Rc::new(shop),
            company: Rc::new(Company {
                controller,
                ids: workers.keys().copied().collect(),
                workers,
                loaders: RefCell::default(),
                appliers: RefCell::default(),
                visited: RefCell::default(),
            }),
            surroundings,
            settings,
        }
    }

    fn shelf(&self, order: &RestoreOrder) -> Result<NativeShelf, Fault> {
        let mut visited = self.company.visited.borrow_mut();
        let known = visited.as_ref().filter(|visited| visited.url == order.url);
        match known {
            Some(visited) => Ok(visited.shelf.clone()),
            None => {
                let proxy = order.proxy.clone();
                self.host().report(
                    Event::info(c"FastRestoreControllerInitBackupContainer")
                        .unnamed()
                        .detail(c"URL", &order.url)
                        .detail(c"Proxy", &proxy.clone().unwrap_or_default()),
                );
                let place = Place {
                    url: order.url.clone(),
                    key_file: None,
                    proxy,
                };
                let shelf = self.storeroom.shelf(&place)?;
                *visited = Some(Visited {
                    url: order.url.clone(),
                    shelf: shelf.clone(),
                });
                Ok(shelf)
            }
        }
    }

    fn announced(
        &self,
        doors: Vec<(OfficialId, RequestStream)>,
        batch_index: i32,
    ) -> Errands<RestoreVersionBatchRequest, Novelty> {
        let errands = doors.into_iter().map(|(to, door)| Errand {
            to,
            door,
            request: Rc::new(move |reply| RestoreVersionBatchRequest { batch_index, reply }),
        });
        Errands {
            network: self.network.clone(),
            name: "RestoreVersionBatchRequest",
            errands: errands.collect(),
            answer: novelty,
        }
    }
}

impl Surroundings for NativeFleet {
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

fn hired(reply: &RecruitRestoreRoleReply) -> RecruitRestoreRoleReply {
    reply.clone()
}

fn is_reloaded(reply: &RestoreLoadFileReply) -> Novelty {
    match reply.is_duplicated {
        Flag::On => Novelty::Repeated,
        Flag::Off => Novelty::New,
    }
}

fn remaining(reply: &RestoreUpdateRateReply) -> f64 {
    reply.remaining_megabytes
}

impl Fleet for NativeFleet {
    type Order = Rc<RestoreOrder>;

    fn workers(&self) -> &[OfficialId] {
        &self.company.ids
    }

    fn recruit(&self, appointments: Vec<Appointment>) -> Operation<Vec<Recruit>> {
        let errands = appointments.into_iter().map(|appointment| {
            let Appointment {
                worker,
                title,
                position,
            } = appointment;
            let role = match title {
                Title::Loader => RestoreRole::Loader,
                Title::Applier | Title::Controller => RestoreRole::Applier,
            };
            let controller = self.company.controller.clone();
            let door = self.company.workers.get(&worker).ok_or_else(missing)?;
            Ok(Errand {
                to: worker,
                door: door.recruit_role.clone(),
                request: Rc::new(move |reply| RecruitRestoreRoleRequest {
                    controller: controller.clone(),
                    role,
                    node_index: position,
                    reply,
                }),
            })
        });
        let (network, company) = (self.network.clone(), self.company.clone());
        let asked = errands.collect::<Result<Vec<_>, Fault>>().map(|errands| {
            Errands {
                network,
                name: "RestoreRecruitRoleRequest",
                errands,
                answer: hired,
            }
            .answers(self.host(), self.settings.requests)
        });
        async move {
            let hired = asked?.await?.into_iter();
            let recruits = hired.map(|reply| match (reply.loader, reply.applier) {
                (Some(loader), _) => {
                    let id = official(loader.node.id);
                    company.loaders.borrow_mut().insert(id, loader);
                    Ok(Recruit {
                        title: Title::Loader,
                        id,
                    })
                }
                (None, Some(applier)) => {
                    let id = official(applier.node.id);
                    company.appliers.borrow_mut().insert(id, applier);
                    Ok(Recruit {
                        title: Title::Applier,
                        id,
                    })
                }
                (None, None) => Err(missing()),
            });
            recruits.collect()
        }
        .boxed_local()
    }

    fn read_order(&self, stored: &Bytes) -> Result<Self::Order, Fault> {
        RestoreOrder::try_from(stored).map(Rc::new)
    }

    fn describe(&self, order: &Self::Order) -> String {
        order.describe()
    }

    fn brief(&self, order: &Self::Order) -> Result<Brief, Fault> {
        order.brief()
    }

    fn take_inventory(&self, order: &Self::Order) -> Operation<Inventory> {
        let (fleet, order) = (self.clone(), order.clone());
        async move {
            let shelf = fleet.shelf(&order)?;
            let calendar = WallCalendar {
                versions_per_second: VERSIONS_PER_SECOND,
            };
            let search = Search {
                target: order.target,
                uses: FileUses {
                    range_files: fleet.settings.range_files,
                    log_files: fleet.settings.log_files,
                },
            };
            take_inventory(&shelf, fleet.database(), &calendar, search).await
        }
        .boxed_local()
    }

    fn rows_range(&self, order: &Self::Order, file: &BackupFile) -> Operation<KeyRange> {
        let blocks = Blocks {
            file_bytes: file.bytes,
            block_bytes: file.block_bytes,
        };
        let source = self.shelf(order).map(|shelf| RangeFile {
            shelf,
            shop: self.shop.clone(),
            database: self.database().clone(),
            path: file.name.clone(),
        });
        async move { span_of(&source?, blocks).await }.boxed_local()
    }

    fn share_ranges(&self, ranges: &RangeVersions) -> Operation<()> {
        let appliers = self.company.appliers.borrow();
        let appliers = appliers.iter().map(|(id, applier)| KnownApplier {
            id: wire(*id),
            interface: applier.clone(),
        });
        let information = RestoreSystemInfo {
            appliers: appliers.collect(),
        };
        let ranges = ranges.entries();
        let ranges = ranges.map(|(range, version)| VersionedRange { range, version });
        let ranges: Rc<[VersionedRange]> = ranges.collect();
        let doors = doors(&self.company.loaders, |loader| &loader.update_system_info);
        let errands = doors.into_iter().map(|(to, door)| {
            let (information, ranges) = (information.clone(), ranges.clone());
            Errand {
                to,
                door,
                request: Rc::new(move |reply| RestoreSystemInfoRequest {
                    information: information.clone(),
                    range_versions: ranges.to_vec(),
                    reply,
                }),
            }
        });
        Errands {
            network: self.network.clone(),
            name: "RestoreSysInfoRequest",
            errands: errands.collect(),
            answer: novelty,
        }
        .deliver(self.host(), self.settings.requests)
    }

    fn prepare(&self, title: Title, batch: i32) -> Operation<()> {
        let doors = match title {
            Title::Loader => doors(&self.company.loaders, |role| &role.begin_version_batch),
            Title::Applier | Title::Controller => {
                doors(&self.company.appliers, |role| &role.begin_version_batch)
            }
        };
        self.announced(doors, batch)
            .deliver(self.host(), self.settings.requests)
    }

    fn load(&self, order: &Self::Order, batch: i32, loads: &[Load]) -> Operation<Vec<Novelty>> {
        let loaders = self.company.loaders.borrow();
        let errands = loads.iter().map(|load| {
            let door = loaders.get(&load.loader).ok_or_else(missing)?;
            let parameters = parameters(load, order);
            Ok(Errand {
                to: load.loader,
                door: door.load_file.clone(),
                request: Rc::new(move |reply| RestoreLoadFileRequest {
                    batch_index: batch,
                    parameters: parameters.clone(),
                    reply,
                }),
            })
        });
        match errands.collect::<Result<Vec<_>, Fault>>() {
            Err(fault) => ready(Err(fault)).boxed_local(),
            Ok(errands) => Errands {
                network: self.network.clone(),
                name: "RestoreLoadFileRequest",
                errands,
                answer: is_reloaded,
            }
            .answers(self.host(), self.settings.requests),
        }
    }

    fn send(&self, batch: i32, cargo: Cargo, routes: &Routes) -> Operation<()> {
        let routes = routes.bounds().map(|(begin, applier)| ApplierOfRange {
            begin: begin.clone(),
            applier: wire(*applier),
        });
        let routes: Rc<[ApplierOfRange]> = routes.collect();
        let use_range_file = match cargo {
            Cargo::Rows => Flag::On,
            Cargo::Logs => Flag::Off,
        };
        let doors = doors(&self.company.loaders, |loader| &loader.send_mutations);
        let errands = doors.into_iter().map(|(to, door)| {
            let routes = routes.clone();
            Errand {
                to,
                door,
                request: Rc::new(move |reply| RestoreSendMutationsRequest {
                    batch_index: batch,
                    appliers: routes.to_vec(),
                    use_range_file,
                    reply,
                }),
            }
        });
        Errands {
            network: self.network.clone(),
            name: "RestoreSendMutationsToAppliersRequest",
            errands: errands.collect(),
            answer: novelty,
        }
        .deliver(self.host(), self.settings.requests)
    }

    fn apply(&self, batch: i32) -> Operation<Vec<Novelty>> {
        let doors = doors(&self.company.appliers, |applier| &applier.apply_to_database);
        self.announced(doors, batch)
            .answers(self.host(), self.settings.requests)
    }

    fn adjust_rates(&self, batch: i32, megabytes: &[f64]) -> Operation<Vec<f64>> {
        let doors = doors(&self.company.appliers, |applier| &applier.update_rate);
        let errands = doors.into_iter().zip(megabytes);
        let errands = errands.map(|((to, door), megabytes)| {
            let write_megabytes = *megabytes;
            Errand {
                to,
                door,
                request: Rc::new(move |reply| RestoreUpdateRateRequest {
                    batch_index: batch,
                    write_megabytes,
                    reply,
                }),
            }
        });
        Errands {
            network: self.network.clone(),
            name: "RestoreUpdateRateRequest",
            errands: errands.collect(),
            answer: remaining,
        }
        .answers(self.host(), self.settings.requests)
    }

    fn conclude(&self, batch: i32) -> Operation<()> {
        let doors = doors(&self.company.loaders, |loader| &loader.finish_version_batch);
        self.announced(doors, batch)
            .deliver(self.host(), self.settings.requests)
    }

    fn finish(&self, title: Title, ending: Ending) -> Operation<()> {
        let doors = match title {
            Title::Loader => doors(&self.company.loaders, |role| &role.finish_restore),
            Title::Applier | Title::Controller => {
                doors(&self.company.appliers, |role| &role.finish_restore)
            }
        };
        let terminate = match ending {
            Ending::Terminating => Flag::On,
            Ending::Continuing => Flag::Off,
        };
        let errands = doors.into_iter().map(|(to, door)| Errand {
            to,
            door,
            request: Rc::new(move |reply| RestoreFinishRequest { terminate, reply }),
        });
        Errands {
            network: self.network.clone(),
            name: "RestoreFinishRequest",
            errands: errands.collect(),
            answer: novelty,
        }
        .deliver(self.host(), self.settings.requests)
    }
}
