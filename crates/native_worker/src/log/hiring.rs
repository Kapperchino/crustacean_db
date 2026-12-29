use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::error::ErrorCode;
use crustacean_log::{
    generation::SpillType,
    office::{Beginning as Start, hold_office},
    shared::{Shared, Tracing, Tuning, Versioning},
};
use crustacean_native_files::disk::Disk;
use crustacean_native_network::service::Asked;
use crustacean_native_redwood::store::{Pantry, Sizes};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    promise::{Promise, Promised},
    trigger::Watched,
};
use crustacean_storage::ring;
use crustacean_wire::{
    interface::{
        recruitment::InitializeTLogRequest,
        settings::{SpillKind, StoreKind},
    },
    uid::Uid,
};
use crustacean_worker::{
    disk_store::{Component, DiskStore, log_queue},
    engine::Engine as Kind,
    log_options::{LogOptions, LogVersion},
    role::{Beginning, Role, Trait},
};
use futures::{
    FutureExt,
    future::{Either, select},
};

use crate::{doors::Doors, employment::Post, suitability::LogTrial, voice::Voice};

use super::{
    cellar::Cellar,
    deadline::Condition,
    engine::{Engine, Memory, Redwood, queue},
    era::House,
    office::{Bureau, Office, Requests},
    standing::{Standing, offer_again},
    workshop::Workshop,
};

const PAGE_CACHE: i64 = 2 << 30;
const MEMORY_LIMIT: i64 = 1 << 30;
const FILES: ring::Tuning = ring::Tuning {
    extension: 10 << 20,
    shrinkage: 100 << 20,
    longest_truncate: 2 << 30,
    hard_limit: HARD_LIMIT,
    removal_step: 500_000_000,
    removal_interval: 1.0,
    alarming_size: None,
};
const HARD_LIMIT: i64 = 3_000_000_000;
const LARGEST_MESSAGE: i64 = 120_009;
const BLOCK_BYTES: i64 = 10_000_000;
const TUNING: Tuning = Tuning {
    entry_bytes: 17,
    block_bytes: BLOCK_BYTES,
    block_overhead_factor: BLOCK_BYTES as f64 / (BLOCK_BYTES - LARGEST_MESSAGE) as f64,
    largest_message: LARGEST_MESSAGE,
    reference_batch_bytes: 16 << 10,
    reply_bytes: 150_000,
    longest_creation: 10.0,
    pop_batch: 1000,
    traced_pop_lag: 250_000_000,
    peeked_batches: 100,
    peek_memory: 2_000_000_000,
    router_reads: 5,
    peek_window: 32,
    logged_peeks: 5,
    peek_delay: 0.0005,
    empty_peek_interval: 0.005,
    blocking_peek_timeout: 0.4,
    session_expiry: 600.0,
    session_logging_delay: 5.0,
    hard_limit: HARD_LIMIT,
    longest_backlog: 15_000_000,
    spill_threshold: 1_500_000_000,
    spill_bytes: 20_000_000,
    versions_in_flight: 100_000_000,
    cached_versions: 10_000_000,
    recovery_memory: 2_800_000_000,
    erratic_recovery_memory: 1e6,
    spill_interval: 0.5,
    erratic_spill_interval: 30.0,
    longest_pull: 120.0,
    longest_pop_pause: 300.0,
    pop_tracing: Tracing::Off,
    versioning: Versioning::Scalar,
};
const SWITCH: &str = "configure log_engine=ssd-redwood-1";
const WARNING: &str = "a later `configure ssd' sets the log engine back to ssd-2";

#[derive(Clone, Copy, PartialEq)]
struct Trade {
    options: LogOptions,
    kind: Kind,
}

struct Establishment {
    trade: Trade,
    id: Uid,
    requests: Rc<Requests>,
    ended: Promised<()>,
}

pub struct NativeLogs {
    doors: Doors,
    disk: Disk,
    pantry: Pantry,
    trial: LogTrial,
    active: Rc<Watched<Uid>>,
    establishments: RefCell<Vec<Establishment>>,
}

pub fn kind_of(store: StoreKind) -> Option<Kind> {
    match store {
        StoreKind::SsdBtreeV1 => Some(Kind::BTreeV1),
        StoreKind::Memory => Some(Kind::Memory),
        StoreKind::SsdBtreeV2 => Some(Kind::BTreeV2),
        StoreKind::SsdRedwoodV1 => Some(Kind::Redwood),
        StoreKind::MemoryRadixTree => Some(Kind::RadixTree),
        StoreKind::SsdRocksDbV1 => Some(Kind::RocksDb),
        StoreKind::SsdShardedRocksDb => Some(Kind::ShardedRocksDb),
        StoreKind::Absent | StoreKind::Undecided => None,
    }
}

impl NativeLogs {
    pub fn new(doors: &Doors, disk: Disk) -> Rc<Self> {
        Rc::new(Self {
            doors: doors.clone(),
            disk,
            pantry: Pantry::for_the_process(PAGE_CACHE),
            trial: doors.0.company.logs,
            active: Rc::new(Watched::new(Uid::default())),
            establishments: RefCell::default(),
        })
    }

    pub fn plays(&self, kind: Kind) -> bool {
        match (kind, self.trial) {
            (Kind::Redwood, LogTrial::Redwood | LogTrial::MemoryToo)
            | (Kind::Memory, LogTrial::MemoryToo) => true,
            _ => false,
        }
    }

    pub fn recruit(self: &Rc<Self>, asked: Asked<InitializeTLogRequest>) {
        let kind = kind_of(asked.request.store_type.kind);
        let version = LogVersion::try_from(asked.request.log_version.format as u32);
        let playable = kind.filter(|kind| self.plays(*kind));
        match (playable, version) {
            (Some(kind), Ok(version)) => {
                let spill = match asked.request.spill_type.kind {
                    SpillKind::Value => SpillType::Value,
                    SpillKind::Unset | SpillKind::Reference => SpillType::Reference,
                };
                let options = LogOptions {
                    version,
                    spill: Some(spill),
                };
                self.employ(Trade { options, kind }, asked);
            }
            _ => {
                let engine = kind.map_or("unknown", Kind::name);
                let refused = Event::new(Severity::Error, c"RecruitmentRefused")
                    .unnamed()
                    .detail(c"Role", Role::TransactionLog.name())
                    .detail(c"LogEngine", engine)
                    .detail(
                        c"Reason",
                        "this program keeps logs in the engine ssd-redwood-1 only",
                    )
                    .detail(c"Remedy", SWITCH)
                    .detail(c"Warning", WARNING);
                let household = &self.doors.0;
                household.host().report(refused);
                if household.logs.get() == Standing::Offered {
                    eprintln!(
                        "ERROR: this process was asked to keep a transaction log in the engine \
                         {engine}, it can only use ssd-redwood-1. It takes no log until you run \
                         `{SWITCH}'; {WARNING}."
                    );
                }
                household.logs.set(Standing::Withdrawn);
                asked.caller.answer(Err(ErrorCode::RECRUITMENT_FAILED));
            }
        }
    }

    fn employ(self: &Rc<Self>, trade: Trade, asked: Asked<InitializeTLogRequest>) {
        self.establishments
            .borrow_mut()
            .retain(|place| place.ended.outcome().is_none());
        let found = |places: &Vec<Establishment>| {
            let place = places.iter().rfind(|place| place.trade == trade)?;
            Some((place.id, place.requests.clone()))
        };
        let known = found(&self.establishments.borrow());
        let (id, requests) = known.unwrap_or_else(|| {
            let id = Uid::random();
            let master = asked.request.recruitment.abbreviated();
            let traits = [
                (c"ForMaster", master),
                (c"StorageEngine", trade.kind.name().to_owned()),
            ];
            let traits = traits.map(|(name, value)| Trait {
                name: name.to_owned(),
                value: value.into(),
            });
            let store = Component::Log(trade.options).file(trade.kind, id);
            let queue = log_queue(trade.options, id);
            let opening = Opening {
                trade,
                id,
                store,
                queue,
                start: Start::Fresh,
                traits: traits.into(),
            };
            let place = self.establish(opening);
            (id, place.requests)
        });
        requests.push(asked);
        self.active.set(id);
    }

    pub async fn restore(self: &Rc<Self>, stores: Vec<DiskStore>) -> Result<(), Fault> {
        let mut recoveries = Vec::new();
        for store in stores {
            let options = match store.component {
                Component::Log(options) if self.plays(store.engine) => Ok(options),
                _ => {
                    let foreign = Event::error(c"DataFolderHoldsStores")
                        .unnamed()
                        .detail(c"DataFolder", self.doors.0.folder.path())
                        .detail(c"First", store.file.clone());
                    self.doors.0.host().report(foreign);
                    Err(Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION))
                }
            }?;
            let trade = Trade {
                options,
                kind: store.engine,
            };
            let traits = vec![Trait {
                name: c"StorageEngine".to_owned(),
                value: store.engine.name().into(),
            }];
            let place = self.establish(Opening {
                trade,
                id: store.id,
                queue: store.log_queue(),
                store: store.file,
                start: Start::Restored,
                traits,
            });
            self.active.set(store.id);
            recoveries.push(place.recovered);
        }
        for recovered in recoveries {
            recovered.await?;
        }
        if self.trial != LogTrial::Refused {
            let household = self.doors.0.clone();
            household.crew.add(offer_again(household.clone()));
        }
        Ok(())
    }

    fn establish(self: &Rc<Self>, opening: Opening) -> Place {
        let Opening {
            trade,
            id,
            store,
            queue: stem,
            start,
            traits,
        } = opening;
        let household = self.doors.0.clone();
        let post = Post {
            role: Role::SharedTransactionLog,
            id,
        };
        household.begin(Beginning {
            role: post.role,
            id,
            worker: household.worker.get().copied().unwrap_or_default(),
            origination: match start {
                Start::Fresh => "Recruited".to_owned(),
                Start::Restored => "Restored".to_owned(),
            },
            traits,
        });
        let voice = Voice {
            host: household.host().clone(),
            id,
        };
        let within_folder = |name: String| format!("{}/{name}", household.folder.path());
        let engine: Rc<dyn Engine> = match trade.kind {
            Kind::Memory => Rc::new(Memory::open(
                self.disk.clone(),
                within_folder(store),
                FILES,
                MEMORY_LIMIT,
            )),
            _ => Rc::new(Redwood::open(
                self.disk.clone(),
                within_folder(store),
                self.pantry,
                Sizes::USUAL,
            )),
        };
        let pages = trade.options.checksum();
        let queue = queue(&self.disk, within_folder(stem), pages, FILES);
        let crew = Rc::new(Crew::default());
        let condition = Rc::new(Watched::new(Condition::Sound));
        let workshop = Workshop {
            host: voice.clone(),
            queue: queue.clone(),
            crew: crew.clone(),
            condition: condition.clone(),
        };
        let shared = Shared::new(
            voice.clone(),
            Tuning {
                spill_threshold: household.tuning.spill_threshold,
                spill_bytes: household.tuning.spill_bytes,
                ..TUNING
            },
            engine_as_storage(&engine),
            queue.clone(),
            Rc::new(workshop),
        );
        let house = Rc::new(House {
            household: household.clone(),
            id,
            instance: Uid::random().first as i64,
            shared: Rc::new(shared),
            engine: engine.clone(),
            queue: queue.clone(),
            crew,
            condition,
            encryption: Cell::new(None),
            eras: RefCell::default(),
        });
        let recovered = Promise::default();
        let requests = Rc::new(Requests::default());
        let office = Rc::new(Office {
            house,
            doors: self.doors.clone(),
            cellar: Rc::new(Cellar { engine, queue }),
            requests: requests.clone(),
            active: self.active.clone(),
            beginning: start,
            recovered: recovered.clone(),
            closed: Promise::default(),
            change: RefCell::new(Promised::settled(Ok(()))),
            hires: RefCell::default(),
        });
        let ended = Promise::default();
        let over = ended.promised();
        post.employ(&household, keep(office, voice, ended).boxed_local());
        self.establishments.borrow_mut().push(Establishment {
            trade,
            id,
            requests: requests.clone(),
            ended: over,
        });
        Place {
            requests,
            recovered: recovered.promised(),
        }
    }
}

struct Opening {
    trade: Trade,
    id: Uid,
    store: String,
    queue: String,
    start: Start,
    traits: Vec<Trait>,
}

struct Place {
    requests: Rc<Requests>,
    recovered: Promised<()>,
}

fn engine_as_storage(engine: &Rc<dyn Engine>) -> Rc<dyn crustacean_log::storage::Storage> {
    engine.clone()
}

async fn keep(office: Rc<Office>, voice: Voice, ended: Promise<()>) -> Result<(), Fault> {
    let failure = office.cellar.failure();
    let abandoned = Bureau::new(&office);
    let working = hold_office(Bureau::new(&office)).boxed_local();
    match select(working, failure).await {
        Either::Left((outcome, _)) => {
            ended.settle(Ok(()));
            office.requests.refuse();
            office.closed.promised().await?;
            outcome
        }
        Either::Right((failed, working)) => {
            let fault = failed.err().unwrap_or(Fault::INTERNAL);
            let terminating = Event::error(c"WorkerTerminatingByIOError").because(fault);
            voice.report(terminating);
            drop(working);
            abandoned.abandon(fault);
            ended.settle(Ok(()));
            match fault.code {
                ErrorCode::FILE_NOT_FOUND => Ok(()),
                _ => Err(fault),
            }
        }
    }
}
