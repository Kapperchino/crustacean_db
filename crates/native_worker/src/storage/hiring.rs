use std::{cell::RefCell, rc::Rc};

use crustacean_backup::database::{Database, Dialect};
use crustacean_core::{error::ErrorCode, tag::Tag};
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_files::disk::Disk;
use crustacean_native_network::service::Asked;
use crustacean_native_redwood::store::{Pantry, Sizes};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    promise::{Promise, Promised},
};
use crustacean_storage::ring;
use crustacean_storage_server::{
    meters::Scales,
    sample::Sampling,
    startup::{run_known_server, run_new_server},
};
use crustacean_wire::{
    interface::{
        recruitment::InitializeStorageRequest,
        settings::{EncryptionKind, StoreKind, StoreType},
    },
    uid::Uid,
};
use crustacean_worker::{
    disk_store::{Component, DiskStore},
    engine::Engine as Kind,
    role::{Beginning, Role, Trait},
};
use futures::{FutureExt, future::ready};

use crate::{
    doors::Doors,
    employment::Post,
    log::{
        engine::{Engine, Memory as MemoryEngine, Redwood},
        hiring::kind_of,
        standing::Standing,
    },
    suitability::StorageTrial,
    voice::Voice,
};

use super::{
    desks::{Desks, Opened},
    fetching::NoFetch,
    gauges::Gauges,
    ledger::Ledger,
    life::{Home, Newcomer, Returner},
    memory::Memory,
    offering::offer_again,
    server::Server,
    state::{Purse, State},
    territory::Reeve,
    vault::Vault,
};

const PAGE_CACHE: i64 = 2 << 30;
const MEMORY_LIMIT: i64 = 1 << 30;
const FETCH_BYTES: i64 = 2_500_000;
const MOST_SAMPLE_CLEARS: usize = 1_000_000_000;
const FILES: ring::Tuning = ring::Tuning {
    extension: 10 << 20,
    shrinkage: 100 << 20,
    longest_truncate: 2 << 30,
    hard_limit: 3_000_000_000,
    removal_step: 500_000_000,
    removal_interval: 1.0,
    alarming_size: None,
};
const SAMPLING: Sampling = Sampling {
    overhead: 100,
    factor: 250,
    least_probability: 0.0,
};
const SCALES: Scales = Scales {
    seconds: 120.0,
    per_kilosecond: 1000.0 / 120.0,
    written: 480_000,
    operations: 12_000,
    read: 100_000,
    reads: 12_000,
};
const REMEDY: &str = "configure ssd-redwood-1";

pub struct NativeStorage {
    doors: Doors,
    disk: Disk,
    pantry: Pantry,
    trial: StorageTrial,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Objection {
    Engine,
    Encryption,
    Testing,
    Joining,
}

impl Objection {
    fn reason(self) -> &'static str {
        match self {
            Self::Engine => "this program keeps data in the engine ssd-redwood-1 only",
            Self::Encryption => "this program cannot encrypt data at rest",
            Self::Testing => "this program cannot test another storage server",
            Self::Joining => "this program cannot join a database that already has data",
        }
    }

    fn remedy(self) -> &'static str {
        match self {
            Self::Engine => REMEDY,
            Self::Encryption => "configure encryption_at_rest_mode=disabled",
            Self::Testing => "configure tss_count=0",
            Self::Joining => "run a storage process of another program",
        }
    }
}

fn objection(trial: StorageTrial, request: &InitializeStorageRequest) -> Option<Objection> {
    let kind = kind_of(request.store_type.kind);
    let is_encrypted = request.encryption.kind != EncryptionKind::Disabled;
    match (kind.is_some_and(|kind| trial.plays(kind)), is_encrypted) {
        (false, _) => Some(Objection::Engine),
        (true, true) => Some(Objection::Encryption),
        (true, false) if request.tested_server.is_some() => Some(Objection::Testing),
        (true, false) if request.seed_tag == Tag::INVALID => Some(Objection::Joining),
        (true, false) => None,
    }
}

fn go_elsewhere(seed: Tag) -> ErrorCode {
    match seed {
        Tag::INVALID => ErrorCode::RECRUITMENT_FAILED,
        _ => ErrorCode::NO_MORE_SERVERS,
    }
}

struct Store {
    kind: Kind,
    id: Uid,
    engine: Rc<dyn Engine>,
}

impl NativeStorage {
    pub fn new(doors: &Doors, disk: Disk) -> Rc<Self> {
        Rc::new(Self {
            doors: doors.clone(),
            disk,
            pantry: Pantry::for_the_process(PAGE_CACHE),
            trial: doors.0.company.storage,
        })
    }

    pub fn keeps(trial: StorageTrial, store: &DiskStore) -> bool {
        store.component == Component::Storage && trial.plays(store.engine)
    }

    pub fn recruit(self: &Rc<Self>, asked: Asked<InitializeStorageRequest>) {
        let kind = kind_of(asked.request.store_type.kind);
        match (objection(self.trial, &asked.request), kind) {
            (None, Some(kind)) => self.employ(kind, asked),
            (objection, kind) => {
                let objection = objection.unwrap_or(Objection::Engine);
                self.refuse(objection, kind.map_or("unknown", Kind::name));
                match objection {
                    Objection::Engine | Objection::Encryption => {
                        self.doors.0.storage.set(Standing::Withdrawn);
                    }
                    Objection::Testing | Objection::Joining => {}
                }
                asked
                    .caller
                    .answer(Err(go_elsewhere(asked.request.seed_tag)));
            }
        }
    }

    fn refuse(&self, objection: Objection, engine: &'static str) {
        let refused = Event::new(Severity::Error, c"RecruitmentRefused")
            .unnamed()
            .detail(c"Role", Role::StorageServer.name())
            .detail(c"StorageEngine", engine)
            .detail(c"Reason", objection.reason())
            .detail(c"Remedy", objection.remedy());
        self.doors.0.host().report(refused);
        eprintln!(
            "ERROR: this process was asked to store data in the engine {engine}: {}. Remedy: {}.",
            objection.reason(),
            objection.remedy()
        );
    }

    fn employ(self: &Rc<Self>, kind: Kind, asked: Asked<InitializeStorageRequest>) {
        let Asked { request, caller } = asked;
        let id = request.interface;
        let store = self.open(kind, id, &Component::Storage.file(kind, id));
        let post = Post {
            role: Role::StorageServer,
            id,
        };
        let traits = [(c"StorageEngine", kind.name().to_owned())];
        let traits = traits.map(|(name, value)| Trait {
            name: name.to_owned(),
            value: value.into(),
        });
        post.begin_with(&self.doors.0, traits.into());
        let life = match self.settle_in(&store) {
            Ok(home) => {
                let versions = &home.server.state.versions;
                versions.initial.set(request.initial_cluster_version);
                home.show(&post);
                let newcomer = Newcomer {
                    home,
                    seed: request.seed_tag,
                    recruiter: RefCell::new(Some(caller)),
                };
                run_new_server(newcomer).boxed_local()
            }
            Err(fault) => {
                caller.answer(Err(ErrorCode::RECRUITMENT_FAILED));
                ready(Err(fault)).boxed_local()
            }
        };
        let kept = keep(self.clone(), store, life);
        post.employ(&self.doors.0, kept.boxed_local());
    }

    pub async fn restore(self: &Rc<Self>, stores: Vec<DiskStore>) -> Result<(), Fault> {
        let recoveries: Vec<Promised<()>> =
            stores.into_iter().map(|store| self.reopen(store)).collect();
        for recovered in recoveries {
            recovered.await?;
        }
        if self.trial != StorageTrial::Refused {
            let household = self.doors.0.clone();
            household.crew.add(offer_again(household.clone()));
        }
        Ok(())
    }

    fn reopen(self: &Rc<Self>, found: DiskStore) -> Promised<()> {
        let store = self.open(found.engine, found.id, &found.file);
        let post = Post {
            role: Role::StorageServer,
            id: store.id,
        };
        let household = &self.doors.0;
        household.begin(Beginning {
            role: post.role,
            id: post.id,
            worker: household.worker.get().copied().unwrap_or_default(),
            origination: "Restored".to_owned(),
            traits: vec![Trait {
                name: c"StorageEngine".to_owned(),
                value: store.kind.name().into(),
            }],
        });
        let recovered = Promise::default();
        let promised = recovered.promised();
        let life = self.revive(&store, &post, recovered);
        let kept = keep(self.clone(), store, life);
        post.employ(household, kept.boxed_local());
        promised
    }

    fn revive(&self, store: &Store, post: &Post, recovered: Promise<()>) -> Operation<()> {
        let revived = self.settle_in(store).map(|home| {
            home.show(post);
            let outcast = match store.kind {
                Kind::Memory => Some(home.database.begin(Dialect::ReadsItsWrites)),
                _ => None,
            };
            let returner = Returner {
                home,
                recovered,
                facts: Rc::default(),
                announced: RefCell::new(Eventual::ready(())),
                outcast,
            };
            run_known_server(returner).boxed_local()
        });
        revived.unwrap_or_else(|fault| ready(Err(fault)).boxed_local())
    }

    fn open(&self, kind: Kind, id: Uid, file: &str) -> Store {
        let path = format!("{}/{file}", self.doors.0.folder.path());
        let engine: Rc<dyn Engine> = match kind {
            Kind::Memory => Rc::new(MemoryEngine::open(
                self.disk.clone(),
                path,
                FILES,
                MEMORY_LIMIT,
            )),
            _ => Rc::new(Redwood::open(
                self.disk.clone(),
                path,
                self.pantry,
                Sizes::USUAL,
            )),
        };
        Store { kind, id, engine }
    }

    fn settle_in(&self, store: &Store) -> Result<Rc<Home>, Fault> {
        let household = self.doors.0.clone();
        let voice = Voice {
            host: household.host().clone(),
            id: store.id,
        };
        let engine = store.engine.clone();
        let measured = engine.clone();
        let Opened { interface, desks } =
            Desks::open(&self.doors, store.id, move || measured.bytes());
        let ledger = Rc::new(Ledger::new(voice.clone(), store.id));
        let gauges = Rc::new(Gauges::new(SCALES, SAMPLING, MOST_SAMPLE_CLEARS));
        let memory = Memory::new(drawn, ledger.clone());
        let vault = Vault::new(voice, memory, gauges, ledger, engine);
        let state = State::new(vault, Purse::new(FETCH_BYTES))?;
        let reeve = Reeve {
            state,
            fetcher: Rc::new(NoFetch),
        };
        let database = NativeDatabase::open(&household.network, household.cluster_file.clone())?;
        Ok(Rc::new(Home {
            server: Server::new(store.id, reeve),
            interface: RefCell::new(interface),
            desks,
            database,
            kind: store.kind,
            store_type: StoreType {
                kind: named(store.kind),
            },
            instance: Uid::random().first as i64,
            household,
        }))
    }
}

fn drawn() -> u32 {
    Uid::random().first as u32
}

fn named(kind: Kind) -> StoreKind {
    match kind {
        Kind::Memory => StoreKind::Memory,
        _ => StoreKind::SsdRedwoodV1,
    }
}

async fn keep(storage: Rc<NativeStorage>, store: Store, life: Operation<()>) -> Result<(), Fault> {
    let post = Post {
        role: Role::StorageServer,
        id: store.id,
    };
    let mut outcome = life.await;
    while let Err(Fault {
        code: ErrorCode::PLEASE_REBOOT,
        ..
    }) = outcome
    {
        let voice = Voice {
            host: storage.doors.0.host().clone(),
            id: store.id,
        };
        voice.report(
            Event::info(c"StorageServerRequestedReboot")
                .detail(c"RebootStorageEngine", 0_i64)
                .detail(c"Reason", "please_reboot"),
        );
        outcome = storage.revive(&store, &post, Promise::default()).await;
    }
    outcome
}
