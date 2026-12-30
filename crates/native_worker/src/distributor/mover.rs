use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    chained::ChainedMap, error::ErrorCode, key::KeyRange, tuple, version::Version,
};
use crustacean_management::maintenance::set_distribution;
use crustacean_native_database::{database::NativeDatabase, office::NativeOffice};
use crustacean_native_network::station::NativeNetwork;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
    permits::{Permit, Permits},
    priority::Priority,
    promise::{Promise, Promised},
};
use crustacean_shard_movement::{
    distribution_switch::Distribution,
    identity::{Id, describe},
    mover::{MoveRules, Mover, Readiness, Stage},
    records::{Checkpoint, MoveRecord, Phase, Retired},
    region_map::Boundary,
    reports::spell_ranges,
};
use crustacean_wire::{
    greeting::ProtocolVersion,
    identity::Identified,
    interface::{
        checkpoint::{CheckpointFormat, CheckpointMetadata, CheckpointState, DataMoveMetadata},
        management::StorageMetadata,
        settings::{StoreKind, StoreType},
    },
    packet::{decode, encode},
    uid::Uid,
    value::Member,
};
use futures::{FutureExt, TryFutureExt};

use super::{
    database::MoveDatabase,
    settings::Settings,
    store::{Store, id, uid},
};
use crate::voice::Voice;

const STAGES: usize = 3;
const VERSION: usize = 8;
const SERVER_METADATA: &[u8] = b"\xff/serverMetadata/";
const SECURITY_MODE: i32 = 2;

pub type Twins = Rc<RefCell<BTreeMap<Id, Store>>>;

pub struct Depot {
    voice: Voice,
    network: NativeNetwork,
    database: MoveDatabase,
    distribution: Cell<Distribution>,
    permits: [Rc<Permits<Voice>>; STAGES],
    settings: Rc<Settings>,
}

impl Depot {
    pub fn new(
        voice: Voice,
        network: &NativeNetwork,
        database: &NativeDatabase,
        settings: Settings,
    ) -> Rc<Self> {
        let permits = std::array::from_fn(|_| Permits::new(voice.clone(), settings.parallel_moves));
        Rc::new(Self {
            voice,
            network: network.clone(),
            database: MoveDatabase(database.clone()),
            distribution: Cell::new(Distribution::On),
            permits,
            settings: Rc::new(settings),
        })
    }

    pub fn distribution(&self) -> &Cell<Distribution> {
        &self.distribution
    }

    pub fn settings(&self) -> &Rc<Settings> {
        &self.settings
    }

    pub fn database(&self) -> &MoveDatabase {
        &self.database
    }

    pub fn voice(&self) -> &Voice {
        &self.voice
    }

    pub fn network(&self) -> &NativeNetwork {
        &self.network
    }
}

#[derive(Clone)]
pub struct NativeMover {
    depot: Rc<Depot>,
    twins: Twins,
    copied: Promise<()>,
}

impl NativeMover {
    pub fn new(depot: &Rc<Depot>, twins: Twins) -> Self {
        Self {
            depot: depot.clone(),
            twins,
            copied: Promise::default(),
        }
    }

    pub fn copied(&self) -> Promised<()> {
        self.copied.promised()
    }

    pub fn depot(&self) -> &Rc<Depot> {
        &self.depot
    }
}

pub fn versioned<M: Identified + Member>(record: &M) -> Bytes {
    let version = ProtocolVersion::CURRENT.0.to_le_bytes();
    [&version[..], &encode(record).finish()].concat().into()
}

pub fn recorded<M: Identified + Member>(value: &Bytes) -> Result<M, Fault> {
    let unreadable = Fault::genuine(ErrorCode::SERIALIZATION_FAILED);
    let body = value.get(VERSION..).ok_or(unreadable)?;
    decode(Bytes::copy_from_slice(body)).map_err(|_| unreadable)
}

fn uids<'a>(ids: impl IntoIterator<Item = &'a Id>) -> Vec<Uid> {
    ids.into_iter().copied().map(uid).collect()
}

fn ids<C: FromIterator<Id>>(uids: Vec<Uid>) -> C {
    uids.into_iter().map(id).collect()
}

fn whole(id: Uid) -> String {
    format!("{:016x}{:016x}", id.first, id.second)
}

fn described(checkpoint: &CheckpointMetadata) -> String {
    let action = checkpoint
        .action
        .map(|action| format!(" [Action ID]: {}", whole(action)));
    let sample = checkpoint.bytes_sample_file.as_ref();
    let sample =
        sample.map(|file| format!(" [bytesSampleFile]: {}", String::from_utf8_lossy(file)));
    format!(
        "Checkpoint MetaData: [Ranges]: {} [Version]: {} [Format]: {} [Checkpoint Dir:] {} [Server]: {} [ID]: {} [State]: {}{}{}",
        spell_ranges(&checkpoint.ranges),
        checkpoint.version.0,
        checkpoint.format as i16,
        String::from_utf8_lossy(&checkpoint.folder),
        describe(&ids::<Vec<Id>>(checkpoint.sources.clone())),
        whole(checkpoint.id),
        checkpoint.state as i16,
        action.unwrap_or_default(),
        sample.unwrap_or_default(),
    )
}

impl Hosted for NativeMover {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.depot.voice
    }
}

impl Mover for NativeMover {
    type Database = MoveDatabase;
    type Server = Store;
    type Permit = Permit<Voice>;

    fn database(&self) -> &MoveDatabase {
        &self.depot.database
    }

    fn rules(&self) -> &MoveRules {
        &self.depot.settings.moves
    }

    fn trace(&self) -> Id {
        id(self.depot.voice.id)
    }

    fn is_enabled(&self) -> bool {
        self.depot.distribution.get() == Distribution::On
    }

    fn random_id(&self) -> Id {
        id(Uid::random())
    }

    fn interval_id(&self) -> Id {
        self.random_id()
    }

    fn random_bits(&self) -> u64 {
        Uid::random().first
    }

    fn permit(&self, stage: Stage) -> Operation<Permit<Voice>> {
        let permits = self.depot.permits[stage as usize].clone();
        permits
            .take(1, Priority::DATA_DISTRIBUTION_LAUNCH)
            .boxed_local()
    }

    fn server(&self, listing: &Bytes) -> Result<Store, Fault> {
        Store::listed(&self.depot.network, listing)
    }

    fn server_id(&self, server: &Store) -> Id {
        server.id()
    }

    fn adopt_twin(&self, server: Id, listing: &Bytes) -> Result<(), Fault> {
        let twin = self.server(listing)?;
        self.twins.borrow_mut().insert(server, twin);
        Ok(())
    }

    fn twin(&self, server: Id) -> Option<Store> {
        self.twins.borrow().get(&server).cloned()
    }

    fn shard_version(
        &self,
        server: &Store,
        keys: &KeyRange,
        readiness: Readiness,
    ) -> Operation<Version> {
        server.shard_version(keys, readiness)
    }

    fn probe(&self, server: &Store, keys: &KeyRange) -> Operation<Option<Version>> {
        server.probe(keys, self.depot.settings.delays.readiness)
    }

    fn announce(&self) {
        self.copied.settle(Ok(()));
    }

    fn encode_move(&self, record: &MoveRecord) -> Bytes {
        versioned(&DataMoveMetadata {
            id: uid(record.id),
            version: record.version,
            ranges: record.ranges.clone(),
            priority: record.priority,
            sources: uids(&record.sources),
            destinations: uids(&record.destinations),
            checkpoints: uids(&record.checkpoints),
            phase: i32::from(record.phase) as i16,
            mode: record.mode as i8,
        })
    }

    fn decode_move(&self, value: &Bytes) -> Result<MoveRecord, Fault> {
        let stored: DataMoveMetadata = recorded(value)?;
        Ok(MoveRecord {
            id: id(stored.id),
            version: stored.version,
            ranges: stored.ranges,
            priority: stored.priority,
            sources: ids(stored.sources),
            destinations: ids(stored.destinations),
            checkpoints: ids(stored.checkpoints),
            phase: Phase::from(i32::from(stored.phase)),
            mode: i32::from(stored.mode),
        })
    }

    fn encode_checkpoint(&self, checkpoint: &Checkpoint) -> Bytes {
        versioned(&CheckpointMetadata {
            version: Version::NONE,
            ranges: vec![checkpoint.keys.clone()],
            format: CheckpointFormat::DataMoveRocksColumnFamily,
            state: CheckpointState::Pending,
            id: uid(checkpoint.id),
            sources: uids(&checkpoint.sources),
            serialized: Bytes::new(),
            action: Some(uid(checkpoint.mover)),
            bytes_sample_file: None,
            folder: Bytes::new(),
        })
    }

    fn retire_checkpoint(&self, value: &Bytes) -> Result<Retired, Fault> {
        let checkpoint = CheckpointMetadata {
            state: CheckpointState::Deleting,
            ..recorded(value)?
        };
        Ok(Retired {
            id: id(checkpoint.id),
            value: versioned(&checkpoint),
            description: described(&checkpoint),
        })
    }

    fn halt_distribution(&self) -> Operation<()> {
        let database = self.depot.database.0.clone();
        let halted = set_distribution(NativeOffice::new(&database), database, SECURITY_MODE);
        halted.map_ok(drop).boxed_local()
    }

    fn metadata_entry(&self, server: Id) -> Boundary {
        Boundary {
            key: self.metadata_key(server),
            value: versioned(&StorageMetadata {
                created: self.timer(),
                store: StoreType {
                    kind: StoreKind::Undecided,
                },
            }),
        }
    }

    fn metadata_key(&self, server: Id) -> Bytes {
        [SERVER_METADATA, &tuple::bytes(&server.encoded())]
            .concat()
            .into()
    }

    fn hashed_order(&self, servers: &[Id]) -> Vec<Id> {
        let mut hashed = ChainedMap::default();
        servers.iter().for_each(|server| {
            hashed.insert(*server, ());
        });
        hashed.keys().copied().collect()
    }
}
