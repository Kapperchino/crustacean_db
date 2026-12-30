use std::cell::{Cell, RefCell};

use bytes::Bytes;
use crustacean_core::address::Address;
use crustacean_management::{exclusion::Exclusion, staff::Class};
use crustacean_runtime::{
    eventual::Eventual,
    promise::{Promise, Promised},
    trigger::Watched,
};
use crustacean_shard_movement::identity::Id;
use crustacean_shard_teams::{
    figures::{Figures, Metrics},
    fitness::Calling,
    locality::Locality,
    metering::{QueueWatch, Standing as Punctuality},
    roster::{ServerId, Standing},
    tracker::Answer,
    vitals::Health,
};
use crustacean_wire::{
    interface::{
        settings::StoreKind,
        storage::{StorageMetrics, StorageMetricsReply},
    },
    uid::Uid,
};

use super::{stock::Tenant, store::Store};

const EMPTY_READ_PENALTY: i64 = 20;
const PROCESS: &[u8] = b"processid";
const UNSET: &str = "[not set]";
pub const OPTIMAL_FITNESS: i32 = 2;

pub fn server_id(Uid { first, second }: Uid) -> ServerId {
    ServerId {
        high: first,
        low: second,
    }
}

pub fn moved_id(ServerId { high, low }: ServerId) -> Id {
    Id([high, low])
}

pub fn pair(ServerId { high, low }: ServerId) -> [u64; 2] {
    [high, low]
}

pub struct Resident {
    pub id: ServerId,
    pub health: Watched<Option<Health>>,
    pub lag: Watched<Punctuality>,
    pub long_queue: Watched<i64>,
    pub queue_watch: Cell<QueueWatch>,
    pub metrics: RefCell<Option<StorageMetricsReply>>,
    pub cpu: Cell<Option<f64>>,
    pub store_kind: Cell<StoreKind>,
    pub store_due: Watched<Answer>,
    pub pair: Option<ServerId>,
    pub killed: Promise<()>,
    pub removed: Promise<()>,
    pub measured: Promise<()>,
    tenant: RefCell<Tenant>,
    pair_removed: RefCell<Promised<()>>,
    arriving: RefCell<Promise<Tenant>>,
    rousing: RefCell<Promise<()>>,
    tracker: RefCell<Option<Eventual<()>>>,
    incoming: Cell<i64>,
    incoming_reads: Cell<i64>,
}

impl From<Tenant> for Resident {
    fn from(tenant: Tenant) -> Self {
        Self {
            id: server_id(tenant.store.interface.id),
            health: Watched::new(None),
            lag: Watched::new(Punctuality::Timely),
            long_queue: Watched::new(0),
            queue_watch: Cell::default(),
            metrics: RefCell::default(),
            cpu: Cell::default(),
            store_kind: Cell::new(StoreKind::Undecided),
            store_due: Watched::new(Answer::No),
            pair: tenant.store.interface.testing_pair.map(server_id),
            killed: Promise::default(),
            removed: Promise::default(),
            measured: Promise::default(),
            tenant: RefCell::new(tenant),
            pair_removed: RefCell::new(Promised::never()),
            arriving: RefCell::default(),
            rousing: RefCell::default(),
            tracker: RefCell::default(),
            incoming: Cell::new(0),
            incoming_reads: Cell::new(0),
        }
    }
}

const CLASSES: [&str; 24] = [
    "unset",
    "storage",
    "transaction",
    "resolution",
    "test",
    "commit_proxy",
    "master",
    "stateless",
    "log",
    "cluster_controller",
    "router",
    "fast_restore",
    "data_distributor",
    "coordinator",
    "ratekeeper",
    "storage_cache",
    "backup",
    "grv_proxy",
    "blob_manager",
    "blob_worker",
    "encrypt_key_proxy",
    "consistency_scan",
    "blob_migrator",
    "sim_http_server",
];

pub fn class_name(class: Class) -> &'static str {
    let place = usize::try_from(class.kind).ok();
    let name = place.and_then(|place| CLASSES.get(place).copied());
    name.unwrap_or("invalid")
}

pub fn engine_name(kind: StoreKind) -> &'static str {
    match kind {
        StoreKind::SsdBtreeV1 => "ssd-1",
        StoreKind::Memory => "memory",
        StoreKind::SsdBtreeV2 => "ssd-2",
        StoreKind::SsdRedwoodV1 => "ssd-redwood-1",
        StoreKind::MemoryRadixTree => "memory-radixtree-beta",
        StoreKind::SsdRocksDbV1 => "ssd-rocksdb-v1",
        StoreKind::SsdShardedRocksDb => "ssd-sharded-rocksdb",
        StoreKind::Absent => "none",
        StoreKind::Undecided => "unknown",
    }
}

pub fn fitness(class: Class) -> i32 {
    match class_name(class) {
        "storage" => 0,
        "unset" => OPTIMAL_FITNESS,
        "transaction" | "log" => 4,
        _ => 6,
    }
}

fn read_load(load: &StorageMetrics) -> i64 {
    let operations = load.operations_read_per_ksecond * EMPTY_READ_PENALTY;
    load.bytes_read_per_ksecond.max(operations).max(0)
}

impl Resident {
    pub fn tenant(&self) -> Tenant {
        self.tenant.borrow().clone()
    }

    pub fn store(&self) -> Store {
        self.tenant.borrow().store.clone()
    }

    pub fn adopt(&self, tenant: Tenant) {
        self.tenant.replace(tenant);
    }

    pub fn next_arrival(&self) -> Promised<Tenant> {
        self.arriving.borrow().promised()
    }

    pub fn announce(&self, tenant: Tenant) {
        let announced = self.arriving.take();
        announced.settle(Ok(tenant));
    }

    pub fn follow(&self, tracker: Eventual<()>) {
        self.tracker.replace(Some(tracker));
    }

    pub fn dismiss(&self) {
        let tracker = self.tracker.take();
        tracker.iter().for_each(Eventual::cancel);
    }

    pub fn follow_pair(&self, pair: &Self) {
        self.pair_removed.replace(pair.removed.promised());
    }

    pub fn pair_removed(&self) -> Promised<()> {
        self.pair_removed.borrow().clone()
    }

    pub fn roused(&self) -> Promised<()> {
        self.rousing.borrow().promised()
    }

    pub fn rouse(&self) {
        let rousing = self.rousing.borrow().clone();
        rousing.settle(Ok(()));
    }

    pub fn rest(&self) {
        self.rousing.take();
    }

    pub fn address(&self) -> Address {
        let store = self.store();
        store.place(&store.interface.wait_failure()).contact.primary
    }

    pub fn stable_address(&self) -> Address {
        let store = self.store();
        let contact = store.place(&store.interface.get_value).contact;
        contact
            .secondary
            .filter(|_| !contact.primary.is_encrypted())
            .unwrap_or(contact.primary)
    }

    pub fn exclusions(&self) -> Vec<Exclusion> {
        let store = self.store();
        let contact = store.place(&store.interface.wait_failure()).contact;
        let addresses = [Some(contact.primary), contact.secondary];
        let addresses = addresses.into_iter().flatten();
        addresses
            .flat_map(|address| {
                let process = Exclusion::of(&address);
                [process, Exclusion { port: 0, ..process }]
            })
            .collect()
    }

    pub fn process(&self) -> String {
        let process = self.attribute(PROCESS);
        process.map_or(UNSET.to_owned(), |process| {
            String::from_utf8_lossy(&process).into_owned()
        })
    }

    pub fn class(&self) -> Class {
        self.tenant.borrow().class
    }

    pub fn fitness(&self) -> i32 {
        fitness(self.class())
    }

    pub fn is_optimal(&self) -> bool {
        self.fitness() <= OPTIMAL_FITNESS
    }

    pub fn locality(&self) -> Locality {
        let store = self.store();
        let entries = store.interface.locality.entries.iter();
        entries
            .map(|entry| (entry.key.clone(), entry.value.clone()))
            .collect()
    }

    pub fn attribute(&self, name: &[u8]) -> Option<Bytes> {
        self.store().attribute(name)
    }

    pub fn calling(&self) -> Calling {
        match self.store().interface.testing_pair {
            None => Calling::Storage,
            Some(_) => Calling::Twin,
        }
    }

    pub fn standing(&self) -> Standing {
        match self.health.get().map(Health::is_unhealthy) {
            Some(Answer::No) => Standing::Healthy,
            None | Some(Answer::Yes) => Standing::Unhealthy,
        }
    }

    pub fn queue(&self) -> i64 {
        let metrics = self.metrics.borrow();
        let metrics = metrics.as_ref();
        metrics.map_or(0, |metrics| metrics.bytes_input - metrics.bytes_durable)
    }

    pub fn add_in_flight(&self, bytes: i64) {
        self.incoming.set(self.incoming.get() + bytes);
    }

    pub fn add_reads_in_flight(&self, load: i64) {
        self.incoming_reads.set(self.incoming_reads.get() + load);
    }

    pub fn figures(&self) -> Figures {
        let metrics = self.metrics.borrow();
        Figures {
            metrics: metrics.as_ref().map(|metrics| Metrics {
                load: metrics.load.bytes,
                read_load: read_load(&metrics.load),
                available: metrics.available.bytes,
                capacity: metrics.capacity.bytes,
                queue: metrics.bytes_input - metrics.bytes_durable,
            }),
            cpu: self.cpu.get(),
            data_in_flight: self.incoming.get(),
            read_in_flight: self.incoming_reads.get(),
        }
    }
}
