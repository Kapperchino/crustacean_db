use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Transaction, persevere},
    file::{
        craft::FileCraft,
        depot::{
            Configuration, Depot, Encryption, Keeper, Knobs, Order, Registry, Shop, Tenancy,
            Tenants, Workers,
        },
        submission::Place,
    },
    local_time::LocalTime,
    restore::order::RestoreOrder,
    task_bucket::{
        chore::{Chore, Premises},
        milestone::Milestones,
        workshop::{Craft, Tally, Workshop},
    },
    uid::Uid,
};
use crustacean_core::key::KeyRange;
use crustacean_management::change::{Caution, change_to};
use crustacean_native_database::{
    database::NativeDatabase, office::NativeOffice, transaction::NativeTransaction,
};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use crustacean_tenancy::roster::{Census, Mode, Roster};
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::{
    archive::{NativeArchive, StoredPlace},
    ciphers::NativeVault,
    settings::{Space, Tuning},
    shelf::random_id,
    storeroom::Storeroom,
    task::NativeTask,
};

const WORKERS_KEY: &[u8] = b"\xff/conf/backup_worker_enabled";
const ENCRYPTION_KEY: &[u8] = b"\xff/conf/encryption_at_rest_mode";
const TENANCY_KEY: &[u8] = b"\xff/conf/tenant_mode";
const ENABLE_WORKERS: &[u8] = b"backup_worker_enabled:=1";
const CLUSTER_AWARE: i32 = 1;
const DOMAIN_AWARE: i32 = 2;
const TENANTS_REQUIRED: i32 = 2;
const MOST_TENANTS: usize = 1_000_000;
const TENANT_BYTES: usize = 8;
const SYSTEM: u8 = 0xff;
const NO_TENANT: i64 = -1;
const COPIED_RANGES: [(&[u8], &[u8]); 5] = [
    (b"", b"\xff"),
    (b"\xff/tenant/", b"\xff/tenant0"),
    (
        b"\xff/metacluster/clusterRegistration",
        b"\xff/metacluster/clusterRegistration\x00",
    ),
    (b"\xff/tagQuota/", b"\xff/tagQuota0"),
    (b"\xff\x02/blobRange/", b"\xff\x02/blobRange0"),
];

pub fn standard_ranges() -> Vec<KeyRange> {
    let ranges = COPIED_RANGES.into_iter();
    ranges
        .map(|(begin, end)| {
            KeyRange::new(Bytes::from_static(begin), Bytes::from_static(end))
                .expect("ranges in order")
        })
        .collect()
}

#[derive(Clone)]
pub struct Room {
    host: Native,
    tallies: Rc<RefCell<[i64; 5]>>,
}

impl Room {
    pub fn new(host: Native) -> Self {
        Self {
            tallies: Rc::default(),
            host,
        }
    }

    pub fn host(&self) -> &Native {
        &self.host
    }

    pub fn count(&self, tally: Tally) {
        self.tallies.borrow_mut()[tally as usize] += 1;
    }

    pub fn publish_tallies(&self) {
        let [checks, failures, tasks, idle, finished] = *self.tallies.borrow();
        self.host.report(
            Event::info(c"TaskBucketMetrics")
                .detail(c"DispatchSlotChecksStarted", checks)
                .detail(c"DispatchErrors", failures)
                .detail(c"DispatchDoTasks", tasks)
                .detail(c"DispatchEmptyTasks", idle)
                .detail(c"DispatchSlotChecksComplete", finished),
        );
    }
}

pub fn dated(epochs: i64) -> String {
    LocalTime(epochs).to_string()
}

#[derive(Clone)]
pub struct NativeCensus(NativeDatabase);

impl Hosted for NativeCensus {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.host()
    }
}

impl Census for NativeCensus {
    type Database = NativeDatabase;

    fn database(&self) -> &NativeDatabase {
        &self.0
    }

    fn mode(&self) -> Mode {
        let mode = self.0.directory().map_or(0, |info| info.tenant_mode.mode);
        match mode {
            0 => Mode::Disabled,
            _ => Mode::Enabled,
        }
    }

    fn most_tenants(&self) -> usize {
        MOST_TENANTS
    }
}

#[derive(Clone)]
pub struct NativeTenants(Roster<NativeCensus>);

impl Tenants for NativeTenants {
    fn check(&self, key: &[u8]) -> Operation<()> {
        match key.first() {
            Some(&SYSTEM) => ready(Ok(())).boxed_local(),
            _ => {
                let prefix = key.first_chunk::<TENANT_BYTES>();
                let tenant = prefix.map_or(NO_TENANT, |prefix| i64::from_be_bytes(*prefix));
                let found = self.knows(tenant);
                let unknown = || Fault::violated("a restored key belongs to a tenant");
                async move { found.await?.ok_or_else(unknown) }.boxed_local()
            }
        }
    }

    fn knows(&self, tenant: i64) -> Operation<Option<()>> {
        let roster = self.0.clone();
        async move { roster.find(tenant).await.map(|found| found.map(drop)) }.boxed_local()
    }
}

fn number(value: Option<Bytes>) -> i32 {
    let text = value
        .as_deref()
        .and_then(|text| std::str::from_utf8(text).ok());
    text.and_then(|text| text.trim().parse().ok()).unwrap_or(0)
}

async fn configuration(database: NativeDatabase) -> Result<Configuration, Fault> {
    let privileges = [
        Privilege::FirstInLine,
        Privilege::ReadSystemKeys,
        Privilege::ReadLockAware,
    ];
    let transaction = database.begin(Dialect::ReadsItsWrites);
    persevere(&transaction, &privileges, async |transaction| {
        let workers = number(transaction.get(WORKERS_KEY).await?);
        let encryption = number(transaction.get(ENCRYPTION_KEY).await?);
        let tenancy = number(transaction.get(TENANCY_KEY).await?);
        Ok(Configuration {
            workers: match workers {
                0 => Workers::Disabled,
                _ => Workers::Enabled,
            },
            encryption: match encryption {
                CLUSTER_AWARE => Encryption::ClusterAware,
                DOMAIN_AWARE => Encryption::DomainAware,
                _ => Encryption::Off,
            },
            tenancy: match tenancy {
                TENANTS_REQUIRED => Tenancy::Required,
                _ => Tenancy::Other,
            },
        })
    })
    .await
}

async fn enable_workers(database: NativeDatabase) -> Result<(), Fault> {
    let office = NativeOffice::new(&database);
    let transaction = database.begin(Dialect::ReadsItsWrites);
    persevere(&transaction, &[], async |transaction| {
        change_to(&office, transaction, [ENABLE_WORKERS], Caution::Forced)
            .await
            .map(drop)
    })
    .await
}

pub struct FileWork {
    craft: FileCraft,
    shop: Shop<NativeDepot>,
}

pub struct OwnWork {
    chore: Chore,
    premises: Premises<NativeDepot>,
}

pub enum DepotCraft {
    File(FileWork),
    Own(OwnWork),
}

impl Craft<NativeDepot> for DepotCraft {
    fn execute(&self, database: &NativeDatabase, task: &NativeTask<Native>) -> Operation<()> {
        match self {
            Self::File(FileWork { craft, shop }) => {
                craft.execute(shop.clone(), database.clone(), task.clone())
            }
            Self::Own(_) => ready(Ok(())).boxed_local(),
        }
    }

    fn finish(&self, transaction: &NativeTransaction, task: &NativeTask<Native>) -> Operation<()> {
        match self {
            Self::File(FileWork { craft, shop }) => {
                craft.finish(shop.clone(), transaction.clone(), task.clone())
            }
            Self::Own(OwnWork { chore, premises }) => chore.finish(premises, transaction, task),
        }
    }

    fn blame(
        &self,
        database: &NativeDatabase,
        task: &NativeTask<Native>,
        fault: Fault,
    ) -> Operation<()> {
        match self {
            Self::File(FileWork { craft, shop }) => {
                craft.blame(shop.clone(), database.clone(), task.clone(), fault)
            }
            Self::Own(_) => ready(Ok(())).boxed_local(),
        }
    }
}

#[derive(Clone)]
pub struct NativeDepot {
    room: Room,
    storeroom: Storeroom,
    milestones: Rc<Milestones>,
}

impl NativeDepot {
    pub fn open(host: Native, storeroom: Storeroom) -> Shop<Self> {
        Shop {
            bucket: Rc::new(Space::Files.bucket(&storeroom.tuning)),
            depot: Self {
                milestones: Rc::new(Space::Files.milestones()),
                room: Room::new(host),
                storeroom,
            },
        }
    }

    fn tuning(&self) -> &Tuning {
        &self.storeroom.tuning
    }
}

impl Workshop for NativeDepot {
    type Host = Native;
    type Database = NativeDatabase;
    type Task = NativeTask<Native>;
    type Craft = DepotCraft;

    fn host(&self) -> &Native {
        &self.room.host
    }

    fn unique_id(&self) -> Uid {
        random_id(&self.room.host)
    }

    fn row_limit(&self) -> usize {
        self.tuning().row_limit
    }

    fn blank_task(&self) -> NativeTask<Native> {
        NativeTask::blank(self.room.host.clone())
    }

    fn craft(&self, kind: Option<&Bytes>) -> Result<Option<DepotCraft>, Fault> {
        let craft = kind.and_then(|kind| FileCraft::named(kind));
        let chore = kind.and_then(Chore::named);
        Ok(match (craft, chore) {
            (Some(craft), _) => Some(DepotCraft::File(FileWork {
                shop: Shop {
                    bucket: Rc::new(Space::Files.bucket(self.tuning())),
                    depot: self.clone(),
                },
                craft,
            })),
            (None, Some(chore)) => Some(DepotCraft::Own(OwnWork {
                premises: Premises {
                    bucket: Space::Files.bucket(self.tuning()),
                    milestones: Space::Files.milestones(),
                    workshop: self.clone(),
                },
                chore,
            })),
            (None, None) => None,
        })
    }

    fn count(&self, tally: Tally) {
        self.room.count(tally);
    }

    fn publish_tallies(&self) {
        self.room.publish_tallies();
    }
}

impl Keeper for NativeDepot {
    fn read_limit(&self) -> i32 {
        self.tuning().read_limit
    }

    fn row_bytes(&self) -> i64 {
        self.tuning().files.row_bytes
    }

    fn milestones(&self) -> &Milestones {
        &self.milestones
    }

    fn explain(&self, fault: Fault) -> String {
        fault.code.description().to_string()
    }

    fn dated(&self, epochs: i64) -> String {
        dated(epochs)
    }

    fn database_of(&self, transaction: &NativeTransaction) -> NativeDatabase {
        transaction.database().clone()
    }
}

impl Registry<NativeDatabase> for NativeDepot {
    type Tenants = NativeTenants;
    type Vault = NativeVault;

    fn configuration(&self, database: &NativeDatabase) -> Operation<Configuration> {
        configuration(database.clone()).boxed_local()
    }

    fn tenants(&self, database: &NativeDatabase) -> Operation<NativeTenants> {
        Roster::open(NativeCensus(database.clone()))
            .map_ok(NativeTenants)
            .boxed_local()
    }

    fn vault(&self, database: &NativeDatabase) -> NativeVault {
        NativeVault(database.clone())
    }
}

impl Depot for NativeDepot {
    type Archive = NativeArchive;

    fn knobs(&self) -> &Knobs {
        &self.tuning().files
    }

    fn meet_agent(&self) {}

    fn archive(&self, described: &Bytes) -> Result<NativeArchive, Fault> {
        let StoredPlace(place) = StoredPlace::try_from(described)?;
        self.open(&place)
    }

    fn open(&self, place: &Place) -> Result<NativeArchive, Fault> {
        NativeArchive::open(self.storeroom.clone(), place.clone())
    }

    fn order_text(&self, order: &Order<'_>) -> Bytes {
        Bytes::from(&RestoreOrder {
            index: order.index,
            tag: order.tag.clone(),
            url: order.place.url.clone(),
            proxy: order.place.proxy.clone(),
            target: order.version,
            range: order.range.clone(),
            id: self.unique_id(),
            added: order.moving.added.clone(),
            removed: order.moving.removed.clone(),
            reply: self.unique_id(),
        })
    }

    fn standard_ranges(&self) -> Vec<KeyRange> {
        standard_ranges()
    }

    fn enable_workers(&self, database: &NativeDatabase) -> Operation<()> {
        enable_workers(database.clone()).boxed_local()
    }
}
