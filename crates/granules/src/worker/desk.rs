use std::{
    cell::{Cell, RefCell},
    ffi::CStr,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::{channel::Channel, uid::Uid};
use crustacean_blob::{
    horizon::{Advance, Horizon, Retention},
    lineage::Lineage,
    opening::Mode,
};
use crustacean_cipher::key::Details;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_encryption::key::DomainId;
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Odds, Setting, Site},
    notified::Notified,
    priority::Priority,
    promise::Promise,
    trigger::Watched,
};
use futures::future::pending;

use crate::{
    cipher::CipherKeys,
    depot::Connection,
    records::CipherNote,
    shelves::Files,
    tenants::{Directory, Source, Tenant, Tenants},
    worker::{
        roster::Roster,
        world::{Assignment, Budget, Encryption, Gauge, Knobs, Switch, World},
    },
};

pub const COMPONENT: &str = "BlobWorker";
const UNSUSPICIOUS_RETRIES: usize = 10;
const TENANT_REST: f64 = 0.1;
const MEMORY_CHECK_SPACING: f64 = 1.0;
const LONG_AGO: f64 = -100.0;

pub type Place<W> = Rc<Connection<<W as Directory>::Opener>>;
type Residence<W> = Rc<Tenant<<W as Directory>::Opener>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Greeting {
    Awaited,
    Received,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Room {
    Free,
    Full,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shift {
    Working,
    Leaving,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Current,
    Outdated,
}

#[derive(Clone, Copy, Debug)]
struct Memory {
    resident: i64,
    checked: f64,
}

#[derive(Default)]
pub struct Loading(RefCell<Option<Eventual<Files>>>);

impl Loading {
    pub fn started(&self, load: impl FnOnce() -> Eventual<Files>) -> Eventual<Files> {
        let known = self.0.borrow().clone();
        let usable = known.filter(|known| !matches!(known.outcome(), Some(Err(_))));
        usable.unwrap_or_else(|| {
            let started = load();
            self.0.replace(Some(started.clone()));
            started
        })
    }
}

pub struct Desk<W: World> {
    pub world: W,
    pub knobs: Knobs,
    pub crew: Crew,
    pub tenants: Tenants<W>,
    pub manager: Watched<W::Manager>,
    pub greeting: Cell<Greeting>,
    pub roster: Roster<W>,
    pub lineage: RefCell<Lineage<Loading>>,
    pub reopenings: Channel<Assignment>,
    pub grv: Notified<Version>,
    pub fatal: Promise<()>,
    pub injected: Promise<()>,
    pub shift: Cell<Shift>,
    pub encryption: Cell<Encryption>,
    pub room: Cell<Room>,
    pub mode: Cell<Mode>,
    pub shared: RefCell<Option<Place<W>>>,
    horizon: RefCell<Horizon>,
    grv_wanted: RefCell<Promise<()>>,
    compaction_wanted: RefCell<Promise<()>>,
    manager_epoch: Cell<i64>,
    memory: Cell<Memory>,
}

pub fn site(number: u32) -> Site {
    Site {
        component: COMPONENT,
        number,
    }
}

pub async fn give_way(host: &impl Host, priority: Priority) -> Result<(), Fault> {
    match host.give_way(priority) {
        Some(rest) => rest.await,
        None => Ok(()),
    }
}

impl<W: World> Desk<W> {
    pub fn new(world: W, knobs: Knobs, source: Source) -> Self {
        let retention = Retention {
            granularity: knobs.grv_spacing,
            most: knobs.grv_history,
        };
        Self {
            tenants: Tenants::new(world.clone(), source),
            manager: Watched::new(world.no_manager()),
            greeting: Cell::new(Greeting::Awaited),
            crew: Crew::default(),
            roster: Roster::default(),
            lineage: RefCell::default(),
            reopenings: Channel::default(),
            grv: Notified::new(Version(0)),
            fatal: Promise::default(),
            injected: Promise::default(),
            shift: Cell::new(Shift::Working),
            encryption: Cell::new(Encryption::Disabled),
            room: Cell::new(Room::Free),
            mode: Cell::new(Mode::Serving),
            shared: RefCell::default(),
            horizon: RefCell::new(Horizon::new(retention)),
            grv_wanted: RefCell::default(),
            compaction_wanted: RefCell::default(),
            manager_epoch: Cell::new(-1),
            memory: Cell::new(Memory {
                resident: 0,
                checked: LONG_AGO,
            }),
            world,
            knobs,
        }
    }

    pub fn id(&self) -> Uid {
        self.world.id()
    }

    pub fn standing(&self, epoch: i64) -> Standing {
        match epoch.cmp(&self.manager_epoch.get()) {
            std::cmp::Ordering::Less => Standing::Outdated,
            std::cmp::Ordering::Equal => Standing::Current,
            std::cmp::Ordering::Greater => {
                self.manager_epoch.set(epoch);
                self.world.report(
                    Event::new(Severity::Debug, c"BlobWorkerFoundNewManager")
                        .detail(c"Epoch", epoch),
                );
                Standing::Current
            }
        }
    }

    pub fn note_grv(&self, version: Version) {
        let advance = self.horizon.borrow_mut().note(version);
        match advance {
            Advance::Newer => self.grv.set(version),
            Advance::Unchanged => {}
        }
    }

    pub fn covering_grv(&self, version: Version) -> Option<Version> {
        self.horizon.borrow().covering(version)
    }

    pub fn grv_wanted(&self) -> Promise<()> {
        self.grv_wanted.borrow().clone()
    }

    pub fn forget_grv_wish(&self) {
        self.grv_wanted.replace(Promise::default());
    }

    pub fn compaction_wanted(&self) -> Promise<()> {
        self.compaction_wanted.borrow().clone()
    }

    pub fn forget_compaction_wish(&self) {
        self.compaction_wanted.replace(Promise::default());
    }

    pub fn mishap(&self, number: u32, odds: f64) -> bool {
        self.world.misbehaves(site(number), Odds::Chance(odds))
    }

    pub fn is_struck(&self, number: u32) -> bool {
        self.world.misbehaves(site(number), Odds::Usual) && self.injects_restart()
    }

    pub async fn risk_restart(&self, number: u32) -> Result<(), Fault> {
        match self.is_struck(number) {
            true => pending().await,
            false => Ok(()),
        }
    }

    pub async fn risk_delay(&self, number: u32, odds: f64) -> Result<(), Fault> {
        match self.mishap(number, odds) {
            true => {
                let seconds = self.world.uniform();
                self.world.pause(seconds, Priority::DEFAULT_DELAY).await
            }
            false => Ok(()),
        }
    }

    fn injects_restart(&self) -> bool {
        let due = self.world.setting() == Setting::Simulated
            && !self.world.is_hurried()
            && self.world.restart_due();
        if due {
            self.world
                .report(Event::info(c"SimBWInjectTargetedRestart"));
            self.world.cancel_restart();
            self.injected.settle(Ok(()));
        }
        due
    }

    pub fn unexpected(&self, fault: Fault) -> Result<(), Fault> {
        match self.world.setting() {
            Setting::Simulated => Err(Fault::violated("blob workers meet no other errors")),
            Setting::Real => {
                self.fail(fault);
                Err(fault)
            }
        }
    }

    pub fn fail(&self, fault: Fault) {
        self.fatal.settle(Err(fault));
    }

    pub fn room(&self) -> Room {
        match (self.knobs.rejecting, self.world.setting()) {
            (Switch::Off, _) => Room::Free,
            (Switch::On, Setting::Simulated) => match self.world.is_hurried() {
                true => Room::Free,
                false => self.room.get(),
            },
            (Switch::On, Setting::Real) => self.memory_room(),
        }
    }

    fn memory_room(&self) -> Room {
        let now = self.world.now();
        if now >= MEMORY_CHECK_SPACING + self.memory.get().checked {
            self.memory.set(Memory {
                resident: self.world.resident_memory(),
                checked: now,
            });
        }
        let resident = self.memory.get().resident;
        match resident >= self.knobs.full_memory {
            true => Room::Full,
            false => {
                let ranges = self.world.gauge(Gauge::Ranges);
                let buffered = self.world.gauge(Gauge::BufferedBytes);
                let growing = (ranges * (self.knobs.delta_file_bytes / 2) - buffered).max(0);
                let extra = growing
                    + self.world.available(Budget::DeltaWrites)
                    + self.world.available(Budget::Resnapshots);
                self.world.note_memory(resident + extra);
                match resident + extra >= self.knobs.full_memory {
                    true => Room::Full,
                    false => Room::Free,
                }
            }
        }
    }

    pub async fn tenant_of(
        &self,
        range: &KeyRange,
        kind: &'static CStr,
    ) -> Result<Residence<W>, Fault> {
        let mut retries = 0;
        let mut found = self.tenants.of(range).await?;
        while found.is_none() {
            retries += 1;
            let severity = match retries <= UNSUSPICIOUS_RETRIES {
                true => Severity::Debug,
                false => Severity::Warning,
            };
            self.world
                .report(Event::new(severity, kind).detail(c"KeyRange", range));
            self.world
                .pause(TENANT_REST, Priority::DEFAULT_DELAY)
                .await?;
            found = self.tenants.of(range).await?;
        }
        found.ok_or_else(|| Fault::violated("a tenant was found"))
    }

    pub async fn prefix_of(self: Rc<Self>, range: KeyRange) -> Result<Bytes, Fault> {
        match self.tenants.source() {
            Source::Shared => Ok(Bytes::new()),
            Source::Tenant => {
                let tenant = self
                    .tenant_of(&range, c"BlobWorkerUnknownTenantPrefix")
                    .await?;
                Ok(tenant.listing.prefix.clone())
            }
        }
    }

    pub async fn place_of(self: Rc<Self>, range: KeyRange) -> Result<Place<W>, Fault> {
        let tenant = self
            .tenant_of(&range, c"BlobWorkerUnknownTenantForGranule")
            .await?;
        tenant.loaded().await?;
        self.world.pause(0.0, Priority::DEFAULT_DELAY).await?;
        tenant
            .connection()
            .ok_or_else(|| Fault::violated("a loaded tenant has a location"))
    }

    pub fn is_encrypted(&self) -> bool {
        self.encryption.get() != Encryption::Disabled
    }

    pub async fn latest_keys(&self, range: &KeyRange) -> Result<CipherKeys, Fault> {
        let domain = match self.encryption.get() {
            Encryption::DomainAware => {
                let tenant = self
                    .tenant_of(range, c"BlobWorkerUnknownTenantForCipherKeys")
                    .await?;
                DomainId(tenant.listing.id)
            }
            Encryption::Disabled | Encryption::ClusterAware => DomainId::DEFAULT,
        };
        Ok(CipherKeys {
            text: self.world.latest_key(domain).await?,
            header: self.world.latest_header_key().await?,
            vector: self.world.random_vector(),
        })
    }

    pub async fn new_keys(&self, range: &KeyRange) -> Result<Option<CipherKeys>, Fault> {
        match self.is_encrypted() {
            true => self.latest_keys(range).await.map(Some),
            false => Ok(None),
        }
    }

    pub async fn known_keys(&self, note: &CipherNote) -> Result<CipherKeys, Fault> {
        let [text, header]: [Details; 2] = [note.text.details, note.header.details];
        Ok(CipherKeys {
            text: self.world.known_key(text).await?,
            header: self.world.known_key(header).await?,
            vector: note.vector.clone(),
        })
    }

    pub fn confirm_note(&self, note: Option<&CipherNote>) -> Result<(), Fault> {
        match self.is_encrypted() == note.is_some() {
            true => Ok(()),
            false => Err(Fault::violated("files are encrypted when the cluster is")),
        }
    }
}

pub fn may_reopen(fault: Fault) -> bool {
    [
        ErrorCode::IO_ERROR,
        ErrorCode::IO_TIMEOUT,
        ErrorCode::HTTP_REQUEST_FAILED,
        ErrorCode::CONNECTION_FAILED,
        ErrorCode::LOOKUP_FAILED,
        ErrorCode::PLATFORM_ERROR,
    ]
    .contains(&fault.code)
}

pub fn may_answer_with(fault: Fault) -> bool {
    [
        ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD,
        ErrorCode::TRANSACTION_TOO_OLD,
        ErrorCode::FUTURE_VERSION,
        ErrorCode::WRONG_SHARD_SERVER,
        ErrorCode::PROCESS_BEHIND,
        ErrorCode::BLOB_WORKER_FULL,
    ]
    .contains(&fault.code)
}
