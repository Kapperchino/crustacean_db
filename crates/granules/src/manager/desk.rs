use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    ffi::CStr,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Transaction, persevere},
    uid::Uid,
};
use crustacean_blob::{
    evaluation::{ALL_KEYS_END, Activity},
    lineage::GranuleId,
    manager::Manager,
};
use crustacean_core::{
    address::Address, chained::ChainedMap, error::ErrorCode, key::KeyRange, tiling::Tiling,
};
use crustacean_management::feed;
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Odds, Setting, Site},
    permits::Permits,
    priority::Priority,
    promise::Promise,
    tasks::TaskId,
    trigger::{Trigger, Watched},
};
use futures::future::{Either, select};

use crate::{
    depot::Connection,
    manager::world::{Gauge, Knobs, Work, World},
    records::{MANAGER_EPOCH, decoded_epoch, feed_key},
    shelves::{Purging, purging},
    tenants::{Directory, Source, Tenants},
};

pub const COMPONENT: &str = "BlobManager";
pub const REPLACED: Fault = Fault::genuine(ErrorCode::BLOB_MANAGER_REPLACED);
pub const SYSTEM_WRITER: &[Privilege] = &[
    Privilege::SystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
];
const TENANT_REST: f64 = 0.1;

pub type Place<W> = Rc<Connection<<W as Directory>::Opener>>;
type Endeavours = RefCell<Tiling<Option<Eventual<()>>>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Serving,
    Restoring,
}

pub struct Debouncer {
    input: Rc<Trigger>,
    output: Rc<Trigger>,
    _settling: Eventual<()>,
}

async fn debounce(
    host: impl Host,
    input: Rc<Trigger>,
    output: Rc<Trigger>,
    seconds: f64,
) -> Result<(), Fault> {
    let mut settled = Ok(());
    while settled.is_ok() {
        input.next().await?;
        let mut noisy = true;
        while noisy {
            let again = input.next();
            let quiet = host.pause(seconds, Priority::DEFAULT_DELAY);
            noisy = match select(again, quiet).await {
                Either::Left((again, _)) => again.map(|()| true)?,
                Either::Right((quiet, _)) => quiet.map(|()| false)?,
            };
        }
        output.fire();
        settled = Ok(());
    }
    settled
}

impl Debouncer {
    fn new(host: impl Host, seconds: f64) -> Self {
        let [input, output] = [(); 2].map(|()| Rc::new(Trigger::default()));
        let settling = debounce(host, input.clone(), output.clone(), seconds);
        Self {
            input,
            output,
            _settling: Eventual::launch(settling),
        }
    }

    pub fn fire(&self) {
        self.input.fire();
    }

    pub fn output(&self) -> &Trigger {
        &self.output
    }
}

pub struct Desk<W: World> {
    pub crew: Crew,
    pub tenants: Tenants<W>,
    pub shared: RefCell<Option<Place<W>>>,
    pub manifests: RefCell<Option<Place<W>>>,
    pub peers: RefCell<ChainedMap<Uid, W::Peer>>,
    pub leaving: RefCell<BTreeSet<Uid>>,
    pub homes: RefCell<BTreeSet<Address>>,
    pub affinities: RefCell<BTreeMap<Uid, Uid>>,
    pub merge_checks: Rc<Permits<W>>,
    pub recruiting: Trigger,
    pub recruiting_homes: RefCell<BTreeSet<Address>>,
    pub recruits: Watched<i32>,
    pub recovered: Promise<()>,
    pub ranges_loaded: Promise<()>,
    pub replaced: Promise<()>,
    pub mode: Cell<Mode>,
    pub epoch: Cell<i64>,
    pub dump_seqno: Cell<i64>,
    pub restaffing: Debouncer,
    pub world: W,
    pub knobs: Knobs,
    lock_doubted: RefCell<Promise<()>>,
    found_peers: RefCell<Promise<()>>,
    assigning: Endeavours,
    evaluating: Endeavours,
    manager: RefCell<Manager>,
    blocked: Cell<i64>,
    active_merges: Cell<i64>,
    manifest_bytes: Cell<i64>,
}

fn replace(endeavours: &Endeavours, range: &KeyRange, endeavour: Option<Eventual<()>>) {
    let former = endeavours.borrow_mut().replace(range, endeavour);
    drop(former);
}

fn forget_all(endeavours: &Endeavours) {
    let former = endeavours.replace(Tiling::new(None, ALL_KEYS_END));
    drop(former);
}

impl<W: World> Desk<W> {
    pub fn new(world: W, knobs: Knobs, source: Source, epoch: i64) -> Self {
        Self {
            crew: Crew::default(),
            tenants: Tenants::new(world.clone(), source),
            shared: RefCell::default(),
            manifests: RefCell::default(),
            peers: RefCell::default(),
            leaving: RefCell::default(),
            homes: RefCell::default(),
            affinities: RefCell::default(),
            merge_checks: Permits::new(world.clone(), knobs.merge_checks),
            recruiting: Trigger::default(),
            recruiting_homes: RefCell::default(),
            recruits: Watched::new(0),
            recovered: Promise::default(),
            ranges_loaded: Promise::default(),
            replaced: Promise::default(),
            mode: Cell::new(Mode::Serving),
            epoch: Cell::new(epoch),
            dump_seqno: Cell::new(1),
            restaffing: Debouncer::new(world.clone(), knobs.debounce),
            world,
            knobs,
            lock_doubted: RefCell::default(),
            found_peers: RefCell::default(),
            assigning: RefCell::new(Tiling::new(None, ALL_KEYS_END)),
            evaluating: RefCell::new(Tiling::new(None, ALL_KEYS_END)),
            manager: RefCell::default(),
            blocked: Cell::new(0),
            active_merges: Cell::new(0),
            manifest_bytes: Cell::new(0),
        }
    }

    pub fn event(&self, name: &'static CStr) -> Event {
        Event::info(name).detail(c"Epoch", self.epoch.get())
    }

    pub fn ask<T>(&self, question: impl FnOnce(&Manager) -> T) -> T {
        question(&self.manager.borrow())
    }

    pub fn tell<T>(&self, order: impl FnOnce(&mut Manager) -> T) -> T {
        let told = order(&mut self.manager.borrow_mut());
        let (hard, soft) = self.ask(|manager| {
            let mergers = &manager.mergers;
            (mergers.hard_boundaries(), mergers.soft_boundaries())
        });
        self.world.gauge(Gauge::HardBoundaries, hard as i64);
        self.world.gauge(Gauge::SoftBoundaries, soft as i64);
        told
    }

    pub fn is_purging(&self, range: &KeyRange) -> bool {
        self.ask(|manager| manager.is_purging(range))
    }

    pub fn is_merging(&self, range: &KeyRange) -> bool {
        self.ask(|manager| manager.mergers.is_merging(range))
    }

    pub fn block(&self, amount: i64) {
        self.blocked.set(self.blocked.get() + amount);
        self.world.gauge(Gauge::Blocked, self.blocked.get());
    }

    pub fn blocked(&self) -> i64 {
        self.blocked.get()
    }

    pub fn shift_merges(&self, amount: i64) {
        self.active_merges.set(self.active_merges.get() + amount);
        self.world
            .gauge(Gauge::ActiveMerges, self.active_merges.get());
    }

    pub fn count_manifest(&self, bytes: i64) {
        self.manifest_bytes.set(self.manifest_bytes.get() + bytes);
        self.world
            .gauge(Gauge::ManifestBytes, self.manifest_bytes.get());
    }

    pub fn supersede_assignment(&self, range: &KeyRange, endeavour: Option<Eventual<()>>) {
        replace(&self.assigning, range, endeavour);
    }

    pub fn supersede_evaluation(&self, range: &KeyRange, endeavour: Option<Eventual<()>>) {
        replace(&self.evaluating, range, endeavour);
    }

    pub fn evaluations(&self, range: &KeyRange) -> Vec<Eventual<()>> {
        self.evaluating
            .borrow()
            .touching(range)
            .filter_map(|tile| tile.value.clone())
            .filter(|evaluation| !evaluation.is_settled())
            .collect()
    }

    pub fn evaluation_activities(&self, range: &KeyRange) -> Vec<Activity> {
        self.evaluating
            .borrow()
            .touching(range)
            .map(|tile| match tile.value {
                Some(evaluation) if !evaluation.is_settled() => Activity::Running,
                _ => Activity::Idle,
            })
            .collect()
    }

    pub fn rely_on(&self, work: impl Future<Output = Result<(), Fault>> + 'static) {
        match self.crew.failure().outcome() {
            None => self.crew.rely_on(work),
            Some(_) => {
                TaskId::spawn(work, |_| {});
            }
        }
    }

    pub fn abandon_endeavours(&self) {
        forget_all(&self.assigning);
        forget_all(&self.evaluating);
    }

    pub fn doubt_lock(&self) {
        let doubted = self.lock_doubted();
        doubted.settle(Ok(()));
    }

    pub fn lock_doubted(&self) -> Promise<()> {
        self.lock_doubted.borrow().clone()
    }

    pub fn trust_lock(&self) {
        self.lock_doubted.replace(Promise::default());
    }

    pub fn found_peers(&self) -> Promise<()> {
        self.found_peers.borrow().clone()
    }

    pub fn announce_peers(&self) {
        let found = self.found_peers.replace(Promise::default());
        found.settle(Ok(()));
    }

    pub fn count_peers(&self) {
        let peers = self.peers.borrow().len() as i64;
        self.world.gauge(Gauge::Workers, peers);
    }

    pub fn is_replaced(&self) -> bool {
        self.replaced.is_settled()
    }

    pub fn step_down(&self) {
        self.replaced.settle(Ok(()));
    }

    pub fn fail(&self, fault: Fault) -> Fault {
        self.replaced.settle(Err(fault));
        fault
    }

    pub fn unexpected(&self, event: Event, fault: Fault) -> Fault {
        self.world.report(event.because(fault));
        match self.world.setting() {
            Setting::Simulated => Fault::violated("blob managers meet no other errors"),
            Setting::Real => self.fail(fault),
        }
    }

    pub fn alarm(&self, severity: Severity, name: &'static CStr) -> Event {
        Event::new(severity, name).detail(c"Epoch", self.epoch.get())
    }

    pub fn stumbles(&self, number: u32, odds: Odds) -> bool {
        self.world.misbehaves(
            Site {
                component: COMPONENT,
                number,
            },
            odds,
        )
    }

    pub fn injects_restart(&self) -> bool {
        let due = self.world.setting() == Setting::Simulated
            && !self.world.is_hurried()
            && self.world.restart_due()
            && !self.is_replaced();
        if due {
            self.world
                .report(Event::info(c"SimBMInjectTargetedRestart"));
            self.world.cancel_restart();
            self.step_down();
        }
        due
    }

    pub async fn risk_restart(&self, number: u32) -> Result<(), Fault> {
        match self.stumbles(number, Odds::Usual) && self.injects_restart() {
            true => {
                self.world.pause(0.0, Priority::DEFAULT_DELAY).await?;
                Err(Fault::violated("a replaced manager stops at once"))
            }
            false => Ok(()),
        }
    }

    pub async fn check_lock(&self, transaction: &Work<W>) -> Result<(), Fault> {
        let stored = self.world.beneath(transaction).get(MANAGER_EPOCH).await?;
        self.compare_epoch(stored)
    }

    pub async fn check_native_lock(&self, transaction: &Work<W>) -> Result<(), Fault> {
        let stored = transaction.get(MANAGER_EPOCH).await?;
        self.compare_epoch(stored)
    }

    fn compare_epoch(&self, stored: Option<Bytes>) -> Result<(), Fault> {
        let stored = stored.ok_or_else(|| Fault::violated("a blob manager has an epoch"))?;
        match decoded_epoch(&stored)? == self.epoch.get() {
            true => Ok(()),
            false => {
                self.step_down();
                Err(REPLACED)
            }
        }
    }

    pub async fn transact<T>(
        &self,
        dialect: Dialect,
        work: impl AsyncFn(&Work<W>) -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let transaction = self.world.database().begin(dialect);
        persevere(&transaction, SYSTEM_WRITER, work).await
    }

    pub async fn purging(&self, transaction: &Work<W>, range: &KeyRange) -> Result<Purging, Fault> {
        purging(&self.world.beneath(transaction), range).await
    }

    pub async fn destroy_feed(
        &self,
        native: &Work<W>,
        granule: GranuleId,
        range: &KeyRange,
    ) -> Result<(), Fault> {
        let (office, key) = (self.world.office(), feed_key(granule));
        feed::update(office, native, &key, feed::Change::Destroy, range).await
    }

    pub async fn place_of(&self, range: &KeyRange) -> Result<Place<W>, Fault> {
        let shared = self.shared.borrow().clone();
        match shared {
            Some(shared) => Ok(shared),
            None => {
                let mut found = self.tenants.of(range).await?;
                while found.is_none() {
                    self.world
                        .pause(TENANT_REST, Priority::DEFAULT_DELAY)
                        .await?;
                    found = self.tenants.of(range).await?;
                }
                let tenant = found.ok_or_else(|| Fault::violated("a tenant was found"))?;
                tenant.loaded().await?;
                self.world.pause(0.0, Priority::DEFAULT_DELAY).await?;
                tenant
                    .connection()
                    .ok_or_else(|| Fault::violated("a loaded tenant has a location"))
            }
        }
    }

    pub fn open_stores(&self) -> Result<(), Fault> {
        let vacant = self.shared.borrow().is_none();
        if vacant && self.tenants.source() == Source::Shared {
            let connection = Connection::at(self.world.opener(), &self.knobs.location)?;
            self.shared.replace(Some(Rc::new(connection)));
        }
        let manifests = &self.knobs.manifests.location;
        if !manifests.is_empty() {
            let connection = Connection::at(self.world.opener(), manifests)?;
            self.manifests.replace(Some(Rc::new(connection)));
        }
        Ok(())
    }
}
