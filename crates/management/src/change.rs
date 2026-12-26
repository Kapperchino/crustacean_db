use std::{
    collections::{BTreeMap, BTreeSet},
    pin::pin,
};

use bytes::Bytes;
use crustacean_backup::{
    database::{Attempt, Privilege, Rows, Transaction, persevere},
    uid::Uid,
    wire::Reader,
};
use crustacean_core::{address::Address, error::ErrorCode, key::KeyRange, system::DATABASE_LOCKED};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{Fuse, try_join_all},
    select_biased,
};

use crate::{
    automatic::Plan,
    compatibility::{Encryption, Tenancy},
    exclusion::SERVERS,
    lock,
    mode::{self, Clerk, Complaint, PREFIX, Settings, is_complete},
    number::leading,
    replication::{Surveyor, replicas_key},
    staff::{self, Class, Staff, Worker, every, worker_properties},
};

const INITIAL_ID: &[u8] = b"\xff/init_id";
const MOVER: &[u8] = b"\xff/moveKeysLock/Owner";
const DATACENTERS: &[u8] = b"\xff/tagLocalityList/";
const REGISTRATION: &[u8] = b"\xff/metacluster/clusterRegistration";
const WIGGLES: [&[u8]; 2] = [
    b"\xff/storageWiggleStats/primary",
    b"\xff/storageWiggleStats/remote",
];
const PATIENCE: f64 = 60.0;
const PRESENT: u8 = 1;
const OPERATOR: &[Privilege] = &[
    Privilege::SystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
    Privilege::ProvisionalProxies,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Outcome {
    NothingAsked,
    Conflicting,
    Unknown,
    Incomplete,
    Invalid,
    MigrationDisabled,
    AlreadyCreated,
    Created,
    Unavailable,
    StorageElsewhere,
    RegionNotReplicated,
    SeveralActiveRegions,
    RegionsChanged,
    TooFewWorkers,
    RegionsMismatched,
    DatacenterMissing,
    LockedNotNew,
    ChangedWithoutWiggle,
    Changed,
    ChangedToExperimental,
    CreatedExperimental,
    Registered,
    EncryptionAlreadySet,
}

impl From<Complaint> for Outcome {
    fn from(complaint: Complaint) -> Self {
        match complaint {
            Complaint::Conflicting => Self::Conflicting,
            Complaint::Unknown => Self::Unknown,
            Complaint::Incomplete => Self::Incomplete,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Caution {
    Checked,
    Forced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Spread {
    Local,
    AcrossDatacenters,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Engine(pub i32);

impl Engine {
    pub const SHARDED_ROCKS_DB: Self = Self(6);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Migration(pub i32);

impl Migration {
    pub const DISABLED: Self = Self(1);
    pub const GRADUAL: Self = Self(3);
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Region {
    pub datacenter: Bytes,
    pub priority: i32,
    pub satellite_logs: i32,
    pub satellites: Vec<Bytes>,
}

impl Region {
    fn is_active(&self) -> bool {
        self.priority >= 0
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Blueprint {
    pub regions: Vec<Region>,
    pub usable_regions: i32,
    pub replicas: i32,
    pub log_spread: Spread,
    pub engine: Engine,
    pub migration: Migration,
    pub wiggle_speed: i32,
    pub tenancy: Tenancy,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Revision {
    pub old: Blueprint,
    pub new: Blueprint,
}

enum Interruption {
    Refused(Outcome),
    Failed(Fault),
}

impl From<Outcome> for Interruption {
    fn from(outcome: Outcome) -> Self {
        Self::Refused(outcome)
    }
}

impl From<Fault> for Interruption {
    fn from(fault: Fault) -> Self {
        Self::Failed(fault)
    }
}

enum Purpose {
    Creation { id: Bytes, holder: Option<Uid> },
    Alteration(Caution),
}

struct Order {
    settings: Settings,
    purpose: Purpose,
    mover: Uid,
}

#[derive(Default)]
struct Findings {
    spanned_datacenters: bool,
    needs_wiggle: bool,
    is_experimental: bool,
}

impl Findings {
    fn outcome(&self) -> Outcome {
        match (self.needs_wiggle, self.is_experimental) {
            (true, _) => Outcome::ChangedWithoutWiggle,
            (false, true) => Outcome::ChangedToExperimental,
            (false, false) => Outcome::Changed,
        }
    }
}

struct Deadline(Fuse<Operation<()>>);

impl Deadline {
    fn set(host: &impl Host) -> Self {
        Self(host.pause(PATIENCE, Priority::DEFAULT_DELAY).fuse())
    }

    async fn allow<T>(
        &mut self,
        work: impl Future<Output = Result<T, Fault>>,
    ) -> Result<T, Interruption> {
        let mut work = pin!(work.fuse());
        select_biased! {
            done = work => Ok(done?),
            elapsed = &mut self.0 => {
                elapsed?;
                Err(Outcome::Unavailable.into())
            }
        }
    }
}

fn code(settings: &Settings, name: &[u8]) -> Option<i32> {
    let stored = settings.get(&mode::name(name));
    stored.map(|stored| leading(stored).unwrap_or_default() as i32)
}

fn suits_encryption(host: &impl Host, settings: &Settings) -> bool {
    let encryption = code(settings, b"encryption_at_rest_mode");
    let tenancy = encryption.and_then(|_| code(settings, b"tenant_mode"));
    Encryption::from_code(encryption.unwrap_or_default())
        .suits(host, Tenancy::from_code(tenancy.unwrap_or_default()))
}

impl Purpose {
    fn read(
        surveyor: &impl Surveyor,
        settings: &mut Settings,
        caution: Caution,
    ) -> Result<Self, Interruption> {
        let holder = settings.remove(DATABASE_LOCKED);
        let is_creation = settings.contains_key(&mode::name(b"initialized"));
        match (is_creation, holder) {
            (true, holder) => {
                let id = Bytes::from(surveyor.unique_id().to_string());
                settings.insert(INITIAL_ID.into(), id.clone());
                is_complete(settings)
                    .then_some(())
                    .ok_or(Outcome::Incomplete)?;
                suits_encryption(surveyor, settings)
                    .then_some(())
                    .ok_or(Outcome::Invalid)?;
                let holder = holder.map(|holder| {
                    Uid::parse(&holder).ok_or_else(|| Fault::violated("a lock names its holder"))
                });
                Ok(Self::Creation {
                    id,
                    holder: holder.transpose()?,
                })
            }
            (false, Some(_)) => Err(Outcome::LockedNotNew.into()),
            (false, None) if code(settings, b"encryption_at_rest_mode").is_some() => {
                Err(Outcome::EncryptionAlreadySet.into())
            }
            (false, None) => Ok(Self::Alteration(caution)),
        }
    }
}

fn check_regions(Revision { old, new }: &Revision) -> Result<(), Outcome> {
    let priorities: BTreeMap<_, _> = new
        .regions
        .iter()
        .map(|region| (&region.datacenter, region.priority))
        .collect();
    let is_kept = |region: &Region| priorities.get(&region.datacenter) == Some(&region.priority);
    let active = new.regions.iter().filter(|region| region.is_active());
    match (old.regions.iter().all(is_kept), active.count()) {
        _ if old.usable_regions == new.usable_regions => Ok(()),
        (false, _) => Err(Outcome::RegionsChanged),
        (true, 2..) => Err(Outcome::SeveralActiveRegions),
        (true, _) => Ok(()),
    }
}

fn datacenter_of(key: &[u8]) -> Result<Option<Bytes>, Fault> {
    let mut reader = Reader::new(&key[DATACENTERS.len()..]);
    let [presence] = reader.array()?;
    match presence {
        PRESENT => reader.text().map(Bytes::copy_from_slice).map(Some),
        _ => Ok(None),
    }
}

async fn check_datacenters(
    surveyor: &impl Surveyor,
    transaction: &impl Transaction,
    deadline: &mut Deadline,
    new: &Blueprint,
) -> Result<(), Interruption> {
    let range = KeyRange::starting_with(DATACENTERS.into());
    let rows = transaction.properties(&range, surveyor.limits().rows);
    let rows = every(surveyor, deadline.allow(rows).await?)?;
    let known = rows.iter().map(|(key, _)| datacenter_of(key));
    let known = known.collect::<Result<BTreeSet<_>, Fault>>()?;
    let is_known = |region: &Region| known.contains(&Some(region.datacenter.clone()));
    new.regions
        .iter()
        .all(is_known)
        .then_some(())
        .ok_or(Outcome::DatacenterMissing.into())
}

async fn check_replicas(
    transaction: &impl Transaction,
    deadline: &mut Deadline,
    new: &Blueprint,
) -> Result<(), Interruption> {
    let active = new.regions.iter().filter(|region| region.is_active());
    let counts: Vec<_> = active
        .map(|region| transaction.property(&replicas_key(&region.datacenter)))
        .collect();
    let counts = deadline.allow(try_join_all(counts)).await?;
    counts
        .iter()
        .all(Option::is_some)
        .then_some(())
        .ok_or(Outcome::RegionNotReplicated.into())
}

async fn check_storage(
    surveyor: &impl Surveyor,
    deadline: &mut Deadline,
    listings: Operation<Rows>,
    new: &Blueprint,
    findings: &Findings,
) -> Result<(), Interruption> {
    let listings = every(surveyor, deadline.allow(listings).await?)?;
    let places = listings
        .iter()
        .map(|(_, listing)| surveyor.attribute(listing, b"dcid"));
    let places = places.collect::<Result<BTreeSet<_>, Fault>>()?;
    let is_strange = |place: &&Option<Bytes>| {
        let mut regions = new.regions.iter();
        !regions.any(|region| Some(&region.datacenter) == place.as_ref())
    };
    let strangers = places.iter().filter(is_strange).count();
    (strangers <= usize::from(findings.spanned_datacenters))
        .then_some(())
        .ok_or(Outcome::StorageElsewhere.into())
}

type Zones = BTreeSet<Option<Bytes>>;

fn zones<W: Worker>(workers: &[W]) -> BTreeMap<Option<Bytes>, Zones> {
    let suitable = workers.iter().filter(|worker| worker.suits_storage());
    suitable.fold(BTreeMap::new(), |mut zones, worker| {
        zones
            .entry(worker.attribute(b"dcid"))
            .or_insert_with(Zones::new)
            .insert(worker.attribute(b"zoneid"));
        zones
    })
}

fn has_enough_workers<W: Worker>(workers: &[W], new: &Blueprint) -> bool {
    let zones = zones(workers);
    let count = |datacenter: &Bytes| {
        let zones = zones.get(&Some(datacenter.clone()));
        zones.map_or(0, |zones| zones.len() as i64)
    };
    let suffices = |region: &Region| {
        let satellites: i64 = region.satellites.iter().map(count).sum();
        let needs_satellites = region.satellite_logs > 0 && region.is_active();
        count(&region.datacenter) >= i64::from(new.replicas)
            && (!needs_satellites || satellites >= i64::from(region.satellite_logs))
    };
    match new.regions.is_empty() {
        true => {
            let everywhere: BTreeSet<_> = zones.values().flatten().collect();
            everywhere.len() as i64 >= i64::from(new.replicas)
        }
        false => new.regions.iter().all(suffices),
    }
}

fn check_engine(Revision { old, new }: &Revision, findings: &mut Findings) -> Result<(), Outcome> {
    let is_other = old.engine != new.engine;
    let is_stalled = new.migration == Migration::GRADUAL && new.wiggle_speed == 0;
    match (is_other, new.migration) {
        (true, Migration::DISABLED) => Err(Outcome::MigrationDisabled),
        _ => {
            findings.needs_wiggle |= is_stalled;
            findings.is_experimental |=
                !is_stalled && is_other && new.engine == Engine::SHARDED_ROCKS_DB;
            Ok(())
        }
    }
}

async fn examine<S: Surveyor>(
    surveyor: &S,
    transaction: &impl Transaction,
    deadline: &mut Deadline,
    settings: &Settings,
    findings: &mut Findings,
) -> Result<(), Interruption> {
    let rows = surveyor.limits().rows;
    let stored = transaction.properties(&KeyRange::starting_with(PREFIX.into()), rows);
    let staffing = Eventual::launch({
        let (surveyor, transaction) = (surveyor.clone(), transaction.clone());
        async move { worker_properties(&surveyor, &transaction).await }
    });
    let stored = every(surveyor, deadline.allow(stored).await?)?;
    let revision = surveyor
        .revision(&stored, settings)?
        .ok_or(Outcome::Invalid)?;
    let Revision { old, new } = &revision;
    let is_mismatched = new.log_spread == Spread::AcrossDatacenters && !new.regions.is_empty();
    (!is_mismatched)
        .then_some(())
        .ok_or(Outcome::RegionsMismatched)?;
    findings.spanned_datacenters |= old.log_spread == Spread::AcrossDatacenters;
    check_regions(&revision)?;
    let servers = KeyRange::starting_with(SERVERS.into());
    let listings = match new.regions.is_empty() {
        true => transaction.scan(&servers, rows),
        false => transaction.properties(&servers, rows),
    };
    match (new.usable_regions, findings.spanned_datacenters) {
        (2, true) => check_datacenters(surveyor, transaction, deadline, new).await?,
        (2, false) => check_replicas(transaction, deadline, new).await?,
        _ => {}
    }
    if !new.regions.is_empty() {
        check_storage(surveyor, deadline, listings, new, findings).await?;
    }
    let workers = deadline.allow(staffing.into_future()).await?;
    has_enough_workers(&workers, new)
        .then_some(())
        .ok_or(Outcome::TooFewWorkers)?;
    check_engine(&revision, findings)?;
    match old.tenancy == new.tenancy {
        true => Ok(()),
        false => match transaction.property(REGISTRATION).await? {
            Some(_) => Err(Outcome::Registered.into()),
            None => Ok(()),
        },
    }
}

async fn restart_wiggles(
    surveyor: &impl Surveyor,
    transaction: &impl Transaction,
) -> Result<(), Fault> {
    let restart = async |key: &[u8]| {
        transaction.claim(Privilege::SystemKeys)?;
        transaction.claim(Privilege::LockAware)?;
        let stored = transaction.property(key).await?;
        let restarted = stored.map(|stored| surveyor.restarted_wiggle(&stored));
        restarted
            .transpose()?
            .iter()
            .try_for_each(|restarted| transaction.set(key, restarted))
    };
    let [primary, remote] = WIGGLES;
    restart(primary).await?;
    restart(remote).await
}

fn take_over_moves(transaction: &impl Transaction, mover: Uid) -> Result<(), Fault> {
    transaction.guard_reads(&KeyRange::single(MOVER.into()))?;
    transaction.set(MOVER, &mover.bytes())
}

impl Order {
    async fn carry_out(
        &self,
        surveyor: &impl Surveyor,
        transaction: &impl Transaction,
        deadline: &mut Deadline,
        findings: &mut Findings,
    ) -> Result<Outcome, Interruption> {
        OPERATOR
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        match &self.purpose {
            Purpose::Creation { holder, .. } => {
                transaction.claim(Privilege::Creation)?;
                transaction.guard_reads(&KeyRange::single(INITIAL_ID.into()))?;
                holder
                    .iter()
                    .try_for_each(|holder| lock::sign(transaction, *holder))?;
            }
            Purpose::Alteration(caution) => {
                if *caution == Caution::Checked {
                    examine(surveyor, transaction, deadline, &self.settings, findings).await?;
                }
                transaction.claim(Privilege::RiskyWrites)?;
                self.settings
                    .keys()
                    .take(1)
                    .try_for_each(|key| transaction.guard_reads(&KeyRange::single(key.clone())))?;
            }
        }
        self.settings
            .iter()
            .try_for_each(|(key, value)| transaction.set(key, value))?;
        let speed = self.settings.get(&mode::name(b"perpetual_storage_wiggle"));
        if let (Purpose::Alteration(_), Some(b"0")) = (&self.purpose, speed.map(|speed| &speed[..]))
        {
            restart_wiggles(surveyor, transaction).await?;
        }
        take_over_moves(transaction, self.mover)?;
        transaction.commit().await?;
        Ok(findings.outcome())
    }

    async fn creation(&self, transaction: &impl Transaction, id: &Bytes) -> Result<Outcome, Fault> {
        transaction.reset()?;
        let creator = persevere(transaction, OPERATOR, async |transaction| {
            transaction.property(INITIAL_ID).await
        })
        .await?;
        let engine = code(&self.settings, b"storage_engine").map(Engine);
        Ok(match (creator.as_ref() == Some(id), engine) {
            (false, _) => Outcome::AlreadyCreated,
            (true, Some(Engine::SHARDED_ROCKS_DB)) => Outcome::CreatedExperimental,
            (true, _) => Outcome::Created,
        })
    }

    async fn react(
        &self,
        transaction: &impl Transaction,
        fault: Fault,
    ) -> Result<Option<Outcome>, Fault> {
        match (&self.purpose, fault.code) {
            (
                Purpose::Creation { id, .. },
                ErrorCode::NOT_COMMITTED | ErrorCode::TRANSACTION_TOO_OLD,
            ) => self.creation(transaction, id).await.map(Some),
            _ => transaction.recover(fault).await.map(|()| None),
        }
    }

    async fn complete(
        &self,
        surveyor: &impl Surveyor,
        transaction: &impl Transaction,
        mut deadline: Deadline,
    ) -> Result<Outcome, Fault> {
        let mut findings = Findings::default();
        let mut settled = None;
        while settled.is_none() {
            let work = async {
                let done = self.carry_out(surveyor, transaction, &mut deadline, &mut findings);
                match done.await {
                    Ok(outcome) | Err(Interruption::Refused(outcome)) => Ok(outcome),
                    Err(Interruption::Failed(fault)) => Err(fault),
                }
            };
            settled = match Attempt::on(transaction).settle(work).await {
                Ok(outcome) => Some(outcome),
                Err(fault) => self.react(transaction, fault).await?,
            };
        }
        settled.ok_or_else(|| Fault::violated("a change is settled"))
    }
}

pub async fn change(
    surveyor: &impl Surveyor,
    transaction: &impl Transaction,
    mut settings: Settings,
    caution: Caution,
) -> Result<Outcome, Fault> {
    let purpose = match settings.is_empty() {
        true => Err(Outcome::NothingAsked.into()),
        false => Purpose::read(surveyor, &mut settings, caution),
    };
    match purpose {
        Err(Interruption::Refused(outcome)) => Ok(outcome),
        Err(Interruption::Failed(fault)) => Err(fault),
        Ok(purpose) => {
            let deadline = Deadline::set(surveyor);
            let order = Order {
                settings,
                purpose,
                mover: surveyor.unique_id(),
            };
            order.complete(surveyor, transaction, deadline).await
        }
    }
}

pub async fn change_to<'a, S: Surveyor + Clerk>(
    surveyor: &S,
    transaction: &impl Transaction,
    modes: impl IntoIterator<Item = &'a [u8]>,
    caution: Caution,
) -> Result<Outcome, Fault> {
    let mut settings = Settings::new();
    match mode::build(modes, &mut settings, surveyor)? {
        Ok(()) => change(surveyor, transaction, settings, caution).await,
        Err(complaint) => Ok(complaint.into()),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tuning {
    pub classes: BTreeMap<Address, Class>,
    pub replication: Option<Bytes>,
    pub logs: Plan,
    pub commit_proxies: Plan,
    pub grv_proxies: Plan,
    pub resolvers: Plan,
}

impl Tuning {
    fn counts(&self) -> impl Iterator<Item = (Bytes, String)> {
        let plans = [
            (&b"auto_logs"[..], self.logs),
            (b"auto_commit_proxies", self.commit_proxies),
            (b"auto_grv_proxies", self.grv_proxies),
            (b"auto_resolvers", self.resolvers),
        ];
        plans
            .into_iter()
            .filter(|(_, plan)| plan.automatic != plan.old)
            .map(|(name, plan)| (mode::name(name), plan.automatic.to_string()))
    }

    fn appoint<W: Worker>(
        &self,
        transaction: &impl Transaction,
        workers: &[W],
    ) -> Result<(), Fault> {
        let processes: BTreeMap<Address, Option<Bytes>> = workers
            .iter()
            .map(|worker| (worker.address(), worker.process()))
            .collect();
        self.classes.iter().try_for_each(|(address, class)| {
            let process = processes.get(address).cloned().flatten();
            let process = process.ok_or_else(|| Fault::violated("a tuned process is listed"))?;
            match class.source {
                Class::COMMAND_LINE => staff::forget_class(transaction, &process),
                _ => staff::set_class(transaction, &process, *class),
            }
        })
    }

    fn replication<S: Staff + Clerk>(&self, staff: &S) -> Result<Result<Settings, Outcome>, Fault> {
        let mut settings = Settings::new();
        let built = match &self.replication {
            None => Ok(()),
            Some(replication) => mode::build([&replication[..]], &mut settings, staff)?,
        };
        Ok(built.map(|()| settings).map_err(Outcome::from))
    }
}

pub async fn tune<S: Staff + Clerk>(
    staff: &S,
    transaction: &impl Transaction,
    tuning: &Tuning,
) -> Result<Outcome, Fault> {
    let mover = staff.unique_id();
    match tuning.classes.is_empty() {
        true => Ok(Outcome::Incomplete),
        false => {
            persevere(transaction, OPERATOR, async |transaction| {
                let workers = worker_properties(staff, transaction).await?;
                tuning.appoint(transaction, &workers)?;
                staff::renew_classes(staff, transaction)?;
                tuning
                    .counts()
                    .try_for_each(|(key, count)| transaction.set(&key, count.as_bytes()))?;
                match tuning.replication(staff)? {
                    Err(refusal) => Ok(refusal),
                    Ok(settings) => {
                        settings
                            .iter()
                            .try_for_each(|(key, value)| transaction.set(key, value))?;
                        take_over_moves(transaction, mover)?;
                        transaction.commit().await?;
                        Ok(Outcome::Changed)
                    }
                }
            })
            .await
        }
    }
}
