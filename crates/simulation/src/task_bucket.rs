use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::{Privilege, Row},
    file::{craft::FileCraft, depot::Shop},
    keys,
    replica::craft::ReplicaCraft,
    subspace::Subspace,
    task_bucket::{
        agent::{Activity, Agent, Work},
        bucket::{Access, Bucket, Limits, Parameters, Standing, Stock, Urgency, Validity},
        milestone::{Milestone, Milestones, Progress},
        task::{self, BLOCK, Description, FUTURE, PRIORITY, Priority, Task, VERSION, bind},
        workshop::{Craft, Tally, Workshop},
    },
    uid::Uid,
};
use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation, promise::Promised};
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::{FlowDatabase, FlowTransaction, RawDatabase, RawTransaction},
    file_backup::FlowDepot,
    flow::{Delivery, Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items, collected, flagged},
    replica::FlowMirror,
};

type RawTask = c_void;
pub type RawWorkshop = c_void;
type RawCraft = c_void;
type RawPoll = c_void;

#[repr(C)]
struct RawParameter {
    name: Items<u8>,
    value: Items<u8>,
}

impl From<RawParameter> for Row {
    fn from(parameter: RawParameter) -> Self {
        unsafe {
            Self {
                key: parameter.name.to_bytes(),
                value: parameter.value.to_bytes(),
            }
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_unique_id() -> Uid;
    fn crustacean_task_blank() -> *mut RawTask;
    fn crustacean_task_retain(task: *mut RawTask);
    fn crustacean_task_release(task: *mut RawTask);
    fn crustacean_task_key(task: *mut RawTask) -> Items<u8>;
    fn crustacean_task_deadline(task: *mut RawTask) -> i64;
    fn crustacean_task_postpone(task: *mut RawTask, deadline: i64);
    fn crustacean_task_claim(task: *mut RawTask, key: Items<u8>, deadline: i64);
    fn crustacean_task_find(task: *mut RawTask, name: Items<u8>, value: *mut Items<u8>) -> i32;
    fn crustacean_task_demand(task: *mut RawTask, name: Items<u8>) -> Items<u8>;
    fn crustacean_task_set(task: *mut RawTask, name: Items<u8>, value: Items<u8>);
    fn crustacean_task_parameters(task: *mut RawTask, parameters: Collector<RawParameter>);
    fn crustacean_task_hold(task: *mut RawTask) -> *mut RawOperation;
    fn crustacean_task_let_go(task: *mut RawTask);
    fn crustacean_task_workshop_drop(workshop: *mut RawWorkshop);
    fn crustacean_task_workshop_count(workshop: *mut RawWorkshop, tally: Tally);
    fn crustacean_task_workshop_publish(workshop: *mut RawWorkshop);
    fn crustacean_task_workshop_bucket(workshop: *mut RawWorkshop) -> RawBucket;
    fn crustacean_task_workshop_milestones(workshop: *mut RawWorkshop) -> RawMilestones;
    fn crustacean_task_craft(kind: Items<u8>) -> *mut RawCraft;
    fn crustacean_task_craft_drop(craft: *mut RawCraft);
    fn crustacean_task_craft_execute(
        craft: *mut RawCraft,
        workshop: *mut RawWorkshop,
        database: *mut RawDatabase,
        task: *mut RawTask,
    ) -> *mut RawOperation;
    fn crustacean_task_craft_finish(
        craft: *mut RawCraft,
        workshop: *mut RawWorkshop,
        transaction: *mut RawTransaction,
        task: *mut RawTask,
    ) -> *mut RawOperation;
    fn crustacean_task_craft_blame(
        craft: *mut RawCraft,
        database: *mut RawDatabase,
        task: *mut RawTask,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_task_poll_seconds(poll: *const RawPoll) -> f64;
    fn crustacean_task_poll_drop(poll: *mut RawPoll);
}

struct Retained(*mut RawTask);

impl Drop for Retained {
    fn drop(&mut self) {
        unsafe { crustacean_task_release(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowTask(Rc<Retained>);

impl FlowTask {
    fn received(task: *mut RawTask) -> Self {
        Self(Rc::new(Retained(task)))
    }

    unsafe fn retained(task: *mut RawTask) -> Self {
        unsafe { crustacean_task_retain(task) };
        Self::received(task)
    }

    fn raw(&self) -> *mut RawTask {
        self.0.0
    }
}

pub struct Held(FlowTask);

impl Drop for Held {
    fn drop(&mut self) {
        unsafe { crustacean_task_let_go(self.0.raw()) };
    }
}

impl Task for FlowTask {
    type Hold = Held;

    fn key(&self) -> Bytes {
        unsafe { crustacean_task_key(self.raw()).to_bytes() }
    }

    fn deadline(&self) -> Version {
        Version(unsafe { crustacean_task_deadline(self.raw()) })
    }

    fn postpone(&self, deadline: Version) {
        unsafe { crustacean_task_postpone(self.raw(), deadline.0) };
    }

    fn claim(&self, key: &Bytes, deadline: Version) {
        unsafe { crustacean_task_claim(self.raw(), key.as_ref().into(), deadline.0) };
    }

    fn find(&self, name: &[u8]) -> Option<Bytes> {
        let mut value = Items::from(None);
        let found = unsafe { crustacean_task_find(self.raw(), name.into(), &mut value) };
        flagged(found, Some(()), None).map(|()| unsafe { value.to_bytes() })
    }

    fn demand(&self, name: &[u8]) -> Bytes {
        unsafe { crustacean_task_demand(self.raw(), name.into()).to_bytes() }
    }

    fn set(&self, name: &[u8], value: &[u8]) {
        unsafe { crustacean_task_set(self.raw(), name.into(), value.into()) };
    }

    fn parameters(&self) -> Vec<Row> {
        collected(|parameters| unsafe { crustacean_task_parameters(self.raw(), parameters) })
    }

    fn hold(&self) -> Operation<Held> {
        let task = self.clone();
        finished(unsafe { crustacean_task_hold(self.raw()) })
            .map_ok(|()| Held(task))
            .boxed_local()
    }
}

struct Owned(*mut RawWorkshop);

impl Drop for Owned {
    fn drop(&mut self) {
        unsafe { crustacean_task_workshop_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowWorkshop {
    host: FlowHost,
    owned: Rc<Owned>,
    row_limit: usize,
}

impl FlowWorkshop {
    pub fn raw(&self) -> *mut RawWorkshop {
        self.owned.0
    }

    pub fn bucket(&self) -> Bucket {
        let bucket = unsafe { crustacean_task_workshop_bucket(self.raw()) };
        unsafe { bucket.open() }.1
    }

    pub fn milestones(&self) -> Milestones {
        let milestones = unsafe { crustacean_task_workshop_milestones(self.raw()) };
        unsafe { milestones.open() }.1
    }
}

pub enum FlowCraft {
    Upstream(UpstreamCraft),
    File(PortedCraft),
    Replica(PortedReplicaCraft),
}

pub struct PortedCraft {
    craft: FileCraft,
    shop: Shop<FlowDepot>,
}

pub struct PortedReplicaCraft {
    craft: ReplicaCraft,
    shop: Shop<FlowMirror>,
}

pub struct UpstreamCraft {
    craft: *mut RawCraft,
    workshop: FlowWorkshop,
}

impl Drop for UpstreamCraft {
    fn drop(&mut self) {
        unsafe { crustacean_task_craft_drop(self.craft) };
    }
}

impl Workshop for FlowWorkshop {
    type Host = FlowHost;
    type Database = FlowDatabase;
    type Task = FlowTask;
    type Craft = FlowCraft;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn unique_id(&self) -> Uid {
        unsafe { crustacean_unique_id() }
    }

    fn row_limit(&self) -> usize {
        self.row_limit
    }

    fn blank_task(&self) -> FlowTask {
        FlowTask::received(unsafe { crustacean_task_blank() })
    }

    fn craft(&self, kind: Option<&Bytes>) -> Result<Option<FlowCraft>, Fault> {
        let file = kind.and_then(|kind| FileCraft::named(kind));
        let replica = kind.and_then(|kind| ReplicaCraft::named(kind));
        Ok(match (file, replica) {
            (Some(craft), _) => Some(FlowCraft::File(PortedCraft {
                craft,
                shop: FlowDepot::open(self.clone()),
            })),
            (None, Some(craft)) => Some(FlowCraft::Replica(PortedReplicaCraft {
                craft,
                shop: FlowMirror::open(self.clone()),
            })),
            (None, None) => {
                let craft = kind.map_or(std::ptr::null_mut(), |kind| unsafe {
                    crustacean_task_craft(kind.as_ref().into())
                });
                (!craft.is_null()).then(|| {
                    FlowCraft::Upstream(UpstreamCraft {
                        craft,
                        workshop: self.clone(),
                    })
                })
            }
        })
    }

    fn count(&self, tally: Tally) {
        unsafe { crustacean_task_workshop_count(self.raw(), tally) };
    }

    fn publish_tallies(&self) {
        unsafe { crustacean_task_workshop_publish(self.raw()) };
    }
}

impl<W: Workshop<Database = FlowDatabase, Task = FlowTask>> Craft<W> for FlowCraft {
    fn execute(&self, database: &FlowDatabase, task: &FlowTask) -> Operation<()> {
        match self {
            Self::Upstream(upstream) => upstream.execute(database, task),
            Self::File(PortedCraft { craft, shop }) => {
                craft.execute(shop.clone(), database.clone(), task.clone())
            }
            Self::Replica(PortedReplicaCraft { craft, shop }) => {
                craft.execute(shop.clone(), database.clone(), task.clone())
            }
        }
    }

    fn finish(&self, transaction: &FlowTransaction, task: &FlowTask) -> Operation<()> {
        match self {
            Self::Upstream(upstream) => upstream.finish(transaction, task),
            Self::File(PortedCraft { craft, shop }) => {
                craft.finish(shop.clone(), transaction.clone(), task.clone())
            }
            Self::Replica(PortedReplicaCraft { craft, shop }) => {
                craft.finish(shop.clone(), transaction.clone(), task.clone())
            }
        }
    }

    fn blame(&self, database: &FlowDatabase, task: &FlowTask, fault: Fault) -> Operation<()> {
        match self {
            Self::Upstream(upstream) => upstream.blame(database, task, fault),
            Self::File(PortedCraft { craft, shop }) => {
                craft.blame(shop.clone(), database.clone(), task.clone(), fault)
            }
            Self::Replica(_) => Promised::settled(Ok(())).boxed_local(),
        }
    }
}

impl UpstreamCraft {
    fn execute(&self, database: &FlowDatabase, task: &FlowTask) -> Operation<()> {
        finished(unsafe {
            crustacean_task_craft_execute(
                self.craft,
                self.workshop.raw(),
                database.raw(),
                task.raw(),
            )
        })
    }

    fn finish(&self, transaction: &FlowTransaction, task: &FlowTask) -> Operation<()> {
        finished(unsafe {
            crustacean_task_craft_finish(
                self.craft,
                self.workshop.raw(),
                transaction.raw(),
                task.raw(),
            )
        })
    }

    fn blame(&self, database: &FlowDatabase, task: &FlowTask, fault: Fault) -> Operation<()> {
        finished(unsafe {
            crustacean_task_craft_blame(self.craft, database.raw(), task.raw(), fault.into())
        })
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
struct RawAccess {
    system_keys: i32,
    lock_aware: i32,
}

impl From<RawAccess> for Access {
    fn from(access: RawAccess) -> Self {
        let system_keys = flagged(access.system_keys, Some(Privilege::SystemKeys), None);
        let lock_aware = flagged(access.lock_aware, Some(Privilege::LockAware), None);
        Self(system_keys.into_iter().chain(lock_aware).collect())
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
struct RawLimits {
    timeout_check_odds: f64,
    timeout_jitter_offset: f64,
    timeout_jitter_range: f64,
    activity_check_seconds: f64,
    versions_per_second: i64,
    highest_priority: u32,
    timeout_versions: u32,
    activity_checks: i32,
    requeued_keys: i32,
}

impl From<RawLimits> for Limits {
    fn from(limits: RawLimits) -> Self {
        Self {
            highest_priority: Priority(limits.highest_priority),
            timeout_versions: limits.timeout_versions,
            timeout_check_odds: limits.timeout_check_odds,
            timeout_jitter_offset: limits.timeout_jitter_offset,
            timeout_jitter_range: limits.timeout_jitter_range,
            activity_check_seconds: limits.activity_check_seconds,
            activity_checks: limits.activity_checks,
            requeued_keys: limits.requeued_keys,
            versions_per_second: limits.versions_per_second,
        }
    }
}

#[repr(C)]
pub struct RawOffice {
    workshop: *mut RawWorkshop,
    row_limit: i64,
}

impl RawOffice {
    unsafe fn to_workshop(&self) -> FlowWorkshop {
        FlowWorkshop {
            host: FlowHost { id: [0; 2] },
            owned: Rc::new(Owned(self.workshop)),
            row_limit: self.row_limit as usize,
        }
    }
}

#[repr(C)]
pub struct RawBucket {
    office: RawOffice,
    space: Items<u8>,
    access: RawAccess,
    background: i32,
    limits: RawLimits,
}

impl RawBucket {
    unsafe fn to_bucket(&self) -> Bucket {
        Bucket {
            space: Subspace::starting_with(unsafe { self.space.to_bytes() }),
            access: self.access.into(),
            urgency: flagged(self.background, Urgency::Background, Urgency::Usual),
            limits: self.limits.into(),
        }
    }

    pub unsafe fn open(&self) -> (FlowWorkshop, Bucket) {
        unsafe { (self.office.to_workshop(), self.to_bucket()) }
    }

    unsafe fn agent(&self, database: NonNull<RawDatabase>) -> Agent<FlowWorkshop> {
        let (workshop, bucket) = unsafe { self.open() };
        Agent {
            workshop,
            bucket: Rc::new(bucket),
            database: unsafe { FlowDatabase::retained(database) },
        }
    }
}

#[repr(C)]
pub struct RawMilestones {
    office: RawOffice,
    space: Items<u8>,
    access: RawAccess,
}

impl RawMilestones {
    unsafe fn open(&self) -> (FlowWorkshop, Milestones) {
        let milestones = Milestones {
            space: Subspace::starting_with(unsafe { self.space.to_bytes() }),
            access: self.access.into(),
        };
        (unsafe { self.office.to_workshop() }, milestones)
    }

    unsafe fn find(&self, key: Items<u8>) -> (FlowWorkshop, Milestone) {
        let (workshop, milestones) = unsafe { self.open() };
        (workshop, milestones.find(unsafe { key.to_bytes() }))
    }
}

struct Poll(*mut RawPoll);

impl Poll {
    fn seconds(&self) -> f64 {
        unsafe { crustacean_task_poll_seconds(self.0) }
    }
}

impl Drop for Poll {
    fn drop(&mut self) {
        unsafe { crustacean_task_poll_drop(self.0) };
    }
}

pub struct Taken(Option<FlowTask>);

impl Delivery for Taken {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        self.0.map_or(0, |task| {
            unsafe { crustacean_task_retain(task.raw()) };
            task.raw() as u64
        })
    }
}

impl Delivery for Work {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        match self {
            Self::Done => 1,
            Self::Nothing => 0,
        }
    }
}

impl Delivery for Activity {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        match self {
            Self::Active => 1,
            Self::Idle => 0,
        }
    }
}

impl Delivery for Stock {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        match self {
            Self::Empty => 1,
            Self::Filled => 0,
        }
    }
}

impl Delivery for Standing {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        match self {
            Self::Finished => 1,
            Self::Running => 0,
        }
    }
}

impl Delivery for Validity {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        match self {
            Self::Valid => 1,
            Self::Invalid => 0,
        }
    }
}

impl Delivery for Progress {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        match self {
            Self::Reached => 1,
            Self::Blocked => 0,
        }
    }
}

struct Count(i64);

impl Delivery for Count {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        self.0 as u64
    }
}

unsafe fn hand_back(created: Result<Bytes, Fault>, key: *mut u8) -> Outcome {
    let copied = created
        .map(|created| unsafe { key.copy_from_nonoverlapping(created.as_ptr(), created.len()) });
    copied.into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_describe(
    task: *mut RawTask,
    kind: Items<u8>,
    version: u32,
    done: Items<u8>,
    priority: u32,
    highest_priority: u32,
) {
    let (kind, done) = unsafe { (kind.to_bytes(), done.to_bytes()) };
    let description = Description {
        kind: &kind,
        version,
        done: &done,
        priority: Priority(priority).limited(Priority(highest_priority)),
    };
    description.describe(&unsafe { FlowTask::retained(task) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_version(task: *mut RawTask) -> Outcome {
    let stored = unsafe { FlowTask::retained(task) }.find(VERSION);
    task::version(&FlowHost { id: [0; 2] }, stored.as_ref())
        .map(u64::from)
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_priority(
    task: *mut RawTask,
    highest_priority: u32,
) -> Outcome {
    let stored = unsafe { FlowTask::retained(task) }.find(PRIORITY);
    Priority::stored(stored.as_ref(), Priority(highest_priority))
        .map(|Priority(priority)| u64::from(priority))
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_bind(
    task: *mut RawTask,
    key: Items<u8>,
    value: Items<u8>,
) {
    let (key, value) = unsafe { (key.to_bytes(), value.to_bytes()) };
    bind(&unsafe { FlowTask::retained(task) }, &key, &value);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_bucket_add(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    task: *mut RawTask,
    key: *mut u8,
) -> Outcome {
    let (workshop, bucket) = unsafe { bucket.open() };
    let transaction = FlowTransaction::received(transaction);
    let task = unsafe { FlowTask::retained(task) };
    unsafe { hand_back(bucket.add(&workshop, &transaction, &task), key) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_bucket_finish(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    task: *mut RawTask,
) -> Outcome {
    let (_workshop, bucket) = unsafe { bucket.open() };
    let task = unsafe { FlowTask::retained(task) };
    bucket
        .finish(&FlowTransaction::received(transaction), &task)
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_bucket_clear(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
) -> Outcome {
    let (_workshop, bucket) = unsafe { bucket.open() };
    bucket.clear(&FlowTransaction::received(transaction)).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_bucket_pause(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
) -> Outcome {
    let (_workshop, bucket) = unsafe { bucket.open() };
    bucket.pause(&FlowTransaction::received(transaction)).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_bucket_resume(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
) -> Outcome {
    let (_workshop, bucket) = unsafe { bucket.open() };
    bucket
        .resume(&FlowTransaction::received(transaction))
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_bucket_add_validated(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    task: *mut RawTask,
    validation_key: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let (workshop, bucket) = unsafe { bucket.open() };
    let transaction = FlowTransaction::received(transaction);
    let task = unsafe { FlowTask::retained(task) };
    let validation_key = unsafe { validation_key.to_bytes() };
    completion.run(async move {
        bucket
            .add_validated(&workshop, &transaction, &task, &validation_key)
            .await
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_bucket_claim_one(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    completion: RawCompletion,
) -> u64 {
    let (workshop, bucket) = unsafe { bucket.open() };
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move { bucket.claim_one(&workshop, &transaction).await.map(Taken) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_bucket_stock(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    completion: RawCompletion,
) -> u64 {
    let (workshop, bucket) = unsafe { bucket.open() };
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move {
        let stock = bucket.stock(&transaction).await;
        drop(workshop);
        stock
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_bucket_count(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    completion: RawCompletion,
) -> u64 {
    let (workshop, bucket) = unsafe { bucket.open() };
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move {
        let count = bucket.task_count(&transaction).await.map(Count);
        drop(workshop);
        count
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_bucket_standing(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    task: *mut RawTask,
    completion: RawCompletion,
) -> u64 {
    let (workshop, bucket) = unsafe { bucket.open() };
    let transaction = FlowTransaction::received(transaction);
    let task = unsafe { FlowTask::retained(task) };
    completion.run(async move {
        let standing = bucket.standing(&transaction, &task).await;
        drop(workshop);
        standing
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_bucket_verify(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    task: *mut RawTask,
    completion: RawCompletion,
) -> u64 {
    let (workshop, bucket) = unsafe { bucket.open() };
    let transaction = FlowTransaction::received(transaction);
    let task = unsafe { FlowTask::retained(task) };
    completion.run(async move { bucket.verify(workshop.host(), &transaction, &task).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_bucket_extend(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    task: *mut RawTask,
    updated: i32,
    requested: i64,
    completion: RawCompletion,
) -> u64 {
    let (workshop, bucket) = unsafe { bucket.open() };
    let transaction = FlowTransaction::received(transaction);
    let task = unsafe { FlowTask::retained(task) };
    let parameters = flagged(updated, Parameters::Updated, Parameters::Kept);
    let requested = Some(Version(requested)).filter(|requested| *requested != keys::INVALID);
    completion.run(async move {
        bucket
            .extend(&workshop, &transaction, &task, parameters, requested)
            .await
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_agent_work(
    bucket: RawBucket,
    database: NonNull<RawDatabase>,
    poll: *mut RawPoll,
    limit: i32,
    completion: RawCompletion,
) -> u64 {
    let poll = Poll(poll);
    let agent = unsafe { bucket.agent(database) };
    completion.run(agent.work(move || poll.seconds(), limit as usize))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_agent_work_once(
    bucket: RawBucket,
    database: NonNull<RawDatabase>,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { bucket.agent(database) }.work_once())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_agent_perform(
    bucket: RawBucket,
    database: NonNull<RawDatabase>,
    task: *mut RawTask,
    completion: RawCompletion,
) -> u64 {
    let task = unsafe { FlowTask::retained(task) };
    completion.run(unsafe { bucket.agent(database) }.perform(task))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_task_agent_check_activity(
    bucket: RawBucket,
    database: NonNull<RawDatabase>,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { bucket.agent(database) }.check_activity())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_milestones_clear(
    milestones: RawMilestones,
    transaction: *mut RawTransaction,
) -> Outcome {
    let (_workshop, milestones) = unsafe { milestones.open() };
    milestones
        .clear(&FlowTransaction::received(transaction))
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_milestones_create(
    milestones: RawMilestones,
    transaction: *mut RawTransaction,
    key: *mut u8,
) -> Outcome {
    let (workshop, milestones) = unsafe { milestones.open() };
    let created = milestones
        .create(&workshop, &FlowTransaction::received(transaction))
        .map(|milestone| milestone.key().clone());
    unsafe { hand_back(created, key) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_milestones_stock(
    milestones: RawMilestones,
    transaction: *mut RawTransaction,
    completion: RawCompletion,
) -> u64 {
    let (workshop, milestones) = unsafe { milestones.open() };
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move {
        let stock = milestones.stock(&transaction).await;
        drop(workshop);
        stock
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_milestone_block(
    milestones: RawMilestones,
    key: Items<u8>,
    transaction: *mut RawTransaction,
    block: Items<u8>,
) -> Outcome {
    let (_workshop, milestone) = unsafe { milestones.find(key) };
    let block = unsafe { block.to_bytes() };
    milestone
        .block(&FlowTransaction::received(transaction), block)
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_milestone_progress(
    milestones: RawMilestones,
    key: Items<u8>,
    transaction: *mut RawTransaction,
    completion: RawCompletion,
) -> u64 {
    let (workshop, milestone) = unsafe { milestones.find(key) };
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move {
        let progress = milestone.progress(&transaction).await;
        drop(workshop);
        progress
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_milestone_reach(
    milestones: RawMilestones,
    key: Items<u8>,
    transaction: *mut RawTransaction,
    completion: RawCompletion,
) -> u64 {
    let (workshop, milestone) = unsafe { milestones.find(key) };
    completion.run(milestone.reach(workshop, FlowTransaction::received(transaction)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_milestone_perform_all(
    milestones: RawMilestones,
    key: Items<u8>,
    transaction: *mut RawTransaction,
    completion: RawCompletion,
) -> u64 {
    let (workshop, milestone) = unsafe { milestones.find(key) };
    completion.run(milestone.perform_all(workshop, FlowTransaction::received(transaction)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_milestone_react(
    milestones: RawMilestones,
    key: Items<u8>,
    transaction: *mut RawTransaction,
    task: *mut RawTask,
    completion: RawCompletion,
) -> u64 {
    let (workshop, milestone) = unsafe { milestones.find(key) };
    let transaction = FlowTransaction::received(transaction);
    let task = unsafe { FlowTask::retained(task) };
    completion.run(milestone.react(workshop, transaction, task))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_milestone_react_by_adding(
    milestones: RawMilestones,
    key: Items<u8>,
    transaction: *mut RawTransaction,
    task: *mut RawTask,
    completion: RawCompletion,
) -> u64 {
    let (workshop, milestone) = unsafe { milestones.find(key) };
    let transaction = FlowTransaction::received(transaction);
    let task = unsafe { FlowTask::retained(task) };
    completion.run(milestone.react_by_adding(workshop, transaction, task))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_milestone_react_by_adding_validated(
    milestones: RawMilestones,
    key: Items<u8>,
    transaction: *mut RawTransaction,
    task: *mut RawTask,
    validation_key: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let (workshop, milestone) = unsafe { milestones.find(key) };
    let transaction = FlowTransaction::received(transaction);
    let task = unsafe { FlowTask::retained(task) };
    let validation_key = unsafe { validation_key.to_bytes() };
    completion.run(milestone.react_by_adding_validated(workshop, transaction, task, validation_key))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_milestone_unblock(
    milestones: RawMilestones,
    transaction: *mut RawTransaction,
    task: *mut RawTask,
    completion: RawCompletion,
) -> u64 {
    let (workshop, milestones) = unsafe { milestones.open() };
    let task = unsafe { FlowTask::retained(task) };
    let milestone = milestones.find(task.demand(FUTURE));
    let transaction = FlowTransaction::received(transaction);
    completion.run(milestone.unblock(workshop, transaction, task.demand(BLOCK)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_milestone_join(
    milestones: RawMilestones,
    key: Items<u8>,
    transaction: *mut RawTransaction,
    others: Items<Items<u8>>,
    completion: RawCompletion,
) -> u64 {
    let (workshop, milestones) = unsafe { milestones.open() };
    let milestone = milestones.find(unsafe { key.to_bytes() });
    let others = unsafe { others.as_slice() }
        .iter()
        .map(|other| milestones.find(unsafe { other.to_bytes() }))
        .collect();
    completion.run(milestone.join(workshop, FlowTransaction::received(transaction), others))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_milestone_joined(
    milestones: RawMilestones,
    key: Items<u8>,
    transaction: *mut RawTransaction,
    completion: RawCompletion,
) -> u64 {
    let (workshop, milestones) = unsafe { milestones.open() };
    let milestone = milestones.find(unsafe { key.to_bytes() });
    let transaction = FlowTransaction::received(transaction);
    completion.run(milestone.joined(milestones, workshop, transaction))
}
