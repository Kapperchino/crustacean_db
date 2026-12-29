use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ffi::CStr,
    ops::ControlFlow,
    rc::{Rc, Weak},
};

use bytes::Bytes;
use crustacean_core::key::{KeyRange, successor};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::{Host, Setting},
    last_first::gathered,
    notified::Notified,
    priority::Priority,
    promise::Promised,
    trigger::Trigger,
};
use futures::{FutureExt, future::try_join_all};

use super::{
    asset::Asset,
    duty::{Complaint, Duty, Mailbox, Shift, serve},
    role::{
        Counters, Novelty, Reply, Role, RoleKnobs, Stage, Surroundings, Tenure, Title,
        answer_heartbeat,
    },
    staging::{Observer, Staging, Update, Write, WriteBatch},
};
use crate::{
    actor::Actor,
    change::{Change, Kind},
    database::{Attempt, Database, Dialect, Privilege, Transaction},
    messages::Moment,
    slot::Slot,
    trace::{Bounds, blame, unsigned},
    uid::Uid,
};

const MEGABYTE: f64 = 1024.0 * 1024.0;
const RATE_SECONDS: f64 = 5.0;
const LONG_DELAY_SECONDS: f64 = 5.0;
const DUMMY_VALUE: &[u8] = b"0";
const UNPLANNED: f64 = -1.0;
const ENDLESS: i64 = 10_000_000;
const PRIVILEGES: [Privilege; 2] = [Privilege::SystemKeys, Privilege::LockAware];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Persistence {
    Stored,
    Skipped,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Knobs {
    pub role: RoleKnobs,
    pub transaction_bytes: f64,
    pub transaction_clears: f64,
    pub transaction_retries: i64,
    pub transaction_delay_seconds: f64,
    pub fetched_keys: i64,
    pub initial_write_megabytes: f64,
    pub atomic_weight: i64,
    pub traced_requests: i64,
    pub longest_value: i64,
    pub persistence: Persistence,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Uninitialized,
    Initialized,
    Receiving,
    Writing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tally {
    ReceivedBytes,
    ReceivedWeightedBytes,
    ReceivedMutations,
    ReceivedAtomicOps,
    AppliedBytes,
    AppliedWeightedBytes,
    AppliedMutations,
    AppliedAtomicOps,
    AppliedTransactions,
    AppliedRetries,
    FetchedKeys,
    FetchTransactions,
    FetchRetries,
    ClearOps,
    ClearTransactions,
}

#[derive(Clone, Debug)]
pub struct Delivered {
    pub at: Moment,
    pub change: Change,
    pub bytes: i64,
}

pub struct Shipment {
    pub batch: i32,
    pub asset: Asset,
    pub index: i64,
    pub changes: Vec<Delivered>,
    pub contents: Contents,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Contents {
    Logged,
    Rows,
}

impl Shipment {
    fn describe(&self) -> Bytes {
        let opening = format!(
            "VersionBatchIndex:{} msgIndex:{} isRangeFile:{} versionedMutations.size:{} RestoreAsset:",
            self.batch,
            self.index,
            self.contents as i32,
            self.changes.len()
        );
        [opening.as_bytes(), &self.asset.describe()].concat().into()
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Traffic {
    received: f64,
    applied: f64,
    planned: f64,
    in_flight: f64,
    target_megabytes: f64,
}

impl Traffic {
    fn has_room(&self) -> bool {
        self.in_flight < self.target_megabytes * 1024.0 * 1024.0
    }

    fn remaining_megabytes(&self) -> f64 {
        match self.planned > 0.0 {
            true => (self.planned - self.applied).max(0.0) / 1024.0 / 1024.0,
            false => self.received / 1024.0 / 1024.0,
        }
    }
}

pub struct Batch<C> {
    counters: C,
    staging: RefCell<Staging>,
    processed: RefCell<BTreeMap<Asset, Rc<Notified<i64>>>>,
    phase: Cell<Phase>,
    requests: Cell<i64>,
    traffic: Cell<Traffic>,
    drained: Trigger,
    writer: RefCell<Option<Actor<()>>>,
    tracer: RefCell<Option<Actor<()>>>,
}

impl<C> Stage for Batch<C> {
    fn phase(&self) -> i32 {
        self.phase.get() as i32
    }
}

impl<C: Counters> Batch<C> {
    fn new(counters: C, target_megabytes: f64) -> Self {
        Self {
            counters,
            staging: RefCell::default(),
            processed: RefCell::default(),
            phase: Cell::new(Phase::Initialized),
            requests: Cell::new(0),
            traffic: Cell::new(Traffic {
                received: 0.0,
                applied: 0.0,
                planned: UNPLANNED,
                in_flight: 0.0,
                target_megabytes,
            }),
            drained: Trigger::default(),
            writer: RefCell::default(),
            tracer: RefCell::default(),
        }
    }

    fn count(&self, tally: Tally, amount: i64) {
        self.counters.add(tally as usize, amount);
    }

    fn adjust(&self, adjustment: impl FnOnce(&mut Traffic)) {
        let mut traffic = self.traffic.get();
        adjustment(&mut traffic);
        self.traffic.set(traffic);
    }

    fn processed(&self, asset: &Asset) -> Rc<Notified<i64>> {
        let mut processed = self.processed.borrow_mut();
        processed
            .entry(asset.clone())
            .or_insert_with(|| Rc::new(Notified::new(0)))
            .clone()
    }

    fn trace(&self, tracer: Actor<()>) {
        let replaced = self.tracer.replace(Some(tracer));
        drop(replaced);
    }
}

type ApplierRole<E> = Role<E, Batch<<E as Surroundings>::Counters>>;

pub struct Applier<E: Surroundings> {
    role: Rc<ApplierRole<E>>,
    knobs: Knobs,
}

impl<E: Surroundings> Clone for Applier<E> {
    fn clone(&self) -> Self {
        Self {
            role: self.role.clone(),
            knobs: self.knobs,
        }
    }
}

pub enum ApplierLetter {
    Heartbeat(Reply<Novelty>),
    Ship(Result<Shipment, Fault>, Reply<Novelty>),
    Write(i32, Reply<Novelty>),
    Rate(Rate),
    Initialize(i32, Reply<Novelty>),
    Finish(Tenure, Reply<Novelty>),
}

pub struct Rate {
    pub batch: i32,
    pub megabytes: f64,
    pub reply: Reply<f64>,
}

impl<E: Surroundings> Duty for Applier<E> {
    type Letter = ApplierLetter;

    fn topic(letter: &ApplierLetter) -> &'static str {
        match letter {
            ApplierLetter::Heartbeat(_) => "heartbeat",
            ApplierLetter::Ship(..) => "sendMutationVector",
            ApplierLetter::Write(..) => "applyToDB",
            ApplierLetter::Rate(_) => "updateRate",
            ApplierLetter::Initialize(..) => "initVersionBatch",
            ApplierLetter::Finish(..) => "finishRestore",
        }
    }

    fn handle(&self, letter: ApplierLetter, crew: &Crew) -> Result<Shift, Fault> {
        let mut shift = Shift::Working;
        match letter {
            ApplierLetter::Heartbeat(reply) => crew.add(self.clone().answer_heartbeat(reply)),
            ApplierLetter::Ship(shipment, reply) => {
                let applier = self.clone();
                crew.add(async move { applier.receive(shipment?, reply).await });
            }
            ApplierLetter::Write(batch, reply) => crew.add(self.clone().write(batch, reply)),
            ApplierLetter::Rate(rate) => {
                self.adjust_rate(rate.batch, rate.megabytes, rate.reply)?;
            }
            ApplierLetter::Initialize(batch, reply) => {
                crew.add(self.clone().initialize(batch, reply));
            }
            ApplierLetter::Finish(tenure, reply) => {
                crew.dismiss();
                self.finish(tenure, reply);
                shift = tenure.into();
            }
        }
        Ok(shift)
    }

    fn depart(&self) {
        self.role
            .host()
            .report(Event::info(c"RestoreApplierCoreExitRole"));
    }

    fn complain(&self, complaint: Complaint) {
        let event = Event::new(complaint.severity(), c"FastRestoreApplierError");
        self.role.host().report(complaint.attach(event));
    }
}

struct Writing<E: Surroundings> {
    surroundings: E,
    batch: Rc<Batch<E::Counters>>,
    number: i32,
    knobs: Knobs,
}

impl<E: Surroundings> Clone for Writing<E> {
    fn clone(&self) -> Self {
        Self {
            surroundings: self.surroundings.clone(),
            batch: self.batch.clone(),
            number: self.number,
            knobs: self.knobs,
        }
    }
}

impl<E: Surroundings> Applier<E> {
    pub fn new(surroundings: E, id: Uid, knobs: Knobs) -> Self {
        Self {
            role: Rc::new(Role::new(surroundings, id, Title::Applier, knobs.role)),
            knobs,
        }
    }

    pub async fn serve(self, mail: impl Mailbox<Letter = ApplierLetter>) -> Result<(), Fault> {
        let crew = Crew::default();
        crew.add(self.role.clone().refresh_usage());
        crew.add(self.role.clone().report_usage());
        crew.add(self.role.clone().report_progress());
        serve(self, mail, crew).await
    }

    async fn answer_heartbeat(self, reply: Reply<Novelty>) -> Result<(), Fault> {
        answer_heartbeat(self.role.host(), reply).await
    }

    pub async fn initialize(self, batch: i32, reply: Reply<Novelty>) -> Result<(), Fault> {
        let megabytes = self.knobs.initial_write_megabytes;
        let create = |role: &ApplierRole<E>| {
            role.host().report(
                Event::info(c"FastRestoreApplierInitVersionBatch")
                    .detail(c"BatchIndex", i64::from(batch)),
            );
            let created = Batch::new(role.surroundings.counters(batch), megabytes);
            role.host().report(
                unsigned(Severity::Info, c"FastRestoreApplierMetricsCreated")
                    .detail(c"Node", role.id),
            );
            created
        };
        self.role.initialize(batch, create, reply).await
    }

    pub fn finish(&self, tenure: Tenure, reply: Reply<Novelty>) {
        self.role.finish(tenure, reply);
    }

    pub async fn receive(self, shipment: Shipment, reply: Reply<Novelty>) -> Result<(), Fault> {
        match shipment.batch <= self.role.finished_batch() {
            true => self.refuse(&shipment, reply),
            false => self.accept(shipment, reply).await,
        }
    }

    fn refuse(&self, shipment: &Shipment, reply: Reply<Novelty>) -> Result<(), Fault> {
        let host = self.role.host();
        let kind = c"FastRestoreApplierRestoreSendVersionedMutationsRequestTooLate";
        host.report(
            unsigned(Severity::Warning, kind)
                .detail(c"RequestBatchIndex", i64::from(shipment.batch))
                .detail(c"FinishedBatchIndex", i64::from(self.role.finished_batch())),
        );
        reply(Novelty::Repeated);
        match host.setting() {
            Setting::Simulated => Err(Fault::violated(
                "no simulated shipment is for a finished batch",
            )),
            _ => Ok(()),
        }
    }

    async fn accept(&self, shipment: Shipment, reply: Reply<Novelty>) -> Result<(), Fault> {
        let host = self.role.host();
        let batch = self
            .role
            .batch(shipment.batch)
            .ok_or_else(|| Fault::violated("a shipment has an open batch"))?;
        let processed = batch.processed(&shipment.asset);
        batch.requests.set(batch.requests.get() + 1);
        let severity = match batch.requests.get() % self.knobs.traced_requests {
            0 => Severity::Info,
            _ => Severity::Verbose,
        };
        host.mention(
            Event::new(severity, c"FastRestoreApplierPhaseReceiveMutations"),
            |event| {
                event
                    .detail(c"BatchIndex", i64::from(shipment.batch))
                    .detail(c"RestoreAsset", shipment.asset.describe())
                    .detail(c"RestoreAssetMesssageIndex", processed.get())
                    .detail(c"Request", shipment.describe())
                    .detail(c"CurrentMemory", self.role.surroundings.process_memory())
                    .detail(c"PreviousVersionBatchState", batch.phase.get() as i64)
                    .detail(c"ReceiveMutationRequests", batch.requests.get())
            },
        );
        self.role.admit(shipment.batch).await?;
        assert!(shipment.batch > self.role.finished_batch());
        let previous = shipment.index - 1;
        processed.at_least(previous).await?;
        batch.phase.set(Phase::Receiving);
        let novelty = match processed.get() == previous {
            true => Novelty::New,
            false => Novelty::Repeated,
        };
        if novelty == Novelty::New {
            self.stage(&batch, &shipment)?;
            processed.set(shipment.index);
        }
        reply(novelty);
        host.mention(
            Event::new(severity, c"FastRestoreApplierPhaseReceiveMutationsDone"),
            |event| {
                event
                    .detail(c"BatchIndex", i64::from(shipment.batch))
                    .detail(c"RestoreAsset", shipment.asset.describe())
                    .detail(c"ProcessedMessageIndex", processed.get())
                    .detail(c"Request", shipment.describe())
            },
        );
        Ok(())
    }

    fn stage(&self, batch: &Batch<E::Counters>, shipment: &Shipment) -> Result<(), Fault> {
        let host = self.role.host();
        let bytes: i64 = shipment
            .changes
            .iter()
            .map(|delivered| delivered.bytes)
            .sum();
        let atomic = || {
            shipment.changes.iter().filter(|delivered| {
                ![Kind::SET, Kind::CLEAR_RANGE].contains(&delivered.change.kind)
            })
        };
        let extra: i64 = atomic()
            .map(|delivered| delivered.bytes * (self.knobs.atomic_weight - 1))
            .sum();
        batch.adjust(|traffic| traffic.received += bytes as f64);
        batch.count(Tally::ReceivedBytes, bytes);
        batch.count(Tally::ReceivedWeightedBytes, bytes + extra);
        batch.count(Tally::ReceivedMutations, shipment.changes.len() as i64);
        batch.count(Tally::ReceivedAtomicOps, atomic().count() as i64);
        let mut staging = batch.staging.borrow_mut();
        shipment
            .changes
            .iter()
            .zip(0_i64..)
            .try_for_each(|(delivered, index)| {
                host.mention(
                    Event::new(
                        Severity::Verbose,
                        c"FastRestoreApplierPhaseReceiveMutations",
                    ),
                    |event| {
                        event
                            .detail(c"RestoreAsset", shipment.asset.describe())
                            .detail(c"Version", delivered.at.to_string())
                            .detail(c"Index", index)
                            .detail(c"MutationReceived", delivered.change.to_string())
                    },
                );
                let is_covered = shipment.asset.covers_version(delivered.at.version)
                    && shipment.asset.covers_change(&delivered.change);
                assert!(host.setting() != Setting::Simulated || is_covered);
                staging.add(host, delivered.change.clone(), delivered.at)
            })
    }

    pub fn adjust_rate(&self, number: i32, megabytes: f64, reply: Reply<f64>) -> Result<(), Fault> {
        let finished = self.role.finished_batch();
        let event = Event::info(c"FastRestoreApplierUpdateRateRequest")
            .repeated(Repetition::OncePerTenSeconds)
            .detail(c"BatchIndex", i64::from(number))
            .detail(c"FinishedBatch", i64::from(finished))
            .detail(c"WriteMB", megabytes);
        let current = (finished == number - 1)
            .then(|| {
                self.role
                    .batch(number)
                    .ok_or_else(|| Fault::violated("the current batch is open"))
            })
            .transpose()
            .inspect_err(|_| self.role.host().report(event.clone()))?
            .map(|batch| {
                batch.adjust(|traffic| traffic.target_megabytes = megabytes);
                batch.traffic.get()
            });
        let remaining = current.map_or(0.0, |traffic| traffic.remaining_megabytes());
        reply(remaining);
        self.role.host().report(match current {
            None => event,
            Some(traffic) => event
                .detail(c"TotalBytesToWrite", traffic.planned)
                .detail(c"AppliedBytes", traffic.applied)
                .detail(c"ReceivedBytes", traffic.received)
                .detail(c"TargetWriteRateMB", traffic.target_megabytes)
                .detail(c"RemainingDataMB", remaining),
        });
        Ok(())
    }

    pub async fn write(self, number: i32, reply: Reply<Novelty>) -> Result<(), Fault> {
        let host = self.role.host();
        let event = |kind| {
            Event::info(kind)
                .detail(c"BatchIndex", i64::from(number))
                .detail(c"FinishedBatch", i64::from(self.role.finished_batch()))
        };
        host.report(event(c"FastRestoreApplierPhaseHandleApplyToDBStart"));
        let previous = i64::from(number) - 1;
        self.role.finished().at_least(previous).await?;
        let novelty = match self.role.finished().get() == previous {
            true => self.write_current(number).await?,
            false => Novelty::Repeated,
        };
        reply(novelty);
        host.report(
            event(c"FastRestoreApplierPhaseHandleApplyToDBDone")
                .detail(c"IsDuplicated", i64::from(novelty == Novelty::Repeated)),
        );
        Ok(())
    }

    async fn write_current(&self, number: i32) -> Result<Novelty, Fault> {
        let batch = self
            .role
            .batch(number)
            .ok_or_else(|| Fault::violated("a batch is open when it is written"))?;
        let known = batch.writer.borrow().as_ref().map(Actor::promised);
        let is_written = known
            .as_ref()
            .is_some_and(|written| written.outcome().is_some());
        self.role.host().report(
            Event::info(c"FastRestoreApplierPhaseHandleApplyToDBRunning")
                .detail(c"BatchIndex", i64::from(number))
                .detail(c"FinishedBatch", i64::from(self.role.finished_batch()))
                .detail(c"HasStarted", i64::from(known.is_some()))
                .detail(c"WroteToDBDone", i64::from(is_written))
                .detail(c"PreviousVersionBatchState", batch.phase.get() as i64),
        );
        let novelty = match known {
            Some(_) => Novelty::Repeated,
            None => Novelty::New,
        };
        let written = known.unwrap_or_else(|| self.start_writing(&batch, number));
        written.await?;
        if self.role.finished_batch() == number - 1 {
            batch.trace(self.tracer(
                c"FastRestoreApplierTransactionRateControlDone",
                &batch,
                number,
                Lifetime::Once,
            ));
            self.role.complete(number);
        }
        Ok(novelty)
    }

    fn start_writing(&self, batch: &Rc<Batch<E::Counters>>, number: i32) -> Promised<()> {
        let writing = Writing {
            surroundings: self.role.surroundings.clone(),
            batch: batch.clone(),
            number,
            knobs: self.knobs,
        };
        let writer = Actor::launch(writing.run());
        let written = writer.promised();
        batch.writer.replace(Some(writer));
        batch.phase.set(Phase::Writing);
        batch.trace(self.tracer(
            c"FastRestoreApplierTransactionRateControl",
            batch,
            number,
            Lifetime::Recurring,
        ));
        written
    }

    fn tracer(
        &self,
        kind: &'static CStr,
        batch: &Rc<Batch<E::Counters>>,
        number: i32,
        lifetime: Lifetime,
    ) -> Actor<()> {
        Actor::launch(trace_rate(RateTrace {
            role: Rc::downgrade(&self.role),
            batch: batch.clone(),
            kind,
            number,
            lifetime,
        }))
    }
}

fn claim_privileges(transaction: &impl Transaction) -> Result<(), Fault> {
    PRIVILEGES
        .into_iter()
        .try_for_each(|privilege| transaction.claim(privilege))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lifetime {
    Once,
    Recurring,
}

struct RateTrace<E: Surroundings> {
    role: Weak<ApplierRole<E>>,
    batch: Rc<Batch<E::Counters>>,
    kind: &'static CStr,
    number: i32,
    lifetime: Lifetime,
}

impl<E: Surroundings> RateTrace<E> {
    fn report(&self) -> ControlFlow<(), E::Host> {
        let role = self
            .role
            .upgrade()
            .filter(|role| role.finished_batch() == self.number - 1);
        let traffic = self.batch.traffic.get();
        role.map_or(ControlFlow::Break(()), |role| {
            role.host().report(
                Event::info(self.kind)
                    .repeated(Repetition::OncePerTenSeconds)
                    .detail(c"BatchIndex", i64::from(self.number))
                    .detail(c"FinishedBatchIndex", i64::from(role.finished_batch()))
                    .detail(c"TotalDataToWriteMB", traffic.planned / MEGABYTE)
                    .detail(c"AppliedBytesMB", traffic.applied / MEGABYTE)
                    .detail(c"TargetBytesMB", traffic.target_megabytes)
                    .detail(c"InflightBytesMB", traffic.in_flight)
                    .detail(c"ReceivedBytes", traffic.received),
            );
            match self.lifetime {
                Lifetime::Once => ControlFlow::Break(()),
                Lifetime::Recurring => ControlFlow::Continue(role.host().clone()),
            }
        })
    }
}

async fn trace_rate<E: Surroundings>(trace: RateTrace<E>) -> Result<(), Fault> {
    while let ControlFlow::Continue(host) = trace.report() {
        host.pause(RATE_SECONDS, Priority::DEFAULT_DELAY).await?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default)]
struct Effort {
    sets: i64,
    clears: i64,
}

impl Effort {
    fn is_endless(&self) -> bool {
        self.sets > ENDLESS || self.clears > ENDLESS
    }
}

impl<E: Surroundings> Writing<E> {
    fn host(&self) -> &E::Host {
        self.surroundings.host()
    }

    fn event(&self, kind: &'static CStr) -> Event {
        Event::info(kind).detail(c"BatchIndex", i64::from(self.number))
    }

    fn step(&self, step: &'static str) -> Event {
        self.event(c"FastRestoreApplerPhasePrecomputeMutationsResult")
            .detail(c"Step", step)
    }

    fn observer(&self) -> Observer<'_, E::Host> {
        Observer {
            host: self.host(),
            batch: self.number,
            longest_value: usize::try_from(self.knobs.longest_value).unwrap_or(0),
        }
    }

    async fn run(self) -> Result<(), Fault> {
        self.host()
            .report(self.event(c"FastRestoreApplierPhaseApplyTxnStart"));
        self.precompute().await?;
        self.apply().await?;
        let traffic = self.batch.traffic.get();
        self.host().report(
            self.event(c"FastRestoreApplierPhaseApplyTxnDone")
                .detail(c"AppliedBytes", traffic.applied)
                .detail(c"ReceivedBytes", traffic.received),
        );
        Ok(())
    }

    fn skip(&self, event: Event) -> Result<(), Fault> {
        self.host().report(event);
        match self.host().setting() {
            Setting::Simulated => Err(Fault::violated("no simulated mutation is skipped")),
            _ => Ok(()),
        }
    }

    fn delays(&self) -> impl Iterator<Item = f64> {
        let extra = self.knobs.transaction_delay_seconds;
        std::iter::successors(Some(0.0), move |delay| Some(delay + extra))
    }

    async fn precompute(&self) -> Result<(), Fault> {
        let clears = self.batch.staging.borrow().clears();
        self.host().report(
            self.event(c"FastRestoreApplerPhasePrecomputeMutationsResultStart")
                .detail(c"Step", "Applying clear range mutations to DB")
                .detail(c"ClearRanges", clears),
        );
        let batches = self
            .batch
            .staging
            .borrow()
            .clear_batches(self.knobs.transaction_bytes);
        let clearing: Vec<Actor<()>> = batches
            .into_iter()
            .zip(self.delays())
            .map(|(ranges, delay)| Actor::launch(self.clone().clear(ranges, delay)))
            .collect();
        self.host().report(
            self.step("Applying clear range mutations to staging keys")
                .detail(c"ClearRanges", clears)
                .detail(c"FutureClearRanges", clearing.len()),
        );
        self.batch.staging.borrow_mut().spread_clears(self.host());
        self.host().report(
            self.step("Wait on applying clear range mutations to DB")
                .detail(c"FutureClearRanges", clearing.len()),
        );
        gathered(clearing).await?;
        let staged = self.batch.staging.borrow().staged();
        self.host().report(
            self.step("Getting and computing staging keys")
                .detail(c"StagingKeys", staged),
        );
        let missing = self.batch.staging.borrow().missing();
        let fetching: Vec<Actor<()>> = missing
            .chunks(self.knobs.fetched_keys as usize)
            .zip(self.delays())
            .map(|(keys, delay)| Actor::launch(self.clone().fetch(keys.to_vec(), delay)))
            .collect();
        self.host().report(
            self.step("Compute the other staging keys")
                .detail(c"StagingKeys", staged)
                .detail(c"GetStagingKeyBatchTxns", fetching.len()),
        );
        self.batch
            .staging
            .borrow_mut()
            .settle_known(&self.observer());
        self.host().report(Event::info(
            c"FastRestoreApplierGetAndComputeStagingKeysWaitOn",
        ));
        try_join_all(fetching).await?;
        if self.host().setting() == Setting::Simulated {
            self.confirm_settled();
        }
        self.host()
            .report(self.event(c"FastRestoreApplerPhasePrecomputeMutationsResultDone"));
        Ok(())
    }

    fn confirm_settled(&self) {
        let unsettled = self.batch.staging.borrow().unsettled();
        let is_settled = unsettled.is_none();
        let kind = c"FastRestoreApplierAllKeysPrecomputed";
        self.host()
            .report(unsettled.unwrap_or_else(|| unsigned(Severity::Info, kind)));
        assert!(is_settled);
    }

    async fn stagger(&self, delay: f64) -> Result<(), Fault> {
        let seconds = delay + self.host().uniform() * delay;
        self.host().pause(seconds, Priority::DEFAULT_DELAY).await
    }

    async fn clear(self, ranges: Vec<KeyRange>, delay: f64) -> Result<(), Fault> {
        let transaction = self.surroundings.database().begin(Dialect::ReadsItsWrites);
        self.stagger(delay).await?;
        let severity = match delay > LONG_DELAY_SECONDS {
            true => Severity::Alarm,
            false => Severity::Debug,
        };
        self.host().report(
            Event::new(severity, c"FastRestoreApplierClearRangeMutationsStart")
                .detail(c"BatchIndex", i64::from(self.number))
                .detail(c"Ranges", ranges.len())
                .detail(c"DelayTime", delay),
        );
        match self.knobs.persistence {
            Persistence::Stored => self.store_clears(&transaction, &ranges).await,
            Persistence::Skipped => self.skip(
                self.event(c"FastRestoreApplierClearRangeMutationsNotWriteDB")
                    .detail(c"Ranges", ranges.len()),
            ),
        }
    }

    async fn store_clears(
        &self,
        transaction: &impl Transaction,
        ranges: &[KeyRange],
    ) -> Result<(), Fault> {
        let (mut clears, mut retries) = (0.0, 0);
        let mut cleared = Attempt::on(transaction)
            .settle(self.try_clear(transaction, ranges, &mut clears))
            .await;
        while let Err(fault) = cleared {
            retries += 1;
            if retries > self.knobs.transaction_retries {
                let kind = c"RestoreApplierApplyClearRangeMutationsStuck";
                let event = Event::new(Severity::Alarm, kind)
                    .detail(c"BatchIndex", i64::from(self.number))
                    .detail(c"ClearRanges", ranges.len());
                blame(self.host(), event, fault);
            }
            transaction.recover(fault).await?;
            cleared = Attempt::on(transaction)
                .settle(self.try_clear(transaction, ranges, &mut clears))
                .await;
        }
        self.batch.count(Tally::ClearTransactions, 1);
        Ok(())
    }

    async fn try_clear(
        &self,
        transaction: &impl Transaction,
        ranges: &[KeyRange],
        clears: &mut f64,
    ) -> Result<(), Fault> {
        claim_privileges(transaction)?;
        ranges.iter().try_for_each(|range| {
            transaction.clear(range)?;
            *clears += 1.0;
            if *clears >= self.knobs.transaction_clears {
                self.host().report(
                    unsigned(
                        Severity::Warning,
                        c"FastRestoreApplierClearRangeMutationsTooManyClearsInTxn",
                    )
                    .repeated(Repetition::OncePerFiveSeconds)
                    .detail(c"Clears", *clears)
                    .detail(c"Ranges", ranges.len())
                    .detail(c"Range", Bounds(range).to_string()),
                );
            }
            Ok(())
        })?;
        self.batch.count(Tally::ClearOps, ranges.len() as i64);
        transaction.commit().await
    }

    async fn fetch(self, keys: Vec<Bytes>, delay: f64) -> Result<(), Fault> {
        let transaction = self.surroundings.database().begin(Dialect::ReadsItsWrites);
        let id = self.surroundings.unique_id();
        self.stagger(delay).await?;
        let event = |kind| {
            Event::info(kind)
                .detail(c"RandomUID", id)
                .detail(c"BatchIndex", i64::from(self.number))
                .detail(c"GetKeys", keys.len())
                .detail(c"DelayTime", delay)
        };
        match self.knobs.persistence {
            Persistence::Stored => {
                self.host()
                    .report(event(c"FastRestoreApplierGetAndComputeStagingKeysStart"));
                self.read_values(&transaction, &keys, id).await?;
                self.host()
                    .report(event(c"FastRestoreApplierGetAndComputeStagingKeysDone"));
            }
            Persistence::Skipped => {
                self.skip(event(
                    c"FastRestoreApplierGetAndComputeStagingKeysStartNotUseDB",
                ))?;
                let mut staging = self.batch.staging.borrow_mut();
                keys.iter().for_each(|key| {
                    let dummy = Some(Bytes::from_static(DUMMY_VALUE));
                    staging.fetched(&self.observer(), key, dummy);
                });
            }
        }
        Ok(())
    }

    async fn read_values(
        &self,
        transaction: &impl Transaction,
        keys: &[Bytes],
        id: Uid,
    ) -> Result<(), Fault> {
        let reading = Slot::default();
        let mut retries = 0;
        let mut values = Attempt::on(transaction)
            .settle(self.try_fetch(transaction, keys, &reading))
            .await;
        while let Err(fault) = values {
            self.batch.count(Tally::FetchRetries, 1);
            if retries > keys.len() {
                let event = Event::new(Severity::Alarm, c"GetAndComputeStagingKeys")
                    .once_per_second()
                    .detail(c"RandomUID", id)
                    .detail(c"BatchIndex", i64::from(self.number));
                blame(self.host(), event, fault);
            }
            retries += 1;
            transaction.recover(fault).await?;
            values = Attempt::on(transaction)
                .settle(self.try_fetch(transaction, keys, &reading))
                .await;
        }
        self.batch.count(Tally::FetchTransactions, 1);
        let mut staging = self.batch.staging.borrow_mut();
        keys.iter().zip(values?).for_each(|(key, value)| {
            staging.fetched(&self.observer(), key, value);
        });
        Ok(())
    }

    async fn try_fetch(
        &self,
        transaction: &impl Transaction,
        keys: &[Bytes],
        reading: &Slot<Vec<Option<Bytes>>>,
    ) -> Result<Vec<Option<Bytes>>, Fault> {
        claim_privileges(transaction)?;
        let reads: Vec<_> = keys.iter().map(|key| transaction.get(key)).collect();
        self.batch.count(Tally::FetchedKeys, keys.len() as i64);
        reading.fill(gathered(reads).boxed_local()).await
    }

    async fn apply(&self) -> Result<(), Fault> {
        let keys = self.batch.staging.borrow().keys();
        self.host().report(
            self.event(c"FastRestoreApplerPhaseApplyStagingKeysStart")
                .detail(c"StagingKeys", keys),
        );
        let plan = self
            .batch
            .staging
            .borrow_mut()
            .plan(self.knobs.transaction_bytes);
        self.batch.adjust(|traffic| traffic.planned = plan.bytes);
        let batches = plan.batches.len();
        let writing: Vec<Actor<()>> = plan
            .batches
            .into_iter()
            .map(|batch| Actor::launch(self.clone().commit(batch)))
            .collect();
        try_join_all(writing).await?;
        self.host().report(
            self.event(c"FastRestoreApplerPhaseApplyStagingKeysDone")
                .detail(c"StagingKeys", keys)
                .detail(c"TransactionBatches", batches)
                .detail(c"TotalBytesToWrite", plan.bytes),
        );
        Ok(())
    }

    async fn wait_for_room(&self) -> Result<(), Fault> {
        while !self.batch.traffic.get().has_room() {
            self.batch.drained.next().await?;
            self.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
        }
        Ok(())
    }

    async fn commit(self, writes: WriteBatch) -> Result<(), Fault> {
        match self.knobs.persistence {
            Persistence::Stored => self.store_writes(&writes).await,
            Persistence::Skipped => self.skip(
                Event::info(c"FastRestoreApplierPhaseApplyStagingKeysBatchSkipped")
                    .detail(c"Begin", &writes.begin),
            ),
        }
    }

    async fn store_writes(&self, writes: &WriteBatch) -> Result<(), Fault> {
        self.wait_for_room().await?;
        let transaction = self.surroundings.database().begin(Dialect::ReadsItsWrites);
        let bytes = writes.bytes() as f64;
        self.host().mention(
            Event::new(
                Severity::Verbose,
                c"FastRestoreApplierPhaseApplyStagingKeysBatch",
            ),
            |event| event.detail(c"Begin", &writes.begin),
        );
        let mut effort = Effort::default();
        let mut committed = Attempt::on(&transaction)
            .settle(self.try_commit(&transaction, writes, bytes, &mut effort))
            .await;
        while let Err(fault) = committed {
            self.batch.count(Tally::AppliedRetries, 1);
            transaction.recover(fault).await?;
            self.batch.adjust(|traffic| traffic.in_flight -= bytes);
            committed = Attempt::on(&transaction)
                .settle(self.try_commit(&transaction, writes, bytes, &mut effort))
                .await;
        }
        self.batch.count(Tally::AppliedTransactions, 1);
        self.batch.count(Tally::AppliedBytes, bytes as i64);
        self.batch.adjust(|traffic| {
            traffic.applied += bytes;
            traffic.in_flight -= bytes;
        });
        if self.batch.traffic.get().has_room() {
            self.batch.drained.fire();
        }
        Ok(())
    }

    fn perform(
        &self,
        transaction: &impl Transaction,
        write: &Write,
        effort: &mut Effort,
    ) -> Result<(), Fault> {
        let performed = match &write.update {
            Update::Set(value) => {
                transaction.set(&write.key, value)?;
                effort.sets += 1;
                c"SetKey"
            }
            Update::Clear(end) => {
                if write.key != *end {
                    self.report_wide_clear(write, end);
                }
                transaction.clear(&KeyRange::single(write.key.clone()))?;
                effort.clears += 1;
                c"ClearKey"
            }
        };
        self.host().mention(
            Event::new(
                Severity::Verbose,
                c"FastRestoreApplierPhaseApplyStagingKeysBatch",
            ),
            |event| event.detail(performed, &write.key),
        );
        Ok(())
    }

    fn report_wide_clear(&self, write: &Write, end: &Bytes) {
        let kind = c"FastRestoreApplierPhaseApplyStagingKeysBatchClearTooMuchData";
        self.host().report(
            Event::error(kind)
                .detail(c"KeyBegin", &write.key)
                .detail(c"KeyEnd", end)
                .detail(c"Version", write.at.version.0)
                .detail(c"SubVersion", i64::from(write.at.sub)),
        );
    }

    async fn try_commit(
        &self,
        transaction: &impl Transaction,
        batch: &WriteBatch,
        bytes: f64,
        effort: &mut Effort,
    ) -> Result<(), Fault> {
        claim_privileges(transaction)?;
        batch.writes.iter().try_for_each(|write| {
            self.perform(transaction, write, effort)?;
            if effort.is_endless() {
                let kind = c"FastRestoreApplierPhaseApplyStagingKeysBatchInfiniteLoop";
                self.host().report(
                    Event::error(kind)
                        .detail(c"Begin", &batch.begin)
                        .detail(c"Sets", effort.sets)
                        .detail(c"Clears", effort.clears),
                );
            }
            Ok(())
        })?;
        self.batch
            .count(Tally::AppliedMutations, batch.writes.len() as i64);
        let last = batch.writes.last().map_or(&batch.begin, |write| &write.key);
        self.host().mention(
            Event::new(
                Severity::Verbose,
                c"FastRestoreApplierPhaseApplyStagingKeysBatchPrecommit",
            ),
            |event| {
                event
                    .detail(c"Begin", &batch.begin)
                    .detail(c"End", last)
                    .detail(c"Sets", effort.sets)
                    .detail(c"Clears", effort.clears)
            },
        );
        let guarded = KeyRange::new(batch.begin.clone(), successor(last));
        transaction.guard_writes(&guarded.map_err(Fault::genuine)?)?;
        self.batch.adjust(|traffic| traffic.in_flight += bytes);
        transaction.commit().await
    }
}
