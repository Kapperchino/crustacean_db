use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ffi::{CStr, CString},
    fmt::{Display, Formatter},
    rc::Rc,
};

use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::{Host, Odds, Setting, Site},
    notified::Notified,
    priority::Priority,
    trigger::Trigger,
};
use futures::future::select;

use crate::{database::Database, trace::unsigned, uid::Uid};

const HEARTBEAT_SECONDS: f64 = 5.0;
const MEGABYTE: f64 = 1024.0 * 1024.0;
const SIMULATED_MEMORY: f64 = 100.0;
const PROFILED_CPU_PERCENT: f64 = 200.0;
const PRESSURE: Site = Site {
    component: "RestoreRoleCommon",
    number: 1,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Novelty {
    New,
    Repeated,
}

pub type Reply<T> = Box<dyn FnOnce(T)>;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
#[repr(C)]
pub struct Usage {
    pub cpu_percent: f64,
    pub memory: f64,
    pub resident_memory: f64,
}

pub trait Counters: 'static {
    fn add(&self, counter: usize, amount: i64);
}

pub trait Surroundings: Clone + 'static {
    type Host: Host;
    type Database: Database;
    type Counters: Counters;

    fn host(&self) -> &Self::Host;
    fn database(&self) -> &Self::Database;
    fn counters(&self, batch: i32) -> Self::Counters;
    fn usage(&self) -> Option<Usage>;
    fn process_memory(&self) -> i64;
    fn unique_id(&self) -> Uid;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Title {
    Loader,
    Applier,
    Controller,
}

impl Title {
    pub fn code(self) -> i64 {
        match self {
            Self::Controller => 1,
            Self::Loader => 2,
            Self::Applier => 3,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Tenure {
    Continues,
    Ends,
}

impl Display for Title {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self, formatter)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct RoleKnobs {
    pub soft_memory_megabytes: f64,
    pub memory_wait_seconds: f64,
    pub usage_seconds: f64,
    pub logging_seconds: f64,
    pub target_cpu_percent: f64,
    pub maximum_cpu_percent: f64,
    pub parallel_batches: i64,
}

pub trait Stage {
    fn phase(&self) -> i32;
}

const NO_LOADER_PHASE: i32 = 4;
const NO_APPLIER_PHASE: i32 = 5;
const UNPHASED: i32 = -1;
const ACTOR_NAME: &str = "a_body1";

enum Load {
    Light,
    Steady,
    Heavy,
}

enum Pressure {
    Low,
    Tolerated { memory: f64 },
    High { memory: f64 },
}

pub struct Role<E: Surroundings, B> {
    pub surroundings: E,
    pub id: Uid,
    title: Title,
    knobs: RoleKnobs,
    initialized: Notified<i64>,
    finished: RefCell<Rc<Notified<i64>>>,
    released: Trigger,
    usage: Cell<Usage>,
    batches: RefCell<BTreeMap<i32, Rc<B>>>,
}

impl<E: Surroundings, B: Stage> Role<E, B> {
    pub fn new(surroundings: E, id: Uid, title: Title, knobs: RoleKnobs) -> Self {
        Self {
            surroundings,
            id,
            title,
            knobs,
            initialized: Notified::new(0),
            finished: RefCell::new(Rc::new(Notified::new(0))),
            released: Trigger::default(),
            usage: Cell::default(),
            batches: RefCell::default(),
        }
    }

    pub fn host(&self) -> &E::Host {
        self.surroundings.host()
    }

    pub fn finished(&self) -> Rc<Notified<i64>> {
        self.finished.borrow().clone()
    }

    pub fn finished_batch(&self) -> i32 {
        self.finished().get() as i32
    }

    pub fn batch(&self, batch: i32) -> Option<Rc<B>> {
        self.batches.borrow().get(&batch).cloned()
    }

    pub fn open_batches(&self) -> usize {
        self.batches.borrow().len()
    }

    pub fn open(&self, batch: i32, opened: B) {
        self.batches.borrow_mut().insert(batch, Rc::new(opened));
    }

    pub fn complete(&self, batch: i32) {
        self.finished().set(i64::from(batch));
        let completed = self.batches.borrow_mut().remove(&batch);
        drop(completed);
        self.release();
    }

    pub fn release(&self) {
        self.released.fire();
    }

    pub fn reset(&self) {
        let abandoned = self.batches.take();
        drop(abandoned);
        self.finished.replace(Rc::new(Notified::new(0)));
    }

    fn service_event(&self, kind: &'static CStr) -> Event {
        Event::info(kind).detail(c"Role", format!("Restore{}", self.title))
    }

    fn event(&self, severity: Severity, kind: &'static CStr) -> Event {
        Event::new(severity, kind).detail(c"Role", self.title.to_string())
    }

    pub async fn answer_heartbeat(surroundings: E, reply: Reply<Novelty>) -> Result<(), Fault> {
        surroundings
            .host()
            .pause_about(HEARTBEAT_SECONDS, Priority::DEFAULT_DELAY)
            .await?;
        reply(Novelty::New);
        Ok(())
    }

    pub async fn initialize(
        self: Rc<Self>,
        batch: i32,
        create: impl FnOnce(&Self) -> B,
        reply: Reply<Novelty>,
    ) -> Result<(), Fault> {
        self.host().report(
            Event::info(c"FastRestoreRolePhaseInitVersionBatch")
                .detail(c"BatchIndex", i64::from(batch))
                .detail(c"Role", self.title.to_string())
                .detail(c"VersionBatchNotifiedVersion", self.initialized.get()),
        );
        assert!(self.finished_batch() < batch);
        let previous = i64::from(batch) - 1;
        self.initialized.at_least(previous).await?;
        if self.initialized.get() == previous {
            let created = Rc::new(create(&self));
            self.batches.borrow_mut().insert(batch, created);
            self.host().report(
                unsigned(Severity::Info, c"FastRestoreInitVersionBatch")
                    .detail(c"BatchIndex", i64::from(batch))
                    .detail(c"Role", self.title.to_string())
                    .detail(c"Node", self.id),
            );
            self.initialized.set(i64::from(batch));
        }
        reply(Novelty::New);
        Ok(())
    }

    fn squeezed_memory(&self) -> f64 {
        let (host, soft) = (self.host(), self.knobs.soft_memory_megabytes);
        match host.uniform() < 0.4 {
            true => soft * host.uniform(),
            false => soft + host.uniform() * soft,
        }
    }

    fn pressure(&self, batch: i32) -> Pressure {
        let (host, soft) = (self.host(), self.knobs.soft_memory_megabytes);
        let actual = self.surroundings.process_memory() as f64;
        let is_squeezed =
            host.setting() == Setting::Simulated && host.misbehaves(PRESSURE, Odds::Usual);
        let memory = match is_squeezed {
            false => actual,
            true => self.squeezed_memory(),
        };
        match (memory < soft * MEGABYTE, self.finished_batch() + 1 == batch) {
            (true, _) => Pressure::Low,
            (false, true) => Pressure::Tolerated { memory },
            (false, false) => Pressure::High { memory },
        }
    }

    pub async fn admit(&self, batch: i32) -> Result<(), Fault> {
        let mut pressure = self.pressure(batch);
        while let Pressure::High { memory } = pressure {
            self.host().report(
                self.event(Severity::Info, c"FastRestoreMemoryUsageAboveThresholdWait")
                    .repeated(Repetition::OncePerFiveSeconds)
                    .detail(c"BatchIndex", i64::from(batch))
                    .detail(c"Actor", ACTOR_NAME)
                    .detail(c"CurrentMemory", memory),
            );
            let pause = self
                .host()
                .pause(self.knobs.memory_wait_seconds, Priority::DEFAULT_DELAY);
            select(pause, self.released.next()).await.factor_first().0?;
            pressure = self.pressure(batch);
        }
        if let Pressure::Tolerated { memory } = pressure {
            self.host().report(
                self.event(Severity::Warning, c"FastRestoreMemoryUsageAboveThreshold")
                    .repeated(Repetition::OncePerFiveSeconds)
                    .detail(c"BatchIndex", i64::from(batch))
                    .detail(c"FinishedBatch", i64::from(self.finished_batch()))
                    .detail(c"Actor", ACTOR_NAME)
                    .detail(c"Memory", memory),
            );
        }
        Ok(())
    }

    fn simulated_usage(&self) -> Usage {
        let host = self.host();
        let (target, maximum) = (
            self.knobs.target_cpu_percent,
            self.knobs.maximum_cpu_percent,
        );
        let load = [(0.2, Load::Light), (0.6, Load::Steady)]
            .into_iter()
            .find(|(odds, _)| host.uniform() < *odds)
            .map_or(Load::Heavy, |(_, load)| load);
        let cpu_percent = match load {
            Load::Light => host.uniform() * target,
            Load::Steady => target + host.uniform() * (maximum - target),
            Load::Heavy => maximum + host.uniform() * (PROFILED_CPU_PERCENT - maximum),
        };
        Usage {
            cpu_percent,
            memory: SIMULATED_MEMORY,
            resident_memory: SIMULATED_MEMORY,
        }
    }

    pub fn cpu_percent(&self) -> f64 {
        self.usage.get().cpu_percent
    }

    pub fn update_usage(&self) {
        let usage = match self.host().setting() {
            Setting::Simulated => Some(self.simulated_usage()),
            _ => self.surroundings.usage(),
        };
        self.usage.set(usage.unwrap_or(self.usage.get()));
    }

    pub async fn refresh_usage(self: Rc<Self>) -> Result<(), Fault> {
        loop {
            self.update_usage();
            self.host()
                .pause(self.knobs.usage_seconds, Priority::DEFAULT_DELAY)
                .await?;
        }
    }

    fn phase(&self, batch: i32) -> i64 {
        let missing = match self.title {
            Title::Controller => UNPHASED,
            Title::Loader => NO_LOADER_PHASE,
            Title::Applier => NO_APPLIER_PHASE,
        };
        self.batch(batch)
            .map_or(missing, |batch| batch.phase())
            .into()
    }

    pub async fn report_usage(self: Rc<Self>) -> Result<(), Fault> {
        loop {
            let usage = self.usage.get();
            self.host().report(
                self.service_event(c"FastRestoreTraceProcessMetrics")
                    .detail(c"PipelinedMaxVersionBatchIndex", self.initialized.get())
                    .detail(
                        c"FinishedVersionBatchIndex",
                        i64::from(self.finished_batch()),
                    )
                    .detail(
                        c"CurrentVersionBatchPhase",
                        self.phase(self.finished_batch() + 1),
                    )
                    .detail(c"CpuUsage", usage.cpu_percent)
                    .detail(c"UsedMemory", usage.memory)
                    .detail(c"ResidentMemory", usage.resident_memory),
            );
            self.host()
                .pause(self.knobs.logging_seconds, Priority::DEFAULT_DELAY)
                .await?;
        }
    }

    fn describe_progress(&self) -> Event {
        let (finished, initialized) = (self.finished().get(), self.initialized.get());
        let last_described = finished + self.knobs.parallel_batches;
        let event = self
            .service_event(c"FastRestoreVersionBatchProgressState")
            .detail(c"Node", self.id)
            .detail(c"FinishedBatch", finished)
            .detail(c"InitializedBatch", initialized);
        let described = (finished..=initialized.min(last_described)).fold(event, |event, batch| {
            let name = CString::new(format!("VersionBatch{batch}"));
            let name = name.expect("a number holds no zero byte");
            event.detail(name, self.phase(batch as i32))
        });
        match initialized - last_described {
            ..=0 => described,
            skipped => described.detail(c"SkipVersionBatches", skipped),
        }
    }

    pub async fn report_progress(self: Rc<Self>) -> Result<(), Fault> {
        loop {
            self.host().report(self.describe_progress());
            self.host()
                .pause(self.knobs.logging_seconds, Priority::DEFAULT_DELAY)
                .await?;
        }
    }

    pub fn finish(&self, tenure: Tenure, reply: Reply<Novelty>) {
        self.reset();
        self.host().report(
            Event::info(c"FastRestoreRolePhaseFinishRestoreRequest")
                .detail(c"FinishRestoreRequest", tenure as i64)
                .detail(c"Role", self.title.to_string()),
        );
        reply(Novelty::New);
    }
}
