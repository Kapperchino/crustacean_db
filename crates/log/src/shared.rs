use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::version::Version;
use crustacean_runtime::{
    fault::Fault, host::Host, notified::Notified, permits::Permits, priority::Priority,
    trigger::Trigger,
};

use crate::{
    backlog::Backlog,
    blocks::BlockRules,
    edition::{DeadlineUse, Edition},
    facility::Facility,
    generation::Generation,
    queue::Queue,
    registry::Registry,
    sessions::SessionRules,
    station::Milestone,
    storage::{Deadline, Storage},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Tracing {
    Off,
    On,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Versioning {
    Scalar,
    Vector,
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Tuning {
    pub entry_bytes: i64,
    pub block_bytes: i64,
    pub block_overhead_factor: f64,
    pub largest_message: i64,
    pub reference_batch_bytes: i64,
    pub reply_bytes: i64,
    pub longest_creation: f64,
    pub pop_batch: i64,
    pub traced_pop_lag: i64,
    pub peeked_batches: i64,
    pub peek_memory: i64,
    pub router_reads: i64,
    pub peek_window: i64,
    pub logged_peeks: i64,
    pub peek_delay: f64,
    pub empty_peek_interval: f64,
    pub blocking_peek_timeout: f64,
    pub session_expiry: f64,
    pub session_logging_delay: f64,
    pub hard_limit: i64,
    pub longest_backlog: i64,
    pub spill_threshold: i64,
    pub spill_bytes: i64,
    pub versions_in_flight: i64,
    pub cached_versions: i64,
    pub recovery_memory: i64,
    pub erratic_recovery_memory: f64,
    pub spill_interval: f64,
    pub erratic_spill_interval: f64,
    pub longest_pull: f64,
    pub longest_pop_pause: f64,
    pub pop_tracing: Tracing,
    pub versioning: Versioning,
}

impl Tuning {
    pub fn block_rules(&self) -> BlockRules {
        BlockRules {
            capacity: self.block_bytes as usize,
            overhead_factor: self.block_overhead_factor,
        }
    }

    pub fn session_rules(&self) -> SessionRules {
        SessionRules {
            window: self.peek_window as i32,
            expiry: self.session_expiry,
            logged: self.logged_peeks as usize,
            logging_delay: self.session_logging_delay,
        }
    }
}

#[derive(Debug, Default)]
#[repr(C)]
pub struct Balance {
    pub input: Cell<i64>,
    pub durable: Cell<i64>,
}

impl Balance {
    pub fn receive(&self, bytes: i64) {
        self.input.set(self.input.get() + bytes);
    }

    pub fn settle(&self, bytes: i64) {
        self.durable.set(self.durable.get() + bytes);
    }

    pub fn outstanding(&self) -> i64 {
        self.input.get() - self.durable.get()
    }

    pub fn is_overdrawn(&self) -> bool {
        self.durable.get() > self.input.get()
    }
}

#[derive(Default)]
pub struct PopGate {
    deadline: Cell<f64>,
    owner: RefCell<String>,
}

impl PopGate {
    pub fn close(&self, owner: String, deadline: f64) {
        self.owner.replace(owner);
        self.deadline.set(deadline);
    }

    pub fn expire(&self) {
        self.deadline.set(0.0);
    }

    pub fn disown(&self) {
        self.owner.replace(String::new());
    }

    pub fn deadline(&self) -> f64 {
        self.deadline.get()
    }

    pub fn owner(&self) -> String {
        self.owner.borrow().clone()
    }
}

pub struct Shared<H: Host> {
    pub host: H,
    pub edition: Edition<H>,
    pub tuning: Tuning,
    pub bytes: Balance,
    pub overhead: Balance,
    pub storage: Rc<dyn Storage>,
    pub queue: Rc<dyn Queue>,
    pub facility: Rc<dyn Facility>,
    pub backlog: Backlog,
    pub registry: Registry<H>,
    pub enrolled: Trigger,
    pub commits_begun: Cell<Version>,
    pub commits: Rc<Notified<Version>>,
    pub pop_gate: PopGate,
    pub peek_streams: Cell<i64>,
    pub terminated: Cell<bool>,
    pub volatile_bytes: Cell<i64>,
    pub storage_lock: Rc<Permits<H>>,
    pub recovery_version: Cell<Option<Version>>,
    pub peek_memory: Rc<Permits<H>>,
    pub router_reads: Rc<Permits<H>>,
}

impl<H: Host> Shared<H> {
    pub fn new(
        host: H,
        tuning: Tuning,
        storage: Rc<dyn Storage>,
        queue: Rc<dyn Queue>,
        facility: Rc<dyn Facility>,
    ) -> Self {
        Self {
            peek_memory: Permits::new(host.clone(), tuning.peek_memory),
            router_reads: Permits::new(host.clone(), tuning.router_reads),
            storage_lock: Permits::new(host.clone(), 1),
            volatile_bytes: Cell::new(tuning.spill_threshold),
            recovery_version: Cell::new(None),
            host,
            edition: Edition::default(),
            tuning,
            bytes: Balance::default(),
            overhead: Balance::default(),
            storage,
            queue,
            facility,
            backlog: Backlog::new(tuning.longest_backlog),
            registry: Registry::default(),
            enrolled: Trigger::default(),
            commits_begun: Cell::new(Version(0)),
            commits: Rc::new(Notified::new(Version(0))),
            pop_gate: PopGate::default(),
            peek_streams: Cell::new(0),
            terminated: Cell::new(false),
        }
    }

    pub fn remove(&self, generation: &Generation<H>) -> usize {
        self.registry.remove(generation.settings.id);
        let remaining = self.registry.count();
        let idle = generation.marks.queue_committing.get() == Version(0);
        if remaining > 0 && idle {
            generation.reach(Milestone::QueueCommitted, Version::LAST);
        }
        remaining
    }

    pub async fn commit(&self, occasion: DeadlineUse, seconds: f64) -> Result<(), Fault> {
        let committed = match self.edition.deadline == occasion {
            true => self.storage.commit_within(Deadline {
                seconds,
                activity: c"TLogCommit",
            }),
            false => self.storage.commit(),
        };
        committed.await
    }

    pub async fn step_aside(&self, priority: Priority) -> Result<(), Fault> {
        match self.host.give_way(priority) {
            Some(turn) => turn.await,
            None => Ok(()),
        }
    }
}
