use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use answering::{Answering, answer};
use logging::{Logging, log};
use processing::{Processing, process};
use queueing::{Admission, Queueing, queue};
use resolving::{Resolving, resolve};

pub mod answering;
pub mod clock;
pub mod effects;
pub mod logging;
pub mod processing;
pub mod queueing;
pub mod resolving;
pub mod writing;

const COMPONENT: &str = "CommitProxyServer";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Phase {
    Queueing,
    Resolution,
    Processing,
    Logging,
    Replies,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Measure {
    Queueing,
    CommitVersion,
    Resolution,
    PostResolution,
    Processing,
    Logging,
    Replies,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Milestone {
    GettingVersion,
    GotVersion,
    Resolved,
    Processing,
    ForeignEffects,
    Rulings,
    OwnEffects,
    Assigned,
    StoredState,
    Logged,
    Announced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Queue {
    Versions,
    Logs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Encryption {
    Disabled,
    DomainAware,
    ClusterAware,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Domain(pub i64);

impl Domain {
    pub const UNKNOWN: Self = Self(-1);
    pub const SYSTEM: Self = Self(-2);
    pub const HEADER: Self = Self(-3);
    pub const DEFAULT: Self = Self(-4);
}

pub trait BatchDesk: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn size(&self) -> usize;
    fn encryption(&self) -> Encryption;
    fn tenant(&self, transaction: usize) -> Option<Domain>;
    fn begin(&self, phase: Phase);
    fn end(&self);
    fn mark(&self, milestone: Milestone);
    fn measure(&self, measure: Measure, seconds: f64);
    fn behind(&self, queue: Queue) -> i64;
    fn turn(&self, queue: Queue) -> Operation<()>;
    fn release_memory(&self);
}

struct Visit<'a, D: BatchDesk>(&'a D);

impl<'a, D: BatchDesk> Visit<'a, D> {
    fn begin(desk: &'a D, phase: Phase) -> Self {
        desk.begin(phase);
        Self(desk)
    }
}

impl<D: BatchDesk> Drop for Visit<'_, D> {
    fn drop(&mut self) {
        self.0.end();
    }
}

pub trait Batch: Queueing + Resolving + Processing + Logging + Answering {
    fn open(&self);
}

pub async fn commit(batch: impl Batch) -> Result<(), Fault> {
    batch.host().pause(0.0, Priority::PROXY_COMMIT).await?;
    batch.open();
    match queue(&batch).await? {
        Admission::Refused => {
            batch.release_memory();
            Ok(())
        }
        Admission::Granted => {
            resolve(&batch).await?;
            let processed = process(&batch).await?;
            log(&batch).await?;
            answer(&batch, processed).await
        }
    }
}
