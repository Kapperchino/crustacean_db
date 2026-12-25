use crustacean_core::version::Version;
use crustacean_runtime::host::Operation;

use crate::{
    request::{Mark, Request, Ticket, Urgency},
    strain::Throttling,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Enrolment {
    Pending,
    Enrolled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    Asking,
    EpochConfirmed,
    Answered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Metric {
    Asked,
    Answered,
    Refused,
    Throttled,
    Batches,
    Entered(Urgency),
    Left(Urgency),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Timing {
    EpochConfirmation,
    VersionReply,
    Queue(Urgency),
    Answer(Urgency),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Live {
    pub version: Version,
    pub known_committed: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reading {
    pub version: Version,
    pub busyness: i32,
    pub throttling: Throttling,
}

pub trait Inquiry<R>: 'static {
    fn live(&self) -> Operation<Live>;
    fn reply(&self, request: R, reading: Reading);
}

pub trait Station: 'static {
    type Request: Request;
    type Inquiry: Inquiry<Self::Request>;

    fn employ(&self, work: Operation<()>);
    fn next_change(&self) -> Operation<()>;
    fn enrolment(&self) -> Enrolment;
    fn proxies(&self) -> usize;
    fn is_hurried(&self) -> bool;
    fn load(&self) -> f64;
    fn confirm_epoch(&self, mark: Option<Mark>) -> Operation<()>;
    fn inquire(&self, tickets: &[Ticket<Self::Request>], mark: Option<Mark>) -> Self::Inquiry;
    fn trace(&self, mark: Mark, stage: Stage);
    fn count(&self, metric: Metric, amount: i64);
    fn time(&self, timing: Timing, seconds: f64);
}
