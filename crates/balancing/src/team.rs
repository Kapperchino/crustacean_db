use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_transport::{failure::Endpoint, station::Availability};

use crate::comparison::Examination;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Distance {
    SameMachine,
    SameDatacenter,
    Distant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Freshness {
    MayBeStale,
    AlwaysFresh,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Delivery {
    AtLeastOnce,
    AtMostOnce,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trouble {
    Lost(Fault),
    Refused(Fault),
}

impl Trouble {
    pub fn fault(self) -> Fault {
        match self {
            Self::Lost(fault) | Self::Refused(fault) => fault,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Appraisal {
    pub penalty: Option<f64>,
    pub trouble: Option<Trouble>,
}

impl Appraisal {
    pub fn code(&self) -> Option<ErrorCode> {
        self.trouble.map(|trouble| trouble.fault().code)
    }

    pub fn may_have_been_delivered(&self) -> bool {
        matches!(
            self.code(),
            Some(ErrorCode::BROKEN_PROMISE | ErrorCode::REQUEST_MAYBE_DELIVERED)
        )
    }

    pub fn is_behind(&self) -> bool {
        self.code() == Some(ErrorCode::PROCESS_BEHIND)
    }

    pub fn is_response(&self) -> bool {
        !self.may_have_been_delivered() && !self.is_behind()
    }

    pub fn is_from_the_future(&self) -> bool {
        self.is_behind() || self.code() == Some(ErrorCode::FUTURE_VERSION)
    }
}

pub trait Answer: 'static {
    fn appraisal(&self) -> Appraisal;
    fn load(&self) -> Option<i64>;
}

pub trait Panel: Host {
    type Pending: Clone + 'static;
    type Answer: Answer;

    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn endpoint(&self, member: usize) -> Endpoint;
    fn availability(&self, member: usize) -> Availability;
    fn becomes_available(&self, member: usize) -> Operation<()>;
    fn ask(&self, member: usize) -> Self::Pending;
    fn answer(&self, pending: &Self::Pending) -> Operation<Self::Answer>;
    fn renew(&self);
}

pub trait Team: Panel {
    type Twin: Clone + 'static;
    type Examination: Examination<Answer = Self::Answer>;

    fn nearby(&self) -> usize;
    fn distance(&self, member: usize) -> Distance;
    fn freshness(&self) -> Freshness;
    fn describe(&self) -> String;
    fn examine(&self, twin: &Self::Twin, primary: &Self::Pending, token: u64) -> Self::Examination;
}
