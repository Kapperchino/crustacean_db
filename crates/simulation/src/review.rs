use std::ffi::c_void;

use crustacean_cluster_controller::{
    review::{Agenda, Duty, Review, Timing},
    scene::Patience,
};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{completed, flagged},
};

#[repr(C)]
pub struct RawAgenda {
    context: *mut c_void,
    last_recruitment: extern "C-unwind" fn(*mut c_void) -> f64,
    patient: extern "C-unwind" fn(*mut c_void) -> i32,
    good_time: extern "C-unwind" fn(*mut c_void) -> *mut RawOperation,
    perform: extern "C-unwind" fn(*mut c_void, i32) -> i32,
    interval: f64,
    quiet: f64,
}

struct FlowAgenda {
    host: FlowHost,
    raw: RawAgenda,
}

impl Agenda for FlowAgenda {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn last_recruitment(&self) -> f64 {
        (self.raw.last_recruitment)(self.raw.context)
    }

    fn patience(&self) -> Patience {
        let patient = (self.raw.patient)(self.raw.context);
        flagged(patient, Patience::Waiting, Patience::Exhausted)
    }

    fn good_time(&self) -> Operation<()> {
        finished((self.raw.good_time)(self.raw.context))
    }

    fn perform(&self, duty: Duty) -> Result<(), Fault> {
        completed((self.raw.perform)(self.raw.context, duty as i32))
    }
}

impl RawAgenda {
    fn review(self, duties: &'static [Duty]) -> Review<FlowAgenda> {
        Review {
            timing: Timing {
                interval: self.interval,
                quiet: self.quiet,
            },
            duties,
            agenda: FlowAgenda {
                host: FlowHost { id: [0, 0] },
                raw: self,
            },
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_review(raw: RawAgenda, completion: RawCompletion) -> u64 {
    completion.run(raw.review(Duty::LOCAL).hold())
}

#[exported]
pub extern "C-unwind" fn crustacean_review_remote(
    raw: RawAgenda,
    completion: RawCompletion,
) -> u64 {
    completion.run(raw.review(Duty::REMOTE).hold())
}
