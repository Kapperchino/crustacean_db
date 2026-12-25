use std::ffi::c_void;

use crustacean_cluster_controller::{
    pacing::Interlude,
    refusal::Refusal,
    scene::Patience,
    vacancy::{Attempt, Persistence, Vacancy},
};
use crustacean_core::error::ErrorCode;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::flagged,
};

#[repr(C)]
pub struct RawVacancy {
    context: *mut c_void,
    attempt: extern "C-unwind" fn(*mut c_void) -> i32,
    patient: extern "C-unwind" fn(*mut c_void) -> i32,
    queue: extern "C-unwind" fn(*mut c_void) -> *mut RawOperation,
    note_retry: extern "C-unwind" fn(*mut c_void, i32),
    release: extern "C-unwind" fn(*mut c_void),
    interlude: f64,
    laps: i32,
}

struct FlowVacancy {
    host: FlowHost,
    raw: RawVacancy,
}

impl Vacancy for FlowVacancy {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn attempt(&self) -> Result<Attempt, Fault> {
        let fault = Fault::genuine(ErrorCode((self.raw.attempt)(self.raw.context)));
        let known = [
            (Fault::genuine(ErrorCode::SUCCESS), Attempt::Filled),
            (Refusal::NoMoreServers.into(), Attempt::Unavailable),
            (Refusal::OperationFailed.into(), Attempt::Inadequate),
        ];
        known
            .into_iter()
            .find_map(|(code, attempt)| (code == fault).then_some(attempt))
            .ok_or(fault)
    }

    fn patience(&self) -> Patience {
        let patient = (self.raw.patient)(self.raw.context);
        flagged(patient, Patience::Waiting, Patience::Exhausted)
    }

    fn queue(&self) -> Operation<()> {
        finished((self.raw.queue)(self.raw.context))
    }

    fn note_retry(&self, refusal: Refusal) {
        (self.raw.note_retry)(self.raw.context, Fault::from(refusal).code.0);
    }
}

impl Drop for FlowVacancy {
    fn drop(&mut self) {
        (self.raw.release)(self.raw.context);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_fill_vacancy(
    raw: RawVacancy,
    completion: RawCompletion,
) -> u64 {
    let interlude = Interlude {
        seconds: raw.interlude,
        laps: u32::try_from(raw.laps).unwrap_or(0),
    };
    let vacancy = FlowVacancy {
        host: FlowHost { id: [0, 0] },
        raw,
    };
    completion.run(Persistence { vacancy, interlude }.fill())
}
