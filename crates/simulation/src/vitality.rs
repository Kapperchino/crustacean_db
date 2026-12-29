use std::ffi::c_void;

use crustacean_exported::exported;
use crustacean_runtime::{host::Operation, priority::Priority};
use crustacean_worker::vitality::{
    Condemned, Condition, Monitored, Patient, Pulse, Rounds, Ward, keep_waiting,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::flagged,
};

type RawWard = c_void;
type RawPatient = c_void;

unsafe extern "C-unwind" {
    fn crustacean_vitality_ward_close(ward: *mut RawWard);
    fn crustacean_vitality_ward_arrival(ward: *mut RawWard) -> *mut RawOperation;
    fn crustacean_vitality_ward_admit(ward: *mut RawWard) -> usize;
    fn crustacean_vitality_ward_release_oldest(ward: *mut RawWard);
    fn crustacean_vitality_patient_close(patient: *mut RawPatient);
    fn crustacean_vitality_patient_pulse(patient: *mut RawPatient) -> *mut RawOperation;
    fn crustacean_vitality_patient_mourn(patient: *mut RawPatient);
    fn crustacean_vitality_patient_failed(patient: *mut RawPatient) -> i32;
    fn crustacean_vitality_patient_change(patient: *mut RawPatient) -> *mut RawOperation;
    fn crustacean_vitality_patient_publish(patient: *mut RawPatient, failed: i32);
    fn crustacean_vitality_patient_respite(patient: *mut RawPatient) -> *mut RawOperation;
}

struct FlowWard(*mut RawWard);

impl Ward for FlowWard {
    fn arrival(&self) -> Operation<()> {
        finished(unsafe { crustacean_vitality_ward_arrival(self.0) })
    }

    fn admit(&self) -> usize {
        unsafe { crustacean_vitality_ward_admit(self.0) }
    }

    fn release_oldest(&self) {
        unsafe { crustacean_vitality_ward_release_oldest(self.0) };
    }
}

impl Drop for FlowWard {
    fn drop(&mut self) {
        unsafe { crustacean_vitality_ward_close(self.0) };
    }
}

struct FlowPatient {
    host: FlowHost,
    raw: *mut RawPatient,
}

impl FlowPatient {
    fn diagnosis(&self) -> Condition {
        let failed = unsafe { crustacean_vitality_patient_failed(self.raw) };
        flagged(failed, Condition::Failed, Condition::Reachable)
    }
}

impl Patient for FlowPatient {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn pulse(&self) -> Operation<Pulse> {
        started(unsafe { crustacean_vitality_patient_pulse(self.raw) })
            .map_ok(|answered| match answered {
                0 => Pulse::Lost,
                _ => Pulse::Beating,
            })
            .boxed_local()
    }

    fn mourn(&self) {
        unsafe { crustacean_vitality_patient_mourn(self.raw) };
    }
}

impl Monitored for FlowPatient {
    fn condition(&self) -> Condition {
        self.diagnosis()
    }

    fn condition_change(&self) -> Operation<()> {
        finished(unsafe { crustacean_vitality_patient_change(self.raw) })
    }

    fn publish(&self, condition: Condition) {
        let failed = i32::from(condition == Condition::Failed);
        unsafe { crustacean_vitality_patient_publish(self.raw, failed) };
    }
}

impl Condemned for FlowPatient {
    fn condition(&self) -> Condition {
        self.diagnosis()
    }

    fn respite(&self) -> Operation<()> {
        finished(unsafe { crustacean_vitality_patient_respite(self.raw) })
    }
}

impl Drop for FlowPatient {
    fn drop(&mut self) {
        unsafe { crustacean_vitality_patient_close(self.raw) };
    }
}

#[repr(C)]
pub struct RawRounds {
    patient: *mut RawPatient,
    interval: f64,
    priority: i32,
}

impl From<RawRounds> for (Rounds, FlowPatient) {
    fn from(raw: RawRounds) -> Self {
        let rounds = Rounds {
            interval: raw.interval,
            priority: Priority(raw.priority),
        };
        let patient = FlowPatient {
            host: FlowHost { id: [0; 2] },
            raw: raw.patient,
        };
        (rounds, patient)
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_vitality_wait(
    ward: *mut RawWard,
    capacity: usize,
    completion: RawCompletion,
) -> u64 {
    completion.run(keep_waiting(FlowWard(ward), capacity))
}

#[exported]
pub extern "C-unwind" fn crustacean_vitality_until_failure(
    raw: RawRounds,
    completion: RawCompletion,
) -> u64 {
    let (rounds, patient) = raw.into();
    completion.run(async move { rounds.until_failure(&patient).await })
}

#[exported]
pub extern "C-unwind" fn crustacean_vitality_until_condemned(
    raw: RawRounds,
    completion: RawCompletion,
) -> u64 {
    let (rounds, patient) = raw.into();
    completion.run(async move { rounds.until_condemned(&patient).await })
}

#[exported]
pub extern "C-unwind" fn crustacean_vitality_track(
    raw: RawRounds,
    completion: RawCompletion,
) -> u64 {
    let (rounds, patient) = raw.into();
    completion.run(async move { rounds.track(&patient).await })
}
