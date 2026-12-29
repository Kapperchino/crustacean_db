use std::{
    cell::RefCell,
    ffi::{CStr, c_char},
};

use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;
use crustacean_worker::{
    role::{Beginning, Departure, Ending, Role, Roster, Trait},
    supervision::{Aftermath, Charge, Disk, StorageTimeout, Verdict, supervised},
};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Items, flagged},
    worker::{RawText, RawUid, Texts, owned, raw, required},
};

const HOST: FlowHost = FlowHost { id: [0; 2] };

thread_local! {
    static ROSTER: RefCell<Roster> = RefCell::default();
}

unsafe extern "C-unwind" {
    fn crustacean_worker_disk_timed_out() -> i32;
}

#[repr(C)]
pub struct RawTrait {
    name: *const c_char,
    value: RawText,
}

#[repr(C)]
pub struct RawBeginning {
    role: RawText,
    id: RawUid,
    worker: RawUid,
    origination: RawText,
    traits: Items<RawTrait>,
}

#[repr(C)]
pub struct RawEnding {
    role: RawText,
    id: RawUid,
    reason: RawText,
    expected: i32,
    fault: Outcome,
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_role_begin(raw: &RawBeginning) {
    let traits = unsafe { raw.traits.as_slice() }.iter();
    let beginning = Beginning {
        role: required(Role::called(&owned(&raw.role))),
        id: raw.id.into(),
        worker: raw.worker.into(),
        origination: owned(&raw.origination),
        traits: traits
            .map(|raw| Trait {
                name: unsafe { CStr::from_ptr(raw.name) }.to_owned(),
                value: unsafe { raw.value.to_bytes() }.into(),
            })
            .collect(),
    };
    ROSTER.with_borrow_mut(|roster| roster.begin(&HOST, beginning));
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_role_end(raw: &RawEnding) {
    let ending = Ending {
        role: required(Role::called(&owned(&raw.role))),
        id: raw.id.into(),
        reason: owned(&raw.reason),
        departure: flagged(raw.expected, Departure::Expected, Departure::Unexpected),
        fault: raw.fault.finished().err(),
    };
    ROSTER.with_borrow_mut(|roster| roster.end(&HOST, ending));
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_roles(names: Texts) {
    names.extend([raw(&ROSTER.with_borrow(Roster::names))]);
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_roles_with_ids(names: Texts) {
    names.extend([raw(&ROSTER.with_borrow(Roster::names_with_ids))]);
}

#[repr(C)]
pub struct RawCharge {
    id: RawUid,
    work: *mut RawOperation,
    store: *mut RawOperation,
    closed: *mut RawOperation,
    longest_delay: f64,
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_supervise(
    raw: RawCharge,
    completion: RawCompletion,
) -> u64 {
    let charge = Charge {
        id: raw.id.into(),
        work: finished(raw.work),
        store: finished(raw.store),
        closed: finished(raw.closed),
        longest_delay: raw.longest_delay,
    };
    completion.run(supervised(HOST, charge))
}

#[repr(C)]
pub struct RawJudgement {
    fault: Outcome,
    expected: i32,
    stops_worker: i32,
}

pub fn disk() -> Disk {
    let timed_out = unsafe { crustacean_worker_disk_timed_out() };
    flagged(timed_out, Disk::TimedOut, Disk::Responsive)
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_judge(
    role: RawText,
    fault: Outcome,
    storage_reboots: i32,
) -> RawJudgement {
    let reported = fault
        .finished()
        .err()
        .ok_or_else(|| Fault::violated("a judged role ended with an error"));
    let verdict = Verdict::on(
        required(Role::called(&owned(&role))),
        required(reported),
        disk,
        flagged(
            storage_reboots,
            StorageTimeout::RebootsWorker,
            StorageTimeout::Tolerated,
        ),
    );
    RawJudgement {
        fault: verdict.fault.into(),
        expected: i32::from(verdict.departure == Departure::Expected),
        stops_worker: i32::from(verdict.aftermath == Aftermath::StopWorker),
    }
}
