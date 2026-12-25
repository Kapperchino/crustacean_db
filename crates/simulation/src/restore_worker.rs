use std::{
    ffi::{CStr, c_char, c_void},
    ptr::NonNull,
};

use bytes::Bytes;
use crustacean_backup::{
    restore::candidate::{Candidate, Standing},
    uid::Uid,
};
use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;

use crate::{
    database::FlowDatabase,
    flow::{Delivery, Outcome, RawCompletion},
    host::FlowHost,
    memory::Items,
};

unsafe extern "C-unwind" {
    fn crustacean_restore_worker_decode(
        worker: *mut c_void,
        stored: Items<u8>,
        id: *mut Uid,
    ) -> Outcome;
    fn crustacean_restore_explain(code: i32) -> *const c_char;
    fn crustacean_restore_worker_enlist(roster: *mut c_void, stored: Items<u8>) -> Outcome;
}

fn explain(fault: Fault) -> String {
    let text = unsafe { CStr::from_ptr(crustacean_restore_explain(fault.code.0)) };
    text.to_string_lossy().into_owned()
}

#[repr(C)]
pub struct RawCandidate {
    id: Uid,
    database: NonNull<c_void>,
    interface: Items<u8>,
    row_limit: i64,
}

impl RawCandidate {
    unsafe fn to_candidate(&self) -> Candidate<FlowHost, FlowDatabase> {
        Candidate {
            host: FlowHost { id: self.id.0 },
            database: unsafe { FlowDatabase::retained(self.database) },
            id: self.id,
            interface: unsafe { self.interface.to_bytes() },
            row_limit: self.row_limit as usize,
            explain,
        }
    }
}

impl Delivery for Standing {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        match self {
            Self::Leader => 1,
            Self::Follower => 0,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_candidate_wait_for_orders(
    candidate: RawCandidate,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { candidate.to_candidate() }.wait_for_orders())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_candidate_stand(
    candidate: RawCandidate,
    delay_seconds: f64,
    leader: NonNull<c_void>,
    completion: RawCompletion,
) -> u64 {
    let recognize = move |stored: &Bytes| {
        let mut id = Uid::default();
        let stored = stored.as_ref().into();
        unsafe { crustacean_restore_worker_decode(leader.as_ptr(), stored, &mut id) }
            .finished()
            .map(|()| id)
    };
    completion.run(unsafe { candidate.to_candidate() }.stand(delay_seconds, recognize))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_candidate_gather(
    candidate: RawCandidate,
    minimum: i64,
    roster: NonNull<c_void>,
    completion: RawCompletion,
) -> u64 {
    let enlist = move |stored: &Bytes| {
        unsafe { crustacean_restore_worker_enlist(roster.as_ptr(), stored.as_ref().into()) }
            .finished()
    };
    completion.run(unsafe { candidate.to_candidate() }.gather(minimum as usize, enlist))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_candidate_retire(
    candidate: RawCandidate,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { candidate.to_candidate() }.retire())
}
