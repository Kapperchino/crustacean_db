use crustacean_exported::exported;
use std::ffi::c_void;

use crustacean_ratekeeper::{
    allowance::Release,
    gate::{Quota, TagGate, Verdict},
};

use super::{clock::now, tag::RawTag};
use crate::memory::Items;

#[repr(C)]
pub struct RawRequest {
    opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_rate_version_request_drop(request: *mut RawRequest);
}

pub struct Request(*mut RawRequest);

impl Request {
    fn hand_over(self) -> *mut RawRequest {
        let request = self.0;
        std::mem::forget(self);
        request
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        unsafe { crustacean_rate_version_request_drop(self.0) };
    }
}

type Gate = TagGate<Request>;

#[repr(C)]
pub struct RawQuota {
    tag: RawTag,
    rate: f64,
}

#[repr(C)]
pub struct Dismisser {
    context: *mut c_void,
    dismiss: extern "C-unwind" fn(*mut c_void, *mut RawRequest, waited: f64, rejected: i32),
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_gate_open(
    release: Release,
    longest_wait: f64,
) -> *mut Gate {
    Box::into_raw(Box::new(TagGate::new(release, longest_wait)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rate_gate_close(gate: *mut Gate) {
    drop(unsafe { Box::from_raw(gate) });
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_gate_size(gate: &Gate) -> u32 {
    gate.len() as u32
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rate_gate_update_rates(
    gate: &mut Gate,
    quotas: Items<RawQuota>,
) {
    let quotas: Vec<Quota> = unsafe { quotas.as_slice() }
        .iter()
        .map(|quota| Quota {
            tag: unsafe { quota.tag.name() }.to_tag(),
            rate: quota.rate,
        })
        .collect();
    gate.update_rates(&quotas, now());
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rate_gate_admit(
    gate: &mut Gate,
    tag: RawTag,
    count: u32,
    request: *mut RawRequest,
) {
    let tag = unsafe { tag.name() }.to_tag();
    gate.admit(&tag, count, Request(request), now());
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rate_gate_release(
    gate: *mut Gate,
    elapsed: f64,
    dismisser: Dismisser,
) {
    let dismissed = unsafe { &mut *gate }.release(elapsed, now());
    dismissed.into_iter().for_each(|dismissal| {
        let rejected = match dismissal.verdict {
            Verdict::Released => 0,
            Verdict::Rejected => 1,
        };
        let request = dismissal.request.hand_over();
        (dismisser.dismiss)(dismisser.context, request, dismissal.waited, rejected);
    });
}
