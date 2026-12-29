use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;
use crustacean_worker::errands::{
    Incumbent, Registry, linger, register_end, tolerate_missing_files, vacate_when_done,
};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
};

const HOST: FlowHost = FlowHost { id: [0; 2] };

#[repr(C)]
pub struct RawErrorDesk {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawPost {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_error_desk_drop(desk: *mut RawErrorDesk);
    fn crustacean_error_desk_conclude(desk: *mut RawErrorDesk, outcome: Outcome);
    fn crustacean_blob_manager_post_drop(post: *mut RawPost);
    fn crustacean_blob_manager_post_step_down(post: *mut RawPost);
}

struct FlowErrorDesk(NonNull<RawErrorDesk>);

impl Drop for FlowErrorDesk {
    fn drop(&mut self) {
        unsafe { crustacean_error_desk_drop(self.0.as_ptr()) };
    }
}

impl Registry for FlowErrorDesk {
    fn conclude(&self, outcome: Result<(), Fault>) {
        unsafe { crustacean_error_desk_conclude(self.0.as_ptr(), Outcome::from(outcome)) };
    }
}

struct FlowPost(NonNull<RawPost>);

impl Drop for FlowPost {
    fn drop(&mut self) {
        unsafe { crustacean_blob_manager_post_drop(self.0.as_ptr()) };
    }
}

impl Incumbent for FlowPost {
    fn step_down(&self) {
        unsafe { crustacean_blob_manager_post_step_down(self.0.as_ptr()) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_error_desk_hold(
    desk: NonNull<RawErrorDesk>,
    completion: RawCompletion,
    work: *mut RawOperation,
) -> u64 {
    completion.run::<()>(register_end(FlowErrorDesk(desk), finished(work)))
}

#[exported]
pub extern "C-unwind" fn crustacean_blob_manager_post_hold(
    post: NonNull<RawPost>,
    completion: RawCompletion,
    work: *mut RawOperation,
) -> u64 {
    completion.run::<()>(vacate_when_done(FlowPost(post), finished(work)))
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_linger(
    work: *mut RawOperation,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(linger(HOST, finished(work)))
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_tolerate_missing_files(
    coordinator: *mut RawOperation,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(tolerate_missing_files(HOST, finished(coordinator)))
}
