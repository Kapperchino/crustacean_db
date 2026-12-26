use std::ffi::c_void;

use crustacean_runtime::{host::Operation, question::Question};

pub type RawRequest = c_void;

unsafe extern "C-unwind" {
    fn crustacean_request_drop(request: *mut RawRequest);
}

struct HeldRequest(*mut RawRequest);

impl Drop for HeldRequest {
    fn drop(&mut self) {
        unsafe { crustacean_request_drop(self.0) };
    }
}

pub fn questioned<T>(ask: impl FnOnce(*mut *mut RawRequest) -> Operation<T>) -> Question<T> {
    let mut request = std::ptr::null_mut();
    let answer = ask(&raw mut request);
    Question {
        answer,
        request: Box::new(HeldRequest(request)),
    }
}
