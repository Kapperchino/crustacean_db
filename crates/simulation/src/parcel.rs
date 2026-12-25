use std::{ffi::c_void, marker::PhantomData};

use crustacean_runtime::host::Operation;
use futures::{FutureExt, TryFutureExt};

use crate::flow::{RawOperation, started};

unsafe extern "C-unwind" {
    fn crustacean_scan_parcel_contents(parcel: *const c_void) -> *const c_void;
    fn crustacean_scan_parcel_drop(parcel: *mut c_void);
}

pub struct Parcel<T> {
    raw: *mut c_void,
    contents: PhantomData<T>,
}

impl<T> Parcel<T> {
    fn received(raw: u64) -> Self {
        Self {
            raw: raw as *mut c_void,
            contents: PhantomData,
        }
    }

    pub fn contents(&self) -> *const T {
        unsafe { crustacean_scan_parcel_contents(self.raw) }.cast()
    }
}

impl<T> Drop for Parcel<T> {
    fn drop(&mut self) {
        unsafe { crustacean_scan_parcel_drop(self.raw) };
    }
}

pub unsafe fn delivered<T: 'static>(operation: *mut RawOperation) -> Operation<Parcel<T>> {
    started(operation).map_ok(Parcel::received).boxed_local()
}

pub unsafe fn unpacked<T: 'static, U: 'static>(
    operation: *mut RawOperation,
    unpack: impl FnOnce(&T) -> U + 'static,
) -> Operation<U> {
    unsafe { delivered(operation) }
        .map_ok(|parcel| unpack(unsafe { &*parcel.contents() }))
        .boxed_local()
}
