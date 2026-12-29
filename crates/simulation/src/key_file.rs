use std::ptr::NonNull;

use crustacean_authorization::key_file::{Extent, Files, KeyFile, Written, keep_fresh};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    storage_feeds::failed,
};

#[repr(C)]
pub struct RawKeyFile {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_authority_file_drop(file: *mut RawKeyFile);
    fn crustacean_authority_file_is_reachable(file: *mut RawKeyFile) -> u32;
    fn crustacean_authority_file_interval(file: *mut RawKeyFile) -> f64;
    fn crustacean_authority_file_largest(file: *mut RawKeyFile) -> i64;
    fn crustacean_authority_file_written(file: *mut RawKeyFile) -> *mut RawOperation;
    fn crustacean_authority_file_open(file: *mut RawKeyFile) -> *mut RawOperation;
    fn crustacean_authority_file_size(file: *mut RawKeyFile) -> *mut RawOperation;
    fn crustacean_authority_file_read(file: *mut RawKeyFile, size: usize) -> *mut RawOperation;
    fn crustacean_authority_file_apply(file: *mut RawKeyFile) -> Outcome;
    fn crustacean_authority_file_report_lost(file: *mut RawKeyFile);
    fn crustacean_authority_file_report_empty(file: *mut RawKeyFile);
    fn crustacean_authority_file_report_failure(file: *mut RawKeyFile, fault: Outcome, count: u32);
}

struct FlowKeyFile {
    file: NonNull<RawKeyFile>,
    host: FlowHost,
}

impl FlowKeyFile {
    fn raw(&self) -> *mut RawKeyFile {
        self.file.as_ptr()
    }
}

impl Drop for FlowKeyFile {
    fn drop(&mut self) {
        unsafe { crustacean_authority_file_drop(self.raw()) };
    }
}

impl KeyFile for FlowKeyFile {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn files(&self) -> Files {
        match unsafe { crustacean_authority_file_is_reachable(self.raw()) } {
            0 => Files::Missing,
            _ => Files::Reachable,
        }
    }

    fn interval(&self) -> f64 {
        unsafe { crustacean_authority_file_interval(self.raw()) }
    }

    fn written(&self) -> Operation<Written> {
        started(unsafe { crustacean_authority_file_written(self.raw()) })
            .map_ok(|written| Written(written as i64))
            .boxed_local()
    }

    fn report_lost(&self) {
        unsafe { crustacean_authority_file_report_lost(self.raw()) };
    }

    fn extent(&self) -> Operation<Extent> {
        let file = self.raw();
        let opened = finished(unsafe { crustacean_authority_file_open(file) });
        async move {
            opened.await?;
            let size = started(unsafe { crustacean_authority_file_size(file) }).await?;
            let largest = unsafe { crustacean_authority_file_largest(file) };
            Ok(Extent::new(size as i64, largest))
        }
        .boxed_local()
    }

    fn report_empty(&self) {
        unsafe { crustacean_authority_file_report_empty(self.raw()) };
    }

    fn adopt(&self, size: usize) -> Operation<()> {
        let file = self.raw();
        let read = finished(unsafe { crustacean_authority_file_read(file, size) });
        async move {
            read.await?;
            unsafe { crustacean_authority_file_apply(file) }.finished()
        }
        .boxed_local()
    }

    fn report_failure(&self, fault: &Fault, count: u32) {
        unsafe { crustacean_authority_file_report_failure(self.raw(), failed(fault), count) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_authority_file_keep_fresh(
    file: NonNull<RawKeyFile>,
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost { id: [0; 2] };
    let kept = keep_fresh(FlowKeyFile { file, host });
    completion.run::<()>(kept.map_ok(|never| match never {}))
}
