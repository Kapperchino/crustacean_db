use std::ptr::NonNull;

use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::{
    checkpoint_making::{
        Creation, Deletion, Dump, Extent, Sampling, create_checkpoint, delete_checkpoint,
        dump_sample,
    },
    checkpoint_serving::{
        Content, Inquiry, Lookup, Transfer, describe_checkpoint, send_checkpoint,
    },
};
use futures::TryFutureExt;

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    storage_feeds::failed,
};

#[repr(C)]
pub struct RawInquiry {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_checkpoint_inquiry_drop(source: *mut RawInquiry);
    fn crustacean_storage_checkpoint_inquiry_version(source: *mut RawInquiry) -> i64;
    fn crustacean_storage_checkpoint_inquiry_made_durable(
        source: *mut RawInquiry,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_checkpoint_inquiry_report(source: *mut RawInquiry) -> Outcome;
    fn crustacean_storage_checkpoint_inquiry_check(source: *mut RawInquiry) -> Outcome;
    fn crustacean_storage_checkpoint_inquiry_answer(source: *mut RawInquiry) -> u32;
    fn crustacean_storage_checkpoint_inquiry_fail(source: *mut RawInquiry, fault: Outcome);
}

struct FlowInquiry {
    source: NonNull<RawInquiry>,
}

impl FlowInquiry {
    fn raw(&self) -> *mut RawInquiry {
        self.source.as_ptr()
    }
}

impl Drop for FlowInquiry {
    fn drop(&mut self) {
        unsafe { crustacean_storage_checkpoint_inquiry_drop(self.raw()) };
    }
}

impl Inquiry for FlowInquiry {
    fn version(&self) -> Version {
        Version(unsafe { crustacean_storage_checkpoint_inquiry_version(self.raw()) })
    }

    fn made_durable(&self, version: Version) -> Operation<()> {
        finished(unsafe {
            crustacean_storage_checkpoint_inquiry_made_durable(self.raw(), version.0)
        })
    }

    fn report(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_checkpoint_inquiry_report(self.raw()) }.finished()
    }

    fn check(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_checkpoint_inquiry_check(self.raw()) }.finished()
    }

    fn answer(&self) -> Lookup {
        match unsafe { crustacean_storage_checkpoint_inquiry_answer(self.raw()) } {
            0 => Lookup::Missing,
            _ => Lookup::Found,
        }
    }

    fn fail(&self, fault: &Fault) {
        unsafe { crustacean_storage_checkpoint_inquiry_fail(self.raw(), failed(fault)) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_checkpoint_inquiry_run(
    source: NonNull<RawInquiry>,
    completion: RawCompletion,
) -> u64 {
    let source = FlowInquiry { source };
    completion.run::<()>(describe_checkpoint(source))
}

#[repr(C)]
pub struct RawTransfer {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_checkpoint_transfer_drop(source: *mut RawTransfer);
    fn crustacean_storage_checkpoint_transfer_content(source: *mut RawTransfer) -> u32;
    fn crustacean_storage_checkpoint_transfer_take_slot(
        source: *mut RawTransfer,
    ) -> *mut RawOperation;
    fn crustacean_storage_checkpoint_transfer_hold_slot(source: *mut RawTransfer);
    fn crustacean_storage_checkpoint_transfer_find(source: *mut RawTransfer) -> Outcome;
    fn crustacean_storage_checkpoint_transfer_open(source: *mut RawTransfer) -> *mut RawOperation;
    fn crustacean_storage_checkpoint_transfer_start(source: *mut RawTransfer) -> Outcome;
    fn crustacean_storage_checkpoint_transfer_next(source: *mut RawTransfer) -> *mut RawOperation;
    fn crustacean_storage_checkpoint_transfer_has_room(
        source: *mut RawTransfer,
    ) -> *mut RawOperation;
    fn crustacean_storage_checkpoint_transfer_send(source: *mut RawTransfer) -> Outcome;
    fn crustacean_storage_checkpoint_transfer_report_end(source: *mut RawTransfer, fault: Outcome);
    fn crustacean_storage_checkpoint_transfer_report_failure(
        source: *mut RawTransfer,
        fault: Outcome,
    );
    fn crustacean_storage_checkpoint_transfer_close(source: *mut RawTransfer) -> *mut RawOperation;
}

struct FlowTransfer {
    source: NonNull<RawTransfer>,
}

impl FlowTransfer {
    fn raw(&self) -> *mut RawTransfer {
        self.source.as_ptr()
    }
}

impl Drop for FlowTransfer {
    fn drop(&mut self) {
        unsafe { crustacean_storage_checkpoint_transfer_drop(self.raw()) };
    }
}

impl Transfer for FlowTransfer {
    fn content(&self) -> Content {
        match unsafe { crustacean_storage_checkpoint_transfer_content(self.raw()) } {
            0 => Content::Files,
            _ => Content::Rows,
        }
    }

    fn take_slot(&self) -> Option<Operation<()>> {
        NonNull::new(unsafe { crustacean_storage_checkpoint_transfer_take_slot(self.raw()) })
            .map(|operation| finished(operation.as_ptr()))
    }

    fn hold_slot(&self) {
        unsafe { crustacean_storage_checkpoint_transfer_hold_slot(self.raw()) };
    }

    fn find(&self) -> Result<Lookup, Fault> {
        unsafe { crustacean_storage_checkpoint_transfer_find(self.raw()) }
            .result()
            .map(|found| match found {
                0 => Lookup::Missing,
                _ => Lookup::Found,
            })
    }

    fn open(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_checkpoint_transfer_open(self.raw()) })
    }

    fn start(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_checkpoint_transfer_start(self.raw()) }.finished()
    }

    fn next(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_checkpoint_transfer_next(self.raw()) })
    }

    fn has_room(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_checkpoint_transfer_has_room(self.raw()) })
    }

    fn send(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_checkpoint_transfer_send(self.raw()) }.finished()
    }

    fn report_end(&self, fault: &Fault) {
        unsafe { crustacean_storage_checkpoint_transfer_report_end(self.raw(), failed(fault)) };
    }

    fn report_failure(&self, fault: &Fault) {
        unsafe { crustacean_storage_checkpoint_transfer_report_failure(self.raw(), failed(fault)) };
    }

    fn close(&self) -> Option<Operation<()>> {
        NonNull::new(unsafe { crustacean_storage_checkpoint_transfer_close(self.raw()) })
            .map(|operation| finished(operation.as_ptr()))
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_checkpoint_transfer_run(
    source: NonNull<RawTransfer>,
    completion: RawCompletion,
) -> u64 {
    let source = FlowTransfer { source };
    completion.run::<()>(send_checkpoint(source))
}

#[repr(C)]
pub struct RawDeletion {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_checkpoint_deletion_drop(source: *mut RawDeletion);
    fn crustacean_storage_checkpoint_deletion_version(source: *mut RawDeletion) -> i64;
    fn crustacean_storage_checkpoint_deletion_made_durable(
        source: *mut RawDeletion,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_checkpoint_deletion_announce(source: *mut RawDeletion);
    fn crustacean_storage_checkpoint_deletion_delete(source: *mut RawDeletion)
    -> *mut RawOperation;
    fn crustacean_storage_checkpoint_deletion_forget(source: *mut RawDeletion);
}

struct FlowDeletion {
    source: NonNull<RawDeletion>,
    host: FlowHost,
}

impl FlowDeletion {
    fn raw(&self) -> *mut RawDeletion {
        self.source.as_ptr()
    }
}

impl Drop for FlowDeletion {
    fn drop(&mut self) {
        unsafe { crustacean_storage_checkpoint_deletion_drop(self.raw()) };
    }
}

impl Deletion for FlowDeletion {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_storage_checkpoint_deletion_version(self.raw()) })
    }

    fn made_durable(&self, version: Version) -> Operation<()> {
        finished(unsafe {
            crustacean_storage_checkpoint_deletion_made_durable(self.raw(), version.0)
        })
    }

    fn announce(&self) {
        unsafe { crustacean_storage_checkpoint_deletion_announce(self.raw()) };
    }

    fn delete(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_checkpoint_deletion_delete(self.raw()) })
    }

    fn forget(&self) {
        unsafe { crustacean_storage_checkpoint_deletion_forget(self.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_checkpoint_deletion_run(
    source: NonNull<RawDeletion>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let source = FlowDeletion {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<()>(delete_checkpoint(source))
}

#[repr(C)]
pub struct RawCreation {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_checkpoint_creation_drop(source: *mut RawCreation);
    fn crustacean_storage_checkpoint_creation_announce(source: *mut RawCreation) -> Outcome;
    fn crustacean_storage_checkpoint_creation_start(source: *mut RawCreation) -> Outcome;
    fn crustacean_storage_checkpoint_creation_created(
        source: *mut RawCreation,
    ) -> *mut RawOperation;
    fn crustacean_storage_checkpoint_creation_register(source: *mut RawCreation) -> Outcome;
    fn crustacean_storage_checkpoint_creation_mark_failed(source: *mut RawCreation);
    fn crustacean_storage_checkpoint_creation_persist(source: *mut RawCreation) -> Outcome;
    fn crustacean_storage_checkpoint_creation_committed(
        source: *mut RawCreation,
    ) -> *mut RawOperation;
    fn crustacean_storage_checkpoint_creation_report_persisted(source: *mut RawCreation);
    fn crustacean_storage_checkpoint_creation_discard(source: *mut RawCreation, fault: Outcome);
}

struct FlowCreation {
    source: NonNull<RawCreation>,
}

impl FlowCreation {
    fn raw(&self) -> *mut RawCreation {
        self.source.as_ptr()
    }
}

impl Drop for FlowCreation {
    fn drop(&mut self) {
        unsafe { crustacean_storage_checkpoint_creation_drop(self.raw()) };
    }
}

impl Creation for FlowCreation {
    fn announce(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_checkpoint_creation_announce(self.raw()) }.finished()
    }

    fn start(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_checkpoint_creation_start(self.raw()) }.finished()
    }

    fn created(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_checkpoint_creation_created(self.raw()) })
    }

    fn register(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_checkpoint_creation_register(self.raw()) }.finished()
    }

    fn mark_failed(&self) {
        unsafe { crustacean_storage_checkpoint_creation_mark_failed(self.raw()) };
    }

    fn persist(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_checkpoint_creation_persist(self.raw()) }.finished()
    }

    fn committed(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_checkpoint_creation_committed(self.raw()) })
    }

    fn report_persisted(&self) {
        unsafe { crustacean_storage_checkpoint_creation_report_persisted(self.raw()) };
    }

    fn discard(&self, fault: &Fault) {
        unsafe { crustacean_storage_checkpoint_creation_discard(self.raw(), failed(fault)) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_checkpoint_creation_run(
    source: NonNull<RawCreation>,
    completion: RawCompletion,
) -> u64 {
    let source = FlowCreation { source };
    completion.run::<()>(create_checkpoint(source))
}

#[repr(C)]
pub struct RawSampling {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_checkpoint_sampling_drop(source: *mut RawSampling);
    fn crustacean_storage_checkpoint_sampling_retries(source: *mut RawSampling) -> u32;
    fn crustacean_storage_checkpoint_sampling_announce(source: *mut RawSampling);
    fn crustacean_storage_checkpoint_sampling_open(source: *mut RawSampling) -> Outcome;
    fn crustacean_storage_checkpoint_sampling_select(source: *mut RawSampling, range: usize);
    fn crustacean_storage_checkpoint_sampling_read(source: *mut RawSampling) -> *mut RawOperation;
    fn crustacean_storage_checkpoint_sampling_write(source: *mut RawSampling) -> Outcome;
    fn crustacean_storage_checkpoint_sampling_finish(source: *mut RawSampling) -> Outcome;
    fn crustacean_storage_checkpoint_sampling_report_failure(
        source: *mut RawSampling,
        fault: Outcome,
    );
}

struct FlowSampling {
    source: NonNull<RawSampling>,
    host: FlowHost,
}

impl FlowSampling {
    fn raw(&self) -> *mut RawSampling {
        self.source.as_ptr()
    }
}

impl Drop for FlowSampling {
    fn drop(&mut self) {
        unsafe { crustacean_storage_checkpoint_sampling_drop(self.raw()) };
    }
}

impl Sampling for FlowSampling {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn retries(&self) -> u32 {
        unsafe { crustacean_storage_checkpoint_sampling_retries(self.raw()) }
    }

    fn announce(&self) {
        unsafe { crustacean_storage_checkpoint_sampling_announce(self.raw()) };
    }

    fn open(&self) -> Result<usize, Fault> {
        unsafe { crustacean_storage_checkpoint_sampling_open(self.raw()) }
            .result()
            .map(|count| count as usize)
    }

    fn select(&self, range: usize) {
        unsafe { crustacean_storage_checkpoint_sampling_select(self.raw(), range) };
    }

    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_checkpoint_sampling_read(self.raw()) })
    }

    fn write(&self) -> Result<Extent, Fault> {
        unsafe { crustacean_storage_checkpoint_sampling_write(self.raw()) }
            .result()
            .map(|more| match more {
                0 => Extent::Complete,
                _ => Extent::Partial,
            })
    }

    fn finish(&self) -> Result<Dump, Fault> {
        unsafe { crustacean_storage_checkpoint_sampling_finish(self.raw()) }
            .result()
            .map(|written| match written {
                0 => Dump::Empty,
                _ => Dump::Written,
            })
    }

    fn report_failure(&self, fault: &Fault) {
        unsafe { crustacean_storage_checkpoint_sampling_report_failure(self.raw(), failed(fault)) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_checkpoint_sampling_run(
    source: NonNull<RawSampling>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let source = FlowSampling {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<u64>(dump_sample(source).map_ok(|dump| u64::from(dump == Dump::Written)))
}
