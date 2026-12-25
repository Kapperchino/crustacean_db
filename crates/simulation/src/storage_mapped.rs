use std::ptr::NonNull;

use bytes::Bytes;
use crustacean_core::{mapper::Shape, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage::table::Extent;
use crustacean_storage_server::{
    mapped::serve_mapped,
    visit::{Enforcement, MappedRequest, Mapping, Untupled, Whereabouts},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    memory::Items,
    storage_feeds::failed,
    storage_reads::{FlowTray, FlowVisit, RawSelected, RawTray, RawVisit},
};

#[repr(C)]
struct RawMapping {
    index_share: f64,
    parallel: usize,
    per_row: u32,
}

unsafe extern "C-unwind" {
    fn crustacean_storage_mapped_mapping(read: *mut RawVisit) -> RawMapping;
    fn crustacean_storage_mapped_mapper(read: *mut RawVisit) -> Items<u8>;
    fn crustacean_storage_mapped_report_untupled(
        read: *mut RawVisit,
        untupled: u32,
        text: Items<u8>,
    );
    fn crustacean_storage_mapped_receive(read: *mut RawVisit, tray: *mut RawTray, parallel: usize);
    fn crustacean_storage_mapped_clear(read: *mut RawVisit, place: usize);
    fn crustacean_storage_mapped_begin(
        read: *mut RawVisit,
        place: usize,
        is_range: u32,
        mapped: Items<u8>,
    ) -> Outcome;
    fn crustacean_storage_mapped_whereabouts(read: *mut RawVisit, place: usize) -> u32;
    fn crustacean_storage_mapped_ask_here(read: *mut RawVisit, place: usize) -> *mut RawOperation;
    fn crustacean_storage_mapped_ask_elsewhere(
        read: *mut RawVisit,
        place: usize,
    ) -> *mut RawOperation;
    fn crustacean_storage_mapped_finish(read: *mut RawVisit, place: usize, row: usize);
    fn crustacean_storage_mapped_end(read: *mut RawVisit, place: usize);
    fn crustacean_storage_mapped_take(read: *mut RawVisit, place: usize, row: usize) -> i32;
    fn crustacean_storage_mapped_conclude(read: *mut RawVisit, taken: usize, more: u32);
    fn crustacean_storage_mapped_report_failure(read: *mut RawVisit, fault: Outcome);
    fn crustacean_storage_mapped_tally_mapped(read: *mut RawVisit, rows: usize, bytes: i64);
    fn crustacean_storage_mapped_answer(read: *mut RawVisit);
    fn crustacean_storage_mapped_answer_empty(read: *mut RawVisit, version: i64);
}

fn whereabouts(elsewhere: u64) -> Whereabouts {
    match elsewhere {
        0 => Whereabouts::Here,
        _ => Whereabouts::Elsewhere,
    }
}

impl MappedRequest for FlowVisit {
    fn mapping(&self) -> Mapping {
        let raw = unsafe { crustacean_storage_mapped_mapping(self.raw()) };
        Mapping {
            index_share: raw.index_share,
            parallel: raw.parallel,
            enforcement: match raw.per_row {
                0 => Enforcement::PerBatch,
                _ => Enforcement::PerRow,
            },
        }
    }

    fn mapper(&self) -> Bytes {
        let text = unsafe { crustacean_storage_mapped_mapper(self.raw()) };
        unsafe { text.to_bytes() }
    }

    fn report_untupled(&self, untupled: Untupled, text: &Bytes) {
        let text = Items::from(text.as_ref());
        unsafe { crustacean_storage_mapped_report_untupled(self.raw(), untupled as u32, text) };
    }

    fn receive(&self, tray: &FlowTray, parallel: usize) {
        unsafe { crustacean_storage_mapped_receive(self.raw(), tray.raw(), parallel) };
    }

    fn clear(&self, place: usize) {
        unsafe { crustacean_storage_mapped_clear(self.raw(), place) };
    }

    fn begin(&self, place: usize, shape: Shape, mapped: &Bytes) -> Result<(), Fault> {
        let is_range = u32::from(shape == Shape::Range);
        let mapped = Items::from(mapped.as_ref());
        unsafe { crustacean_storage_mapped_begin(self.raw(), place, is_range, mapped) }.finished()
    }

    fn whereabouts(&self, place: usize) -> Whereabouts {
        whereabouts(unsafe { crustacean_storage_mapped_whereabouts(self.raw(), place) }.into())
    }

    fn ask_here(&self, place: usize) -> Operation<Whereabouts> {
        started(unsafe { crustacean_storage_mapped_ask_here(self.raw(), place) })
            .map_ok(whereabouts)
            .boxed_local()
    }

    fn ask_elsewhere(&self, place: usize) -> Option<Operation<()>> {
        NonNull::new(unsafe { crustacean_storage_mapped_ask_elsewhere(self.raw(), place) })
            .map(|operation| finished(operation.as_ptr()))
    }

    fn finish(&self, place: usize, row: usize) {
        unsafe { crustacean_storage_mapped_finish(self.raw(), place, row) };
    }

    fn end(&self, place: usize) {
        unsafe { crustacean_storage_mapped_end(self.raw(), place) };
    }

    fn take(&self, place: usize, row: usize) -> i32 {
        unsafe { crustacean_storage_mapped_take(self.raw(), place, row) }
    }

    fn conclude(&self, taken: usize, extent: Extent) {
        let more = u32::from(extent == Extent::Limited);
        unsafe { crustacean_storage_mapped_conclude(self.raw(), taken, more) };
    }

    fn report_failure(&self, fault: &Fault) {
        unsafe { crustacean_storage_mapped_report_failure(self.raw(), failed(fault)) };
    }

    fn tally_mapped(&self, rows: usize, bytes: i64) {
        unsafe { crustacean_storage_mapped_tally_mapped(self.raw(), rows, bytes) };
    }

    fn answer(&self) {
        unsafe { crustacean_storage_mapped_answer(self.raw()) };
    }

    fn answer_empty(&self, version: Version) {
        unsafe { crustacean_storage_mapped_answer_empty(self.raw(), version.0) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_mapped_run(
    visit: NonNull<RawVisit>,
    selected: RawSelected,
    completion: RawCompletion,
) -> u64 {
    let (visit, selected) = unsafe { (FlowVisit::new(visit), selected.to_selected()) };
    completion.run(serve_mapped(visit, selected))
}
