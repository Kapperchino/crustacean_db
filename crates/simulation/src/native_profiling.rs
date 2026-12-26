use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_native_client::profiling::{Chunk, Lot, Profiling, Report, Slicing, Terms, upload};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};

use crate::{
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items, collected, flagged},
};

#[repr(C)]
pub struct RawReport {
    name: Items<u8>,
    body: Items<u8>,
}

impl From<RawReport> for Report {
    fn from(raw: RawReport) -> Self {
        Self {
            name: Bytes::copy_from_slice(unsafe { raw.name.as_slice() }),
            body: Bytes::copy_from_slice(unsafe { raw.body.as_slice() }),
        }
    }
}

#[repr(C)]
pub struct RawSlicing {
    bytes: u64,
    id: Items<u8>,
}

impl From<RawSlicing> for Slicing {
    fn from(raw: RawSlicing) -> Self {
        Self {
            bytes: raw.bytes as usize,
            id: Bytes::copy_from_slice(unsafe { raw.id.as_slice() }),
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_client_profiling_drop(desk: *mut RawDesk);
    fn crustacean_client_profiling_refresh(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_client_profiling_rest(desk: *mut RawDesk) -> f64;
    fn crustacean_client_profiling_reports(desk: *mut RawDesk, reports: Collector<RawReport>);
    fn crustacean_client_profiling_slicing(desk: *mut RawDesk, slicings: Collector<RawSlicing>);
    fn crustacean_client_profiling_capacity(desk: *mut RawDesk) -> u64;
    fn crustacean_client_profiling_forget_reports(desk: *mut RawDesk);
    fn crustacean_client_profiling_configured(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_client_profiling_lot(desk: *mut RawDesk) -> i32;
    fn crustacean_client_profiling_most_kept(desk: *mut RawDesk) -> i64;
    fn crustacean_client_profiling_begin(desk: *mut RawDesk);
    fn crustacean_client_profiling_put(desk: *mut RawDesk, key: Items<u8>, value: Items<u8>);
    fn crustacean_client_profiling_count(desk: *mut RawDesk, bytes: i64);
    fn crustacean_client_profiling_commit(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_client_profiling_recover(desk: *mut RawDesk, fault: Outcome)
    -> *mut RawOperation;
    fn crustacean_client_profiling_lament(desk: *mut RawDesk, fault: Outcome, bytes: usize);
    fn crustacean_client_profiling_give_up(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_client_profiling_announce_trim(desk: *mut RawDesk);
    fn crustacean_client_profiling_read_total(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_client_profiling_total(desk: *mut RawDesk, totals: Collector<i64>);
    fn crustacean_client_profiling_read_oldest(desk: *mut RawDesk, bytes: i64)
    -> *mut RawOperation;
    fn crustacean_client_profiling_oldest(desk: *mut RawDesk, sizes: Collector<i64>);
    fn crustacean_client_profiling_clear_oldest(desk: *mut RawDesk, rows: usize, bytes: i64);
}

#[derive(Clone)]
struct FlowProfiling(Seat);

impl Hosted for FlowProfiling {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Profiling for FlowProfiling {
    fn refresh(&self) -> Operation<()> {
        finished(unsafe { crustacean_client_profiling_refresh(self.0.raw()) })
    }

    fn rest(&self) -> f64 {
        unsafe { crustacean_client_profiling_rest(self.0.raw()) }
    }

    fn reports(&self) -> Vec<Report> {
        collected(|reports| unsafe { crustacean_client_profiling_reports(self.0.raw(), reports) })
    }

    fn slicing(&self) -> Slicing {
        let mut slicings: Vec<Slicing> = collected(|slicings| unsafe {
            crustacean_client_profiling_slicing(self.0.raw(), slicings)
        });
        slicings.remove(0)
    }

    fn capacity(&self) -> usize {
        let bytes = unsafe { crustacean_client_profiling_capacity(self.0.raw()) };
        bytes as usize
    }

    fn forget_reports(&self) {
        unsafe { crustacean_client_profiling_forget_reports(self.0.raw()) };
    }

    fn configured(&self) -> Operation<()> {
        finished(unsafe { crustacean_client_profiling_configured(self.0.raw()) })
    }

    fn lot(&self) -> Lot {
        flagged(
            unsafe { crustacean_client_profiling_lot(self.0.raw()) },
            Lot::Won,
            Lot::Lost,
        )
    }

    fn most_kept(&self) -> i64 {
        unsafe { crustacean_client_profiling_most_kept(self.0.raw()) }
    }

    fn begin(&self) {
        unsafe { crustacean_client_profiling_begin(self.0.raw()) };
    }

    fn put(&self, chunk: &Chunk) {
        unsafe {
            crustacean_client_profiling_put(
                self.0.raw(),
                chunk.key.as_ref().into(),
                chunk.value.as_ref().into(),
            )
        };
    }

    fn count(&self, bytes: i64) {
        unsafe { crustacean_client_profiling_count(self.0.raw(), bytes) };
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_client_profiling_commit(self.0.raw()) })
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_client_profiling_recover(self.0.raw(), fault.into()) })
    }

    fn lament(&self, fault: Fault, bytes: usize) {
        unsafe { crustacean_client_profiling_lament(self.0.raw(), fault.into(), bytes) };
    }

    fn give_up(&self, fault: Fault) {
        unsafe { crustacean_client_profiling_give_up(self.0.raw(), fault.into()) };
    }

    fn announce_trim(&self) {
        unsafe { crustacean_client_profiling_announce_trim(self.0.raw()) };
    }

    fn read_total(&self) -> Operation<()> {
        finished(unsafe { crustacean_client_profiling_read_total(self.0.raw()) })
    }

    fn total(&self) -> Option<i64> {
        let mut totals: Vec<i64> =
            collected(|totals| unsafe { crustacean_client_profiling_total(self.0.raw(), totals) });
        totals.pop()
    }

    fn read_oldest(&self, bytes: i64) -> Operation<()> {
        finished(unsafe { crustacean_client_profiling_read_oldest(self.0.raw(), bytes) })
    }

    fn oldest(&self) -> Vec<i64> {
        collected(|sizes| unsafe { crustacean_client_profiling_oldest(self.0.raw(), sizes) })
    }

    fn clear_oldest(&self, rows: usize, bytes: i64) {
        unsafe { crustacean_client_profiling_clear_oldest(self.0.raw(), rows, bytes) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_client_profiling_run(
    desk: *mut RawDesk,
    prefix: Items<u8>,
    least_capacity: u64,
    most_read: i64,
    completion: RawCompletion,
) -> u64 {
    completion.run(upload(
        FlowProfiling(Seat::taken(desk, crustacean_client_profiling_drop)),
        Terms {
            prefix: Bytes::copy_from_slice(unsafe { prefix.as_slice() }),
            least_capacity: least_capacity as usize,
            most_read,
        },
    ))
}
