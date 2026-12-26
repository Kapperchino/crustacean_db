use std::ptr::NonNull;

use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::shard_fetch::{
    Occupancy, Phase, Remains, Transfer, Updates, clean_up, move_shard,
};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
};

#[repr(C)]
pub struct RawTransfer {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_transfer_drop(source: *mut RawTransfer);
    fn crustacean_storage_transfer_phase(source: *mut RawTransfer) -> u32;
    fn crustacean_storage_transfer_enter(source: *mut RawTransfer, phase: u32);
    fn crustacean_storage_transfer_persist(source: *mut RawTransfer);
    fn crustacean_storage_transfer_made_durable(
        source: *mut RawTransfer,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_transfer_report_begin(source: *mut RawTransfer);
    fn crustacean_storage_transfer_ready(source: *mut RawTransfer) -> *mut RawOperation;
    fn crustacean_storage_transfer_take_slot(source: *mut RawTransfer) -> *mut RawOperation;
    fn crustacean_storage_transfer_hold_slot(source: *mut RawTransfer);
    fn crustacean_storage_transfer_report_phase(source: *mut RawTransfer);
    fn crustacean_storage_transfer_report_failure(source: *mut RawTransfer, fault: Outcome);
    fn crustacean_storage_transfer_clean_up(source: *mut RawTransfer);
    fn crustacean_storage_transfer_finish(source: *mut RawTransfer) -> Outcome;
    fn crustacean_storage_transfer_report_search(source: *mut RawTransfer);
    fn crustacean_storage_transfer_forget_locations(source: *mut RawTransfer);
    fn crustacean_storage_transfer_find_checkpoints(source: *mut RawTransfer) -> *mut RawOperation;
    fn crustacean_storage_transfer_fetch_checkpoints(source: *mut RawTransfer)
    -> *mut RawOperation;
    fn crustacean_storage_transfer_report_fetch_failure(
        source: *mut RawTransfer,
        fault: Outcome,
        attempt: u32,
    );
    fn crustacean_storage_transfer_retry_delay(source: *mut RawTransfer) -> f64;
    fn crustacean_storage_transfer_fall_back(source: *mut RawTransfer, found: *mut i64) -> Outcome;
    fn crustacean_storage_transfer_adopt_checkpoints(source: *mut RawTransfer, elapsed: f64);
    fn crustacean_storage_transfer_report_fetched(source: *mut RawTransfer);
    fn crustacean_storage_transfer_report_ingestion(source: *mut RawTransfer);
    fn crustacean_storage_transfer_restore(source: *mut RawTransfer) -> *mut RawOperation;
    fn crustacean_storage_transfer_report_ingest_failure(source: *mut RawTransfer, fault: Outcome);
    fn crustacean_storage_transfer_report_restored(source: *mut RawTransfer);
    fn crustacean_storage_transfer_adopt_data(source: *mut RawTransfer) -> Outcome;
    fn crustacean_storage_transfer_announce_data(source: *mut RawTransfer, elapsed: f64);
    fn crustacean_storage_transfer_report_updating(source: *mut RawTransfer);
    fn crustacean_storage_transfer_turn_in_update(source: *mut RawTransfer) -> *mut RawOperation;
    fn crustacean_storage_transfer_open_version(
        source: *mut RawTransfer,
        found: *mut i64,
    ) -> Outcome;
    fn crustacean_storage_transfer_inject(
        source: *mut RawTransfer,
        version: i64,
        found: *mut u32,
    ) -> Outcome;
    fn crustacean_storage_transfer_persist_readiness(
        source: *mut RawTransfer,
        found: *mut i64,
    ) -> Outcome;
    fn crustacean_storage_transfer_persist_progress(source: *mut RawTransfer);
    fn crustacean_storage_transfer_reached(
        source: *mut RawTransfer,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_transfer_report_updated(source: *mut RawTransfer, elapsed: f64);
    fn crustacean_storage_transfer_make_readable(source: *mut RawTransfer) -> Outcome;
    fn crustacean_storage_transfer_report_update_failure(source: *mut RawTransfer, fault: Outcome);
}

struct FlowTransfer {
    source: NonNull<RawTransfer>,
    host: FlowHost,
}

impl FlowTransfer {
    fn raw(&self) -> *mut RawTransfer {
        self.source.as_ptr()
    }
}

impl Drop for FlowTransfer {
    fn drop(&mut self) {
        unsafe { crustacean_storage_transfer_drop(self.raw()) };
    }
}

impl Transfer for FlowTransfer {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn phase(&self) -> Phase {
        match unsafe { crustacean_storage_transfer_phase(self.raw()) } {
            0 => Phase::Pending,
            1 => Phase::Fetching,
            2 => Phase::Ingesting,
            3 => Phase::ApplyingUpdates,
            4 => Phase::Settling,
            5 => Phase::Complete,
            6 => Phase::Cancelled,
            _ => Phase::Failed,
        }
    }

    fn enter(&self, phase: Phase) {
        unsafe { crustacean_storage_transfer_enter(self.raw(), phase as u32) };
    }

    fn persist(&self) {
        unsafe { crustacean_storage_transfer_persist(self.raw()) };
    }

    fn made_durable(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_transfer_made_durable(self.raw(), version.0) })
    }

    fn report_begin(&self) {
        unsafe { crustacean_storage_transfer_report_begin(self.raw()) };
    }

    fn ready(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_transfer_ready(self.raw()) })
    }

    fn take_slot(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_transfer_take_slot(self.raw()) })
    }

    fn hold_slot(&self) {
        unsafe { crustacean_storage_transfer_hold_slot(self.raw()) };
    }

    fn report_phase(&self) {
        unsafe { crustacean_storage_transfer_report_phase(self.raw()) };
    }

    fn report_failure(&self, fault: &Fault) {
        unsafe { crustacean_storage_transfer_report_failure(self.raw(), (*fault).into()) };
    }

    fn clean_up(&self) {
        unsafe { crustacean_storage_transfer_clean_up(self.raw()) };
    }

    fn finish(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_transfer_finish(self.raw()) }.finished()
    }

    fn report_search(&self) {
        unsafe { crustacean_storage_transfer_report_search(self.raw()) };
    }

    fn forget_locations(&self) {
        unsafe { crustacean_storage_transfer_forget_locations(self.raw()) };
    }

    fn find_checkpoints(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_transfer_find_checkpoints(self.raw()) })
    }

    fn fetch_checkpoints(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_transfer_fetch_checkpoints(self.raw()) })
    }

    fn report_fetch_failure(&self, fault: &Fault, attempt: u32) {
        unsafe {
            crustacean_storage_transfer_report_fetch_failure(self.raw(), (*fault).into(), attempt)
        };
    }

    fn retry_delay(&self) -> f64 {
        unsafe { crustacean_storage_transfer_retry_delay(self.raw()) }
    }

    fn fall_back(&self) -> Result<Version, Fault> {
        let mut found = 0;
        unsafe { crustacean_storage_transfer_fall_back(self.raw(), &raw mut found) }.finished()?;
        Ok(Version(found))
    }

    fn adopt_checkpoints(&self, elapsed: f64) {
        unsafe { crustacean_storage_transfer_adopt_checkpoints(self.raw(), elapsed) };
    }

    fn report_fetched(&self) {
        unsafe { crustacean_storage_transfer_report_fetched(self.raw()) };
    }

    fn report_ingestion(&self) {
        unsafe { crustacean_storage_transfer_report_ingestion(self.raw()) };
    }

    fn restore(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_transfer_restore(self.raw()) })
    }

    fn report_ingest_failure(&self, fault: &Fault) {
        unsafe { crustacean_storage_transfer_report_ingest_failure(self.raw(), (*fault).into()) };
    }

    fn report_restored(&self) {
        unsafe { crustacean_storage_transfer_report_restored(self.raw()) };
    }

    fn adopt_data(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_transfer_adopt_data(self.raw()) }.finished()
    }

    fn announce_data(&self, elapsed: f64) {
        unsafe { crustacean_storage_transfer_announce_data(self.raw(), elapsed) };
    }

    fn report_updating(&self) {
        unsafe { crustacean_storage_transfer_report_updating(self.raw()) };
    }

    fn turn_in_update(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_transfer_turn_in_update(self.raw()) })
    }

    fn open_version(&self) -> Result<Version, Fault> {
        let mut found = 0;
        unsafe { crustacean_storage_transfer_open_version(self.raw(), &raw mut found) }
            .finished()?;
        Ok(Version(found))
    }

    fn inject(&self, version: Version) -> Result<Updates, Fault> {
        let mut found = 0;
        unsafe { crustacean_storage_transfer_inject(self.raw(), version.0, &raw mut found) }
            .finished()?;
        Ok(match found {
            0 => Updates::None,
            _ => Updates::More,
        })
    }

    fn persist_readiness(&self) -> Result<Version, Fault> {
        let mut found = 0;
        unsafe { crustacean_storage_transfer_persist_readiness(self.raw(), &raw mut found) }
            .finished()?;
        Ok(Version(found))
    }

    fn persist_progress(&self) {
        unsafe { crustacean_storage_transfer_persist_progress(self.raw()) };
    }

    fn reached(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_transfer_reached(self.raw(), version.0) })
    }

    fn report_updated(&self, elapsed: f64) {
        unsafe { crustacean_storage_transfer_report_updated(self.raw(), elapsed) };
    }

    fn make_readable(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_transfer_make_readable(self.raw()) }.finished()
    }

    fn report_update_failure(&self, fault: &Fault) {
        unsafe { crustacean_storage_transfer_report_update_failure(self.raw(), (*fault).into()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_transfer_run(
    source: NonNull<RawTransfer>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    completion.run(move_shard(FlowTransfer {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
    }))
}

#[repr(C)]
pub struct RawRemains {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_remains_drop(source: *mut RawRemains);
    fn crustacean_storage_remains_report(source: *mut RawRemains);
    fn crustacean_storage_remains_made_durable(
        source: *mut RawRemains,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_remains_version(source: *mut RawRemains) -> i64;
    fn crustacean_storage_remains_clear_updates(source: *mut RawRemains) -> i64;
    fn crustacean_storage_remains_occupancy(source: *mut RawRemains) -> u32;
    fn crustacean_storage_remains_clear_record(source: *mut RawRemains);
    fn crustacean_storage_remains_forget(source: *mut RawRemains);
}

struct FlowRemains {
    source: NonNull<RawRemains>,
}

impl FlowRemains {
    fn raw(&self) -> *mut RawRemains {
        self.source.as_ptr()
    }
}

impl Drop for FlowRemains {
    fn drop(&mut self) {
        unsafe { crustacean_storage_remains_drop(self.raw()) };
    }
}

impl Remains for FlowRemains {
    fn report(&self) {
        unsafe { crustacean_storage_remains_report(self.raw()) };
    }

    fn made_durable(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_remains_made_durable(self.raw(), version.0) })
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_storage_remains_version(self.raw()) })
    }

    fn clear_updates(&self) -> Version {
        Version(unsafe { crustacean_storage_remains_clear_updates(self.raw()) })
    }

    fn occupancy(&self) -> Occupancy {
        match unsafe { crustacean_storage_remains_occupancy(self.raw()) } {
            0 => Occupancy::Held,
            _ => Occupancy::Vacant,
        }
    }

    fn clear_record(&self) {
        unsafe { crustacean_storage_remains_clear_record(self.raw()) };
    }

    fn forget(&self) {
        unsafe { crustacean_storage_remains_forget(self.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_remains_run(
    source: NonNull<RawRemains>,
    completion: RawCompletion,
) -> u64 {
    completion.run(clean_up(FlowRemains { source }))
}
