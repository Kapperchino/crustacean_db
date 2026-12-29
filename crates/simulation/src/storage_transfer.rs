use std::{ptr::NonNull, rc::Rc};

use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{eventual::Eventual, fault::Fault, host::Operation};
use crustacean_storage_server::{
    estate::Deed,
    moving_in::holds,
    moving_updates::{Horizon, Page},
    shard_assignment::Holding,
    shard_fetch::{Held, Occupancy, Remains, Transfer, clean_up, move_shard},
};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Span, collected},
    storage_acquisition::{FlowUpdate, RawUpdate},
    storage_estate::{FlowArrival, FlowEstate, RawShard},
    storage_moves::{FlowCheckpoint, FlowMoving, FlowShelf, RawCheckpoint},
    storage_surveyor::{FlowSurveyor, RawServer},
};

#[repr(C)]
pub struct RawTransfer {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_transfer_new(
        server: *mut RawServer,
        moving: *const FlowMoving,
    ) -> *mut RawTransfer;
    fn crustacean_storage_transfer_open_log(source: *mut RawTransfer) -> i64;
    fn crustacean_storage_transfer_report_falling_back(source: *mut RawTransfer, version: i64);
    fn crustacean_storage_transfer_fetch_instead(
        source: *mut RawTransfer,
        range: Span,
        version: i64,
    ) -> Outcome;
    fn crustacean_storage_transfer_report_changed(source: *mut RawTransfer, shard: RawShard);
    fn crustacean_storage_transfer_report_checkpoints(source: *mut RawTransfer, elapsed: f64);
    fn crustacean_storage_transfer_take_checkpoints(
        source: *mut RawTransfer,
        found: Collector<NonNull<RawCheckpoint>>,
    );
    fn crustacean_storage_transfer_report_ingested(source: *mut RawTransfer, elapsed: f64);
    fn crustacean_storage_transfer_batch_limit() -> usize;
    fn crustacean_storage_transfer_report_batch(
        source: *mut RawTransfer,
        version: i64,
        first: i64,
        last: i64,
        count: usize,
    );
    fn crustacean_storage_transfer_inject(
        source: *mut RawTransfer,
        version: i64,
        update: *const RawUpdate,
    );
    fn crustacean_storage_transfer_log_readable(
        source: *mut RawTransfer,
        shard: RawShard,
    ) -> Outcome;
    fn crustacean_storage_transfer_report_progress(source: *mut RawTransfer);
    fn crustacean_storage_transfer_report_replaced(source: *mut RawTransfer, shard: RawShard);
    fn crustacean_storage_transfer_finish_opening(source: *mut RawTransfer) -> Outcome;
    fn crustacean_storage_transfer_drop(source: *mut RawTransfer);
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
    fn crustacean_storage_transfer_report_fetched(source: *mut RawTransfer);
    fn crustacean_storage_transfer_report_ingestion(source: *mut RawTransfer);
    fn crustacean_storage_transfer_restore(source: *mut RawTransfer) -> *mut RawOperation;
    fn crustacean_storage_transfer_report_ingest_failure(source: *mut RawTransfer, fault: Outcome);
    fn crustacean_storage_transfer_report_restored(source: *mut RawTransfer);
    fn crustacean_storage_transfer_adopt_data(source: *mut RawTransfer) -> Outcome;
    fn crustacean_storage_transfer_report_updating(source: *mut RawTransfer);
    fn crustacean_storage_transfer_turn_in_update(source: *mut RawTransfer) -> *mut RawOperation;
    fn crustacean_storage_transfer_open_version(
        source: *mut RawTransfer,
        found: *mut i64,
    ) -> Outcome;
    fn crustacean_storage_transfer_reached(
        source: *mut RawTransfer,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_transfer_report_updated(source: *mut RawTransfer, elapsed: f64);
    fn crustacean_storage_transfer_report_update_failure(source: *mut RawTransfer, fault: Outcome);
}

struct FlowTransfer {
    source: NonNull<RawTransfer>,
    surveyor: FlowSurveyor,
    moving: Rc<FlowMoving>,
    host: FlowHost,
}

pub fn transfer(surveyor: FlowSurveyor, moving: Rc<FlowMoving>) -> Eventual<()> {
    let source = unsafe { crustacean_storage_transfer_new(surveyor.as_ptr(), Rc::as_ptr(&moving)) };
    Eventual::launch(move_shard(FlowTransfer {
        source: NonNull::new(source).expect("a new transfer exists"),
        surveyor,
        moving,
        host: surveyor.host(),
    }))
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
    type Arrival = FlowArrival;
    type Checkpoint = FlowCheckpoint;
    type Store = FlowShelf;
    type Surveyor = FlowSurveyor;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn moving(&self) -> &FlowMoving {
        &self.moving
    }

    fn premises(&self) -> &FlowEstate {
        self.surveyor.estate()
    }

    fn surveyor(&self) -> &FlowSurveyor {
        &self.surveyor
    }

    fn open_log(&self) -> Version {
        Version(unsafe { crustacean_storage_transfer_open_log(self.raw()) })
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

    fn report_falling_back(&self, version: Version) {
        unsafe { crustacean_storage_transfer_report_falling_back(self.raw(), version.0) };
    }

    fn fetch_instead(&self, range: &KeyRange, version: Version) -> Result<(), Fault> {
        let raw = self.raw();
        unsafe { crustacean_storage_transfer_fetch_instead(raw, range.into(), version.0) }
            .finished()
    }

    fn report_changed(&self, held: &Held<Self>) {
        unsafe { crustacean_storage_transfer_report_changed(self.raw(), held.into()) };
    }

    fn report_checkpoints(&self, elapsed: f64) {
        unsafe { crustacean_storage_transfer_report_checkpoints(self.raw(), elapsed) };
    }

    fn take_checkpoints(&self) -> Vec<FlowCheckpoint> {
        collected(|found| unsafe {
            crustacean_storage_transfer_take_checkpoints(self.raw(), found);
        })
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

    fn report_ingested(&self, elapsed: f64) {
        unsafe { crustacean_storage_transfer_report_ingested(self.raw(), elapsed) };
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

    fn horizon(&self) -> Horizon {
        self.surveyor.horizon()
    }

    fn batch_limit(&self) -> usize {
        unsafe { crustacean_storage_transfer_batch_limit() }
    }

    fn report_batch(&self, version: Version, batch: &[Page<Rc<FlowUpdate>>]) {
        let versions = || batch.iter().map(|page| page.version.0);
        let (first, last) = (versions().next(), versions().next_back());
        unsafe {
            crustacean_storage_transfer_report_batch(
                self.raw(),
                version.0,
                first.unwrap_or(version.0),
                last.unwrap_or(version.0),
                batch.len(),
            )
        };
    }

    fn inject(&self, version: Version, update: Page<Rc<FlowUpdate>>) {
        let contents = update.contents.as_ptr();
        unsafe { crustacean_storage_transfer_inject(self.raw(), version.0, contents) };
    }

    fn log_readable(&self, range: &KeyRange, deed: Deed) -> Result<(), Fault> {
        let shard = RawShard::described(range, Holding::Readable, deed);
        unsafe { crustacean_storage_transfer_log_readable(self.raw(), shard) }.finished()
    }

    fn report_progress(&self) {
        unsafe { crustacean_storage_transfer_report_progress(self.raw()) };
    }

    fn reached(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_transfer_reached(self.raw(), version.0) })
    }

    fn report_updated(&self, elapsed: f64) {
        unsafe { crustacean_storage_transfer_report_updated(self.raw(), elapsed) };
    }

    fn report_replaced(&self, held: &Held<Self>) {
        unsafe { crustacean_storage_transfer_report_replaced(self.raw(), held.into()) };
    }

    fn finish_opening(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_transfer_finish_opening(self.raw()) }.finished()
    }

    fn report_update_failure(&self, fault: &Fault) {
        unsafe { crustacean_storage_transfer_report_update_failure(self.raw(), (*fault).into()) };
    }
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
    fn crustacean_storage_remains_clear_record(source: *mut RawRemains);
}

struct FlowRemains {
    source: NonNull<RawRemains>,
    surveyor: FlowSurveyor,
    moving: Rc<FlowMoving>,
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
        holds(self.surveyor.estate(), &self.moving)
    }

    fn clear_record(&self) {
        unsafe { crustacean_storage_remains_clear_record(self.raw()) };
    }

    fn forget(&self) {
        self.surveyor.moves().forget(self.moving.id());
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_remains_run(
    source: NonNull<RawRemains>,
    surveyor: FlowSurveyor,
    moving: *const FlowMoving,
    completion: RawCompletion,
) -> u64 {
    let moving = unsafe {
        Rc::increment_strong_count(moving);
        Rc::from_raw(moving)
    };
    completion.run(clean_up(FlowRemains {
        source,
        surveyor,
        moving,
    }))
}
