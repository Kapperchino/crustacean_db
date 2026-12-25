use std::ptr::NonNull;

use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::acquisition::{
    Budget, Mishap, Phase, Reach, Server, Shard, Source, acquire,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
};

#[repr(C)]
pub struct RawShard {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_acquisition_drop(shard: *mut RawShard);
    fn crustacean_storage_acquisition_server(shard: *mut RawShard) -> u32;
    fn crustacean_storage_acquisition_version(shard: *mut RawShard) -> i64;
    fn crustacean_storage_acquisition_durable(shard: *mut RawShard) -> i64;
    fn crustacean_storage_acquisition_reached(
        shard: *mut RawShard,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_acquisition_made_durable(
        shard: *mut RawShard,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_acquisition_enter(shard: *mut RawShard, phase: Phase);
    fn crustacean_storage_acquisition_server_started(shard: *mut RawShard) -> *mut RawOperation;
    fn crustacean_storage_acquisition_forget_feed_removals(shard: *mut RawShard);
    fn crustacean_storage_acquisition_announce(shard: *mut RawShard);
    fn crustacean_storage_acquisition_last_available(shard: *mut RawShard) -> i64;
    fn crustacean_storage_acquisition_take_slot(shard: *mut RawShard) -> *mut RawOperation;
    fn crustacean_storage_acquisition_hold_slot(shard: *mut RawShard);
    fn crustacean_storage_acquisition_release_slot(shard: *mut RawShard);
    fn crustacean_storage_acquisition_source(shard: *mut RawShard) -> *mut RawOperation;
    fn crustacean_storage_acquisition_feeds_listed(shard: *mut RawShard) -> *mut RawOperation;
    fn crustacean_storage_acquisition_lock(shard: *mut RawShard) -> *mut RawOperation;
    fn crustacean_storage_acquisition_unlock(shard: *mut RawShard);
    fn crustacean_storage_acquisition_forget_locations(shard: *mut RawShard);
    fn crustacean_storage_acquisition_open_read(shard: *mut RawShard);
    fn crustacean_storage_acquisition_last_read(shard: *mut RawShard) -> i64;
    fn crustacean_storage_acquisition_suffers(shard: *mut RawShard, mishap: Mishap) -> u32;
    fn crustacean_storage_acquisition_newest_committed(shard: *mut RawShard) -> *mut RawOperation;
    fn crustacean_storage_acquisition_report_lost_version(shard: *mut RawShard, outcome: Outcome);
    fn crustacean_storage_acquisition_read_at(shard: *mut RawShard, version: i64);
    fn crustacean_storage_acquisition_restored_source(shard: *mut RawShard) -> *mut RawOperation;
    fn crustacean_storage_acquisition_restored_version(
        shard: *mut RawShard,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_acquisition_read_servers(shard: *mut RawShard);
    fn crustacean_storage_acquisition_read_backup(shard: *mut RawShard, version: i64);
    fn crustacean_storage_acquisition_expect_blocks(shard: *mut RawShard);
    fn crustacean_storage_acquisition_budget(shard: *mut RawShard) -> u32;
    fn crustacean_storage_acquisition_budget_changed(shard: *mut RawShard) -> *mut RawOperation;
    fn crustacean_storage_acquisition_next_block(shard: *mut RawShard) -> *mut RawOperation;
    fn crustacean_storage_acquisition_store_block(
        shard: *mut RawShard,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_acquisition_sample_block(shard: *mut RawShard);
    fn crustacean_storage_acquisition_reach(shard: *mut RawShard) -> u32;
    fn crustacean_storage_acquisition_report_failed_block(shard: *mut RawShard, outcome: Outcome);
    fn crustacean_storage_acquisition_ignore_locality(shard: *mut RawShard);
    fn crustacean_storage_acquisition_report_attempts(
        shard: *mut RawShard,
        attempts: u32,
        version: i64,
    );
    fn crustacean_storage_acquisition_retry_delay(shard: *mut RawShard) -> f64;
    fn crustacean_storage_acquisition_split(shard: *mut RawShard);
    fn crustacean_storage_acquisition_complete(shard: *mut RawShard);
    fn crustacean_storage_acquisition_fetch_feeds(shard: *mut RawShard, until: i64);
    fn crustacean_storage_acquisition_expect_data(shard: *mut RawShard, version: i64);
    fn crustacean_storage_acquisition_data_arrived(shard: *mut RawShard) -> *mut RawOperation;
    fn crustacean_storage_acquisition_feeds_fetched(shard: *mut RawShard) -> *mut RawOperation;
    fn crustacean_storage_acquisition_turn_in_update(shard: *mut RawShard) -> *mut RawOperation;
    fn crustacean_storage_acquisition_transfer(shard: *mut RawShard, version: i64);
    fn crustacean_storage_acquisition_fetch_new_feeds(shard: *mut RawShard, after: i64, until: i64);
    fn crustacean_storage_acquisition_inject_updates(shard: *mut RawShard, version: i64);
    fn crustacean_storage_acquisition_new_feeds_fetched(shard: *mut RawShard) -> *mut RawOperation;
    fn crustacean_storage_acquisition_make_available(shard: *mut RawShard, version: i64);
    fn crustacean_storage_acquisition_finish(shard: *mut RawShard);
    fn crustacean_storage_acquisition_report_end(shard: *mut RawShard, outcome: Outcome);
    fn crustacean_storage_acquisition_discard_stored(shard: *mut RawShard);
    fn crustacean_storage_acquisition_discard_applied(shard: *mut RawShard);
    fn crustacean_storage_acquisition_fail(shard: *mut RawShard, outcome: Outcome);
}

fn failed(fault: &Fault) -> Outcome {
    Outcome::from(Err::<u64, _>(*fault))
}

fn source(raw: u64) -> Source {
    match raw {
        0 => Source::Servers,
        _ => Source::Backup,
    }
}

struct FlowShard {
    shard: NonNull<RawShard>,
    host: FlowHost,
}

impl FlowShard {
    fn raw(&self) -> *mut RawShard {
        self.shard.as_ptr()
    }
}

impl Drop for FlowShard {
    fn drop(&mut self) {
        unsafe { crustacean_storage_acquisition_drop(self.raw()) };
    }
}

impl Shard for FlowShard {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn server(&self) -> Server {
        match unsafe { crustacean_storage_acquisition_server(self.raw()) } {
            0 => Server::Running,
            _ => Server::ShuttingDown,
        }
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_storage_acquisition_version(self.raw()) })
    }

    fn durable(&self) -> Version {
        Version(unsafe { crustacean_storage_acquisition_durable(self.raw()) })
    }

    fn reached(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_reached(self.raw(), version.0) })
    }

    fn made_durable(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_made_durable(self.raw(), version.0) })
    }

    fn enter(&self, phase: Phase) {
        unsafe { crustacean_storage_acquisition_enter(self.raw(), phase) };
    }

    fn server_started(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_server_started(self.raw()) })
    }

    fn forget_feed_removals(&self) {
        unsafe { crustacean_storage_acquisition_forget_feed_removals(self.raw()) };
    }

    fn announce(&self) {
        unsafe { crustacean_storage_acquisition_announce(self.raw()) };
    }

    fn last_available(&self) -> Option<Version> {
        Some(Version(unsafe {
            crustacean_storage_acquisition_last_available(self.raw())
        }))
        .filter(|&version| version != Version::NONE)
    }

    fn take_slot(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_take_slot(self.raw()) })
    }

    fn hold_slot(&self) {
        unsafe { crustacean_storage_acquisition_hold_slot(self.raw()) };
    }

    fn release_slot(&self) {
        unsafe { crustacean_storage_acquisition_release_slot(self.raw()) };
    }

    fn source(&self) -> Operation<Source> {
        started(unsafe { crustacean_storage_acquisition_source(self.raw()) })
            .map_ok(source)
            .boxed_local()
    }

    fn feeds_listed(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_feeds_listed(self.raw()) })
    }

    fn lock(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_lock(self.raw()) })
    }

    fn unlock(&self) {
        unsafe { crustacean_storage_acquisition_unlock(self.raw()) };
    }

    fn forget_locations(&self) {
        unsafe { crustacean_storage_acquisition_forget_locations(self.raw()) };
    }

    fn open_read(&self) {
        unsafe { crustacean_storage_acquisition_open_read(self.raw()) };
    }

    fn last_read(&self) -> Version {
        Version(unsafe { crustacean_storage_acquisition_last_read(self.raw()) })
    }

    fn suffers(&self, mishap: Mishap) -> bool {
        unsafe { crustacean_storage_acquisition_suffers(self.raw(), mishap) != 0 }
    }

    fn newest_committed(&self) -> Operation<Version> {
        started(unsafe { crustacean_storage_acquisition_newest_committed(self.raw()) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn report_lost_version(&self, fault: &Fault) {
        unsafe { crustacean_storage_acquisition_report_lost_version(self.raw(), failed(fault)) };
    }

    fn read_at(&self, version: Version) {
        unsafe { crustacean_storage_acquisition_read_at(self.raw(), version.0) };
    }

    fn restored_source(&self) -> Operation<Source> {
        started(unsafe { crustacean_storage_acquisition_restored_source(self.raw()) })
            .map_ok(source)
            .boxed_local()
    }

    fn restored_version(&self, version: Version) -> Operation<Version> {
        started(unsafe { crustacean_storage_acquisition_restored_version(self.raw(), version.0) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn read_servers(&self) {
        unsafe { crustacean_storage_acquisition_read_servers(self.raw()) };
    }

    fn read_backup(&self, version: Version) {
        unsafe { crustacean_storage_acquisition_read_backup(self.raw(), version.0) };
    }

    fn expect_blocks(&self) {
        unsafe { crustacean_storage_acquisition_expect_blocks(self.raw()) };
    }

    fn budget(&self) -> Budget {
        match unsafe { crustacean_storage_acquisition_budget(self.raw()) } {
            0 => Budget::Left,
            _ => Budget::Used,
        }
    }

    fn budget_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_budget_changed(self.raw()) })
    }

    fn next_block(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_next_block(self.raw()) })
    }

    fn store_block(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_store_block(self.raw(), version.0) })
    }

    fn sample_block(&self) {
        unsafe { crustacean_storage_acquisition_sample_block(self.raw()) };
    }

    fn reach(&self) -> Reach {
        match unsafe { crustacean_storage_acquisition_reach(self.raw()) } {
            0 => Reach::Nothing,
            1 => Reach::Part,
            _ => Reach::Everything,
        }
    }

    fn report_failed_block(&self, fault: &Fault) {
        unsafe { crustacean_storage_acquisition_report_failed_block(self.raw(), failed(fault)) };
    }

    fn ignore_locality(&self) {
        unsafe { crustacean_storage_acquisition_ignore_locality(self.raw()) };
    }

    fn report_attempts(&self, attempts: u32, version: Version) {
        unsafe { crustacean_storage_acquisition_report_attempts(self.raw(), attempts, version.0) };
    }

    fn retry_delay(&self) -> f64 {
        unsafe { crustacean_storage_acquisition_retry_delay(self.raw()) }
    }

    fn split(&self) {
        unsafe { crustacean_storage_acquisition_split(self.raw()) };
    }

    fn complete(&self) {
        unsafe { crustacean_storage_acquisition_complete(self.raw()) };
    }

    fn fetch_feeds(&self, until: Version) {
        unsafe { crustacean_storage_acquisition_fetch_feeds(self.raw(), until.0) };
    }

    fn expect_data(&self, version: Version) {
        unsafe { crustacean_storage_acquisition_expect_data(self.raw(), version.0) };
    }

    fn data_arrived(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_data_arrived(self.raw()) })
    }

    fn feeds_fetched(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_feeds_fetched(self.raw()) })
    }

    fn turn_in_update(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_turn_in_update(self.raw()) })
    }

    fn transfer(&self, version: Version) {
        unsafe { crustacean_storage_acquisition_transfer(self.raw(), version.0) };
    }

    fn fetch_new_feeds(&self, after: Version, until: Version) {
        unsafe { crustacean_storage_acquisition_fetch_new_feeds(self.raw(), after.0, until.0) };
    }

    fn inject_updates(&self, version: Version) {
        unsafe { crustacean_storage_acquisition_inject_updates(self.raw(), version.0) };
    }

    fn new_feeds_fetched(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_acquisition_new_feeds_fetched(self.raw()) })
    }

    fn make_available(&self, version: Version) {
        unsafe { crustacean_storage_acquisition_make_available(self.raw(), version.0) };
    }

    fn finish(&self) {
        unsafe { crustacean_storage_acquisition_finish(self.raw()) };
    }

    fn report_end(&self, fault: &Fault) {
        unsafe { crustacean_storage_acquisition_report_end(self.raw(), failed(fault)) };
    }

    fn discard_stored(&self) {
        unsafe { crustacean_storage_acquisition_discard_stored(self.raw()) };
    }

    fn discard_applied(&self) {
        unsafe { crustacean_storage_acquisition_discard_applied(self.raw()) };
    }

    fn fail(&self, fault: &Fault) {
        unsafe { crustacean_storage_acquisition_fail(self.raw(), failed(fault)) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_acquisition_run(
    shard: NonNull<RawShard>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let shard = FlowShard {
        shard,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<()>(acquire(shard))
}
