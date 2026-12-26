use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_native_client::{
    feed::{
        follow::{Follow, follow},
        overlap::{Bounds, Overlap, find_overlapping},
        pop::{Popping, pop},
        progress::{Progress, reach},
        registration::{Entry, Record, Registry, find_range, pop_by_transaction},
        relay::{Delivery, Relay, relay},
        route::Headway,
        upkeep::{
            Filling, Flush, Pace, Patience, Remains, Shelf, Use, fill, keep_flushing, keep_pace,
            keep_tidy,
        },
    },
    streaming::Condition,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Collector, collected, flagged},
};

#[repr(C)]
pub struct RawDelivery {
    first: i64,
    last: i64,
    least_of_server: i64,
    has_mutations: i32,
    is_latest: i32,
}

impl From<RawDelivery> for Delivery {
    fn from(raw: RawDelivery) -> Self {
        Self {
            first: Version(raw.first),
            last: Version(raw.last),
            least_of_server: Version(raw.least_of_server),
            has_mutations: flagged(raw.has_mutations, true, false),
            is_latest: flagged(raw.is_latest, true, false),
        }
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawUse {
    since: f64,
    is_active: i32,
}

impl From<RawUse> for Use {
    fn from(raw: RawUse) -> Self {
        flagged(raw.is_active, Self::Active, Self::Idle { since: raw.since })
    }
}

unsafe extern "C-unwind" {
    fn crustacean_feed_progress_drop(desk: *mut RawDesk);
    fn crustacean_feed_progress_end(desk: *mut RawDesk) -> i64;
    fn crustacean_feed_progress_returned(desk: *mut RawDesk) -> i64;
    fn crustacean_feed_progress_most_seen(desk: *mut RawDesk) -> i64;
    fn crustacean_feed_progress_is_caught_up(desk: *mut RawDesk) -> i32;
    fn crustacean_feed_progress_is_consumed(desk: *mut RawDesk) -> i32;
    fn crustacean_feed_progress_servers_reach(
        desk: *mut RawDesk,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_feed_progress_servers_drained(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_progress_returns(desk: *mut RawDesk, version: i64) -> *mut RawOperation;
    fn crustacean_feed_progress_consumed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_progress_restarted(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_progress_standing_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_progress_advance(desk: *mut RawDesk, version: i64);
    fn crustacean_feed_relay_drop(desk: *mut RawDesk);
    fn crustacean_feed_relay_failed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_relay_is_current(desk: *mut RawDesk) -> i32;
    fn crustacean_feed_relay_is_consumed(desk: *mut RawDesk) -> i32;
    fn crustacean_feed_relay_consumed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_relay_returned(desk: *mut RawDesk) -> i64;
    fn crustacean_feed_relay_next(desk: *mut RawDesk) -> i64;
    fn crustacean_feed_relay_advance(desk: *mut RawDesk, version: i64);
    fn crustacean_feed_relay_hear(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_relay_adopt(desk: *mut RawDesk) -> RawDelivery;
    fn crustacean_feed_relay_deliver(desk: *mut RawDesk);
    fn crustacean_feed_relay_catch_up(desk: *mut RawDesk);
    fn crustacean_feed_relay_server_version(desk: *mut RawDesk) -> i64;
    fn crustacean_feed_relay_raise_server(desk: *mut RawDesk, version: i64);
    fn crustacean_feed_follow_drop(desk: *mut RawDesk);
    fn crustacean_feed_follow_begin(desk: *mut RawDesk) -> i64;
    fn crustacean_feed_follow_start_over(desk: *mut RawDesk);
    fn crustacean_feed_follow_find_range(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_follow_locate(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_follow_settle_places(desk: *mut RawDesk) -> Outcome;
    fn crustacean_feed_follow_failed_replicas(
        desk: *mut RawDesk,
        place: usize,
        failed: Collector<i32>,
    );
    fn crustacean_feed_follow_choose(desk: *mut RawDesk, place: usize, replica: usize);
    fn crustacean_feed_follow_stumble(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_follow_await_replica(desk: *mut RawDesk, place: usize) -> *mut RawOperation;
    fn crustacean_feed_follow_read(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_follow_let_go(desk: *mut RawDesk);
    fn crustacean_feed_follow_count_fatal(desk: *mut RawDesk);
    fn crustacean_feed_follow_end_mutations(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_feed_follow_end_progress(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_feed_follow_fall_behind(desk: *mut RawDesk);
    fn crustacean_feed_follow_forget(desk: *mut RawDesk);
    fn crustacean_feed_follow_lament_retry(desk: *mut RawDesk, fault: Outcome, is_moving: i32);
    fn crustacean_feed_follow_lament_end(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_feed_registry_drop(desk: *mut RawDesk);
    fn crustacean_feed_registry_is_cached(desk: *mut RawDesk) -> i32;
    fn crustacean_feed_registry_prepare(desk: *mut RawDesk) -> Outcome;
    fn crustacean_feed_registry_read_version(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_registry_reset(desk: *mut RawDesk);
    fn crustacean_feed_registry_read(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_registry_entry(desk: *mut RawDesk) -> Entry;
    fn crustacean_feed_registry_complain(desk: *mut RawDesk);
    fn crustacean_feed_registry_keep(desk: *mut RawDesk) -> Outcome;
    fn crustacean_feed_registry_recover(desk: *mut RawDesk, fault: Outcome) -> *mut RawOperation;
    fn crustacean_feed_record_drop(desk: *mut RawDesk);
    fn crustacean_feed_record_prepare(desk: *mut RawDesk) -> Outcome;
    fn crustacean_feed_record_read(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_record_entry(desk: *mut RawDesk) -> Entry;
    fn crustacean_feed_record_popped(desk: *mut RawDesk) -> Outcome;
    fn crustacean_feed_record_complain(desk: *mut RawDesk);
    fn crustacean_feed_record_write(desk: *mut RawDesk);
    fn crustacean_feed_record_commit(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_record_recover(desk: *mut RawDesk, fault: Outcome) -> *mut RawOperation;
    fn crustacean_feed_popping_drop(desk: *mut RawDesk);
    fn crustacean_feed_popping_pop_cached(desk: *mut RawDesk);
    fn crustacean_feed_popping_find_range(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_popping_locate(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_popping_is_everyone_reachable(desk: *mut RawDesk) -> i32;
    fn crustacean_feed_popping_ask(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_popping_pop_by_transaction(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_popping_forget(desk: *mut RawDesk);
    fn crustacean_feed_overlap_drop(desk: *mut RawDesk);
    fn crustacean_feed_overlap_locate(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_overlap_complain(desk: *mut RawDesk);
    fn crustacean_feed_overlap_ask(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_overlap_forget(desk: *mut RawDesk);
    fn crustacean_feed_pace_drop(desk: *mut RawDesk);
    fn crustacean_feed_pace_version(desk: *mut RawDesk) -> i64;
    fn crustacean_feed_pace_desired(desk: *mut RawDesk) -> i64;
    fn crustacean_feed_pace_reaches(desk: *mut RawDesk, version: i64) -> *mut RawOperation;
    fn crustacean_feed_pace_desires(desk: *mut RawDesk, version: i64) -> *mut RawOperation;
    fn crustacean_feed_pace_ask(desk: *mut RawDesk, version: i64) -> *mut RawOperation;
    fn crustacean_feed_pace_advance(desk: *mut RawDesk, version: i64);
    fn crustacean_feed_flush_drop(desk: *mut RawDesk);
    fn crustacean_feed_flush_is_wanted(desk: *mut RawDesk) -> i32;
    fn crustacean_feed_flush_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_flush_begin(desk: *mut RawDesk);
    fn crustacean_feed_flush_commit(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_shelf_drop(desk: *mut RawDesk);
    fn crustacean_feed_shelf_filled(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_shelf_uses(desk: *mut RawDesk, uses: Collector<RawUse>);
    fn crustacean_feed_shelf_discard(desk: *mut RawDesk, position: usize);
    fn crustacean_feed_filling_drop(desk: *mut RawDesk);
    fn crustacean_feed_filling_read(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_filling_shelve(desk: *mut RawDesk) -> Outcome;
}

#[derive(Clone)]
struct FlowProgress(Seat);

impl Hosted for FlowProgress {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Progress for FlowProgress {
    fn end(&self) -> Version {
        Version(unsafe { crustacean_feed_progress_end(self.0.raw()) })
    }

    fn returned(&self) -> Version {
        Version(unsafe { crustacean_feed_progress_returned(self.0.raw()) })
    }

    fn most_seen(&self) -> Version {
        Version(unsafe { crustacean_feed_progress_most_seen(self.0.raw()) })
    }

    fn is_caught_up(&self) -> bool {
        flagged(
            unsafe { crustacean_feed_progress_is_caught_up(self.0.raw()) },
            true,
            false,
        )
    }

    fn is_consumed(&self) -> bool {
        flagged(
            unsafe { crustacean_feed_progress_is_consumed(self.0.raw()) },
            true,
            false,
        )
    }

    fn servers_reach(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_feed_progress_servers_reach(self.0.raw(), version.0) })
    }

    fn servers_drained(&self) -> Option<Operation<()>> {
        let operation = unsafe { crustacean_feed_progress_servers_drained(self.0.raw()) };
        (!operation.is_null()).then(|| finished(operation))
    }

    fn returns(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_feed_progress_returns(self.0.raw(), version.0) })
    }

    fn consumed(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_progress_consumed(self.0.raw()) })
    }

    fn restarted(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_progress_restarted(self.0.raw()) })
    }

    fn standing_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_progress_standing_changed(self.0.raw()) })
    }

    fn advance(&self, version: Version) {
        unsafe { crustacean_feed_progress_advance(self.0.raw(), version.0) };
    }
}

#[derive(Clone)]
struct FlowRelay(Seat);

impl Hosted for FlowRelay {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Relay for FlowRelay {
    fn failed(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_relay_failed(self.0.raw()) })
    }

    fn is_current(&self) -> bool {
        flagged(
            unsafe { crustacean_feed_relay_is_current(self.0.raw()) },
            true,
            false,
        )
    }

    fn is_consumed(&self) -> bool {
        flagged(
            unsafe { crustacean_feed_relay_is_consumed(self.0.raw()) },
            true,
            false,
        )
    }

    fn consumed(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_relay_consumed(self.0.raw()) })
    }

    fn returned(&self) -> Version {
        Version(unsafe { crustacean_feed_relay_returned(self.0.raw()) })
    }

    fn next(&self) -> Version {
        Version(unsafe { crustacean_feed_relay_next(self.0.raw()) })
    }

    fn advance(&self, version: Version) {
        unsafe { crustacean_feed_relay_advance(self.0.raw(), version.0) };
    }

    fn hear(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_relay_hear(self.0.raw()) })
    }

    fn adopt(&self) -> Delivery {
        unsafe { crustacean_feed_relay_adopt(self.0.raw()) }.into()
    }

    fn deliver(&self) {
        unsafe { crustacean_feed_relay_deliver(self.0.raw()) };
    }

    fn catch_up(&self) {
        unsafe { crustacean_feed_relay_catch_up(self.0.raw()) };
    }

    fn server_version(&self) -> Version {
        Version(unsafe { crustacean_feed_relay_server_version(self.0.raw()) })
    }

    fn raise_server(&self, version: Version) {
        unsafe { crustacean_feed_relay_raise_server(self.0.raw(), version.0) };
    }
}

#[derive(Clone)]
struct FlowFollow(Seat);

impl Hosted for FlowFollow {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Follow for FlowFollow {
    fn begin(&self) -> Version {
        Version(unsafe { crustacean_feed_follow_begin(self.0.raw()) })
    }

    fn start_over(&self) {
        unsafe { crustacean_feed_follow_start_over(self.0.raw()) };
    }

    fn find_range(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_follow_find_range(self.0.raw()) })
    }

    fn locate(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_follow_locate(self.0.raw()) })
    }

    fn settle_places(&self) -> Result<usize, Fault> {
        unsafe { crustacean_feed_follow_settle_places(self.0.raw()) }
            .result()
            .map(|places| places as usize)
    }

    fn replicas(&self, place: usize) -> Vec<Condition> {
        let failed: Vec<i32> = collected(|failed| unsafe {
            crustacean_feed_follow_failed_replicas(self.0.raw(), place, failed)
        });
        failed
            .into_iter()
            .map(|failed| flagged(failed, Condition::Failed, Condition::Healthy))
            .collect()
    }

    fn choose(&self, place: usize, replica: usize) {
        unsafe { crustacean_feed_follow_choose(self.0.raw(), place, replica) };
    }

    fn stumble(&self) -> Option<Operation<()>> {
        let operation = unsafe { crustacean_feed_follow_stumble(self.0.raw()) };
        (!operation.is_null()).then(|| finished(operation))
    }

    fn await_replica(&self, place: usize) -> Operation<()> {
        finished(unsafe { crustacean_feed_follow_await_replica(self.0.raw(), place) })
    }

    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_follow_read(self.0.raw()) })
    }

    fn let_go(&self) {
        unsafe { crustacean_feed_follow_let_go(self.0.raw()) };
    }

    fn count_fatal(&self) {
        unsafe { crustacean_feed_follow_count_fatal(self.0.raw()) };
    }

    fn end_mutations(&self, fault: Fault) {
        unsafe { crustacean_feed_follow_end_mutations(self.0.raw(), fault.into()) };
    }

    fn end_progress(&self, fault: Fault) {
        unsafe { crustacean_feed_follow_end_progress(self.0.raw(), fault.into()) };
    }

    fn fall_behind(&self) {
        unsafe { crustacean_feed_follow_fall_behind(self.0.raw()) };
    }

    fn forget(&self) {
        unsafe { crustacean_feed_follow_forget(self.0.raw()) };
    }

    fn lament_retry(&self, fault: Fault, headway: Headway) {
        unsafe {
            crustacean_feed_follow_lament_retry(
                self.0.raw(),
                fault.into(),
                i32::from(headway == Headway::Moving),
            )
        };
    }

    fn lament_end(&self, fault: Fault) {
        unsafe { crustacean_feed_follow_lament_end(self.0.raw(), fault.into()) };
    }
}

#[derive(Clone)]
struct FlowRegistry(Seat);

impl Hosted for FlowRegistry {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Registry for FlowRegistry {
    fn is_cached(&self) -> bool {
        flagged(
            unsafe { crustacean_feed_registry_is_cached(self.0.raw()) },
            true,
            false,
        )
    }

    fn prepare(&self) -> Result<(), Fault> {
        unsafe { crustacean_feed_registry_prepare(self.0.raw()) }.finished()
    }

    fn read_version(&self) -> Operation<i64> {
        started(unsafe { crustacean_feed_registry_read_version(self.0.raw()) })
            .map_ok(|number| number as i64)
            .boxed_local()
    }

    fn reset(&self) {
        unsafe { crustacean_feed_registry_reset(self.0.raw()) };
    }

    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_registry_read(self.0.raw()) })
    }

    fn entry(&self) -> Entry {
        unsafe { crustacean_feed_registry_entry(self.0.raw()) }
    }

    fn complain(&self) {
        unsafe { crustacean_feed_registry_complain(self.0.raw()) };
    }

    fn keep(&self) -> Result<(), Fault> {
        unsafe { crustacean_feed_registry_keep(self.0.raw()) }.finished()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_feed_registry_recover(self.0.raw(), fault.into()) })
    }
}

#[derive(Clone)]
struct FlowRecord(Seat);

impl Hosted for FlowRecord {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Record for FlowRecord {
    fn prepare(&self) -> Result<(), Fault> {
        unsafe { crustacean_feed_record_prepare(self.0.raw()) }.finished()
    }

    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_record_read(self.0.raw()) })
    }

    fn entry(&self) -> Entry {
        unsafe { crustacean_feed_record_entry(self.0.raw()) }
    }

    fn popped(&self) -> Result<Version, Fault> {
        unsafe { crustacean_feed_record_popped(self.0.raw()) }
            .result()
            .map(|version| Version(version as i64))
    }

    fn complain(&self) {
        unsafe { crustacean_feed_record_complain(self.0.raw()) };
    }

    fn write(&self) {
        unsafe { crustacean_feed_record_write(self.0.raw()) };
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_record_commit(self.0.raw()) })
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_feed_record_recover(self.0.raw(), fault.into()) })
    }
}

#[derive(Clone)]
struct FlowPopping(Seat);

impl Hosted for FlowPopping {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Popping for FlowPopping {
    fn pop_cached(&self) {
        unsafe { crustacean_feed_popping_pop_cached(self.0.raw()) };
    }

    fn find_range(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_popping_find_range(self.0.raw()) })
    }

    fn locate(&self) -> Operation<i64> {
        started(unsafe { crustacean_feed_popping_locate(self.0.raw()) })
            .map_ok(|number| number as i64)
            .boxed_local()
    }

    fn is_everyone_reachable(&self) -> bool {
        flagged(
            unsafe { crustacean_feed_popping_is_everyone_reachable(self.0.raw()) },
            true,
            false,
        )
    }

    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_popping_ask(self.0.raw()) })
    }

    fn pop_by_transaction(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_popping_pop_by_transaction(self.0.raw()) })
    }

    fn forget(&self) {
        unsafe { crustacean_feed_popping_forget(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowOverlap(Seat);

impl Hosted for FlowOverlap {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Overlap for FlowOverlap {
    fn locate(&self) -> Operation<i64> {
        started(unsafe { crustacean_feed_overlap_locate(self.0.raw()) })
            .map_ok(|number| number as i64)
            .boxed_local()
    }

    fn complain(&self) {
        unsafe { crustacean_feed_overlap_complain(self.0.raw()) };
    }

    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_overlap_ask(self.0.raw()) })
    }

    fn forget(&self) {
        unsafe { crustacean_feed_overlap_forget(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowPace(Seat);

impl Hosted for FlowPace {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Pace for FlowPace {
    fn version(&self) -> Version {
        Version(unsafe { crustacean_feed_pace_version(self.0.raw()) })
    }

    fn desired(&self) -> Version {
        Version(unsafe { crustacean_feed_pace_desired(self.0.raw()) })
    }

    fn reaches(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_feed_pace_reaches(self.0.raw(), version.0) })
    }

    fn desires(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_feed_pace_desires(self.0.raw(), version.0) })
    }

    fn ask(&self, version: Version) -> Operation<i64> {
        started(unsafe { crustacean_feed_pace_ask(self.0.raw(), version.0) })
            .map_ok(|number| number as i64)
            .boxed_local()
    }

    fn advance(&self, version: Version) {
        unsafe { crustacean_feed_pace_advance(self.0.raw(), version.0) };
    }
}

#[derive(Clone)]
struct FlowFlush(Seat);

impl Hosted for FlowFlush {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Flush for FlowFlush {
    fn is_wanted(&self) -> bool {
        flagged(
            unsafe { crustacean_feed_flush_is_wanted(self.0.raw()) },
            true,
            false,
        )
    }

    fn changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_flush_changed(self.0.raw()) })
    }

    fn begin(&self) {
        unsafe { crustacean_feed_flush_begin(self.0.raw()) };
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_flush_commit(self.0.raw()) })
    }
}

#[derive(Clone)]
struct FlowShelf(Seat);

impl Hosted for FlowShelf {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Shelf for FlowShelf {
    fn filled(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_shelf_filled(self.0.raw()) })
    }

    fn uses(&self) -> Vec<Use> {
        let uses: Vec<RawUse> =
            collected(|uses| unsafe { crustacean_feed_shelf_uses(self.0.raw(), uses) });
        uses.into_iter().map(Use::from).collect()
    }

    fn discard(&self, position: usize) {
        unsafe { crustacean_feed_shelf_discard(self.0.raw(), position) };
    }
}

#[derive(Clone)]
struct FlowFilling(Seat);

impl Hosted for FlowFilling {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Filling for FlowFilling {
    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_filling_read(self.0.raw()) })
    }

    fn shelve(&self) -> Result<Remains, Fault> {
        unsafe { crustacean_feed_filling_shelve(self.0.raw()) }
            .result()
            .map(|more| flagged(more as i32, Remains::More, Remains::Nothing))
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_progress_run(
    desk: *mut RawDesk,
    version: i64,
    completion: RawCompletion,
) -> u64 {
    completion.run(reach(
        FlowProgress(Seat::taken(desk, crustacean_feed_progress_drop)),
        Version(version),
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_relay_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(relay(FlowRelay(Seat::taken(
        desk,
        crustacean_feed_relay_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_follow_run(
    desk: *mut RawDesk,
    shortest_pause: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(follow(
        FlowFollow(Seat::taken(desk, crustacean_feed_follow_drop)),
        shortest_pause,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_registry_run(
    desk: *mut RawDesk,
    begin: i64,
    rest: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(find_range(
        FlowRegistry(Seat::taken(desk, crustacean_feed_registry_drop)),
        Version(begin),
        rest,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_record_run(
    desk: *mut RawDesk,
    version: i64,
    completion: RawCompletion,
) -> u64 {
    completion.run(pop_by_transaction(
        FlowRecord(Seat::taken(desk, crustacean_feed_record_drop)),
        Version(version),
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_popping_run(
    desk: *mut RawDesk,
    patience: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(pop(
        FlowPopping(Seat::taken(desk, crustacean_feed_popping_drop)),
        patience,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_overlap_run(
    desk: *mut RawDesk,
    most_places: i64,
    rest: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(find_overlapping(
        FlowOverlap(Seat::taken(desk, crustacean_feed_overlap_drop)),
        Bounds { most_places, rest },
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_pace_run(
    desk: *mut RawDesk,
    batch: f64,
    rest: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(keep_pace(
        FlowPace(Seat::taken(desk, crustacean_feed_pace_drop)),
        Patience { batch, rest },
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_flush_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(keep_flushing(FlowFlush(Seat::taken(
        desk,
        crustacean_feed_flush_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_shelf_run(
    desk: *mut RawDesk,
    expiry: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(keep_tidy(
        FlowShelf(Seat::taken(desk, crustacean_feed_shelf_drop)),
        expiry,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_filling_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(fill(FlowFilling(Seat::taken(
        desk,
        crustacean_feed_filling_drop,
    ))))
}
