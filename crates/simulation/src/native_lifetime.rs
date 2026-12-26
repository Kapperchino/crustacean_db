use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_native_client::lifetime::{
    Deadline, End, Expectation, Flight, Manner, Passage, Reaction, Retries, Session, Sighting,
    Watched, Written, commit, expire, finish_lost_commit, read_through, retry, watch,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    council::text,
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, fetched, finished},
    host::FlowHost,
    memory::{Collector, Items, flagged},
};

unsafe extern "C-unwind" {
    fn crustacean_own_session_drop(desk: *mut RawDesk);
    fn crustacean_own_session_api_version(desk: *mut RawDesk) -> i32;
    fn crustacean_own_session_interruption(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_own_session_interrupted(desk: *mut RawDesk) -> Outcome;
    fn crustacean_own_session_interrupt(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_own_session_renew(desk: *mut RawDesk);
    fn crustacean_own_session_begin_commit(desk: *mut RawDesk);
    fn crustacean_own_session_withdraw_commit(desk: *mut RawDesk);
    fn crustacean_own_session_commit_special_keys(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_own_session_reads_finished(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_own_session_manner(desk: *mut RawDesk) -> Manner;
    fn crustacean_own_session_stash_ranges(desk: *mut RawDesk);
    fn crustacean_own_session_hand_over_writes(desk: *mut RawDesk) -> Outcome;
    fn crustacean_own_session_loses_commit(desk: *mut RawDesk, manner: Manner) -> i32;
    fn crustacean_own_session_lose_commit(desk: *mut RawDesk);
    fn crustacean_own_session_commit(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_own_session_log_success(desk: *mut RawDesk);
    fn crustacean_own_session_start_over(desk: *mut RawDesk);
    fn crustacean_own_session_discard(desk: *mut RawDesk);
    fn crustacean_own_session_complain(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_own_session_retries(desk: *mut RawDesk) -> Retries;
    fn crustacean_own_session_keep_retries(desk: *mut RawDesk, made: i32);
    fn crustacean_own_session_recover(desk: *mut RawDesk, fault: Outcome) -> *mut RawOperation;
    fn crustacean_own_session_log_retry(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_own_flight_drop(desk: *mut RawDesk);
    fn crustacean_own_flight_read_version(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_own_flight_interrupt(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_own_flight_commit(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_own_deadline_drop(desk: *mut RawDesk);
    fn crustacean_own_deadline_interrupt(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_own_watched_drop(desk: *mut RawDesk);
    fn crustacean_own_watched_read(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_own_watched_finish_reading(desk: *mut RawDesk);
    fn crustacean_own_watched_interruption(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_own_watched_triggered(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_own_watched_trigger(desk: *mut RawDesk);
    fn crustacean_own_watched_adopt(desk: *mut RawDesk) -> Sighting;
    fn crustacean_own_watched_watch(
        desk: *mut RawDesk,
        operation: *mut *mut RawOperation,
    ) -> Outcome;
    fn crustacean_own_passage_drop(desk: *mut RawDesk);
    fn crustacean_own_passage_last_key(desk: *mut RawDesk, text: Collector<Items<u8>>);
    fn crustacean_own_passage_find_end(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_own_passage_move_end(desk: *mut RawDesk, end: Items<u8>);
    fn crustacean_own_passage_read(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_own_passage_rows(desk: *mut RawDesk) -> usize;
    fn crustacean_own_passage_key(desk: *mut RawDesk, row: usize, text: Collector<Items<u8>>);
    fn crustacean_own_passage_keep(desk: *mut RawDesk, row: usize);
}

#[derive(Clone)]
struct FlowSession(Seat);

impl Hosted for FlowSession {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Session for FlowSession {
    fn api_version(&self) -> i32 {
        unsafe { crustacean_own_session_api_version(self.0.raw()) }
    }

    fn interruption(&self) -> Operation<()> {
        finished(unsafe { crustacean_own_session_interruption(self.0.raw()) })
    }

    fn interrupted(&self) -> Option<Fault> {
        unsafe { crustacean_own_session_interrupted(self.0.raw()) }
            .finished()
            .err()
    }

    fn interrupt(&self, fault: Fault) {
        unsafe { crustacean_own_session_interrupt(self.0.raw(), fault.into()) };
    }

    fn renew(&self) {
        unsafe { crustacean_own_session_renew(self.0.raw()) };
    }

    fn begin_commit(&self) {
        unsafe { crustacean_own_session_begin_commit(self.0.raw()) };
    }

    fn withdraw_commit(&self) {
        unsafe { crustacean_own_session_withdraw_commit(self.0.raw()) };
    }

    fn commit_special_keys(&self) -> Option<Operation<()>> {
        let operation = unsafe { crustacean_own_session_commit_special_keys(self.0.raw()) };
        (!operation.is_null()).then(|| finished(operation))
    }

    fn reads_finished(&self) -> Operation<()> {
        finished(unsafe { crustacean_own_session_reads_finished(self.0.raw()) })
    }

    fn manner(&self) -> Manner {
        unsafe { crustacean_own_session_manner(self.0.raw()) }
    }

    fn stash_ranges(&self) {
        unsafe { crustacean_own_session_stash_ranges(self.0.raw()) };
    }

    fn hand_over_writes(&self) -> Result<(), Fault> {
        unsafe { crustacean_own_session_hand_over_writes(self.0.raw()) }.finished()
    }

    fn loses_commit(&self, manner: Manner) -> bool {
        let flag = unsafe { crustacean_own_session_loses_commit(self.0.raw(), manner) };
        flagged(flag, true, false)
    }

    fn lose_commit(&self) {
        unsafe { crustacean_own_session_lose_commit(self.0.raw()) };
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_own_session_commit(self.0.raw()) })
    }

    fn log_success(&self) {
        unsafe { crustacean_own_session_log_success(self.0.raw()) };
    }

    fn start_over(&self) {
        unsafe { crustacean_own_session_start_over(self.0.raw()) };
    }

    fn discard(&self) {
        unsafe { crustacean_own_session_discard(self.0.raw()) };
    }

    fn complain(&self, fault: Fault) {
        unsafe { crustacean_own_session_complain(self.0.raw(), fault.into()) };
    }

    fn retries(&self) -> Retries {
        unsafe { crustacean_own_session_retries(self.0.raw()) }
    }

    fn keep_retries(&self, made: i32) {
        unsafe { crustacean_own_session_keep_retries(self.0.raw(), made) };
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_own_session_recover(self.0.raw(), fault.into()) })
    }

    fn log_retry(&self, fault: Fault) {
        unsafe { crustacean_own_session_log_retry(self.0.raw(), fault.into()) };
    }
}

#[derive(Clone)]
struct FlowFlight(Seat);

impl Hosted for FlowFlight {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Flight for FlowFlight {
    fn read_version(&self) -> Operation<()> {
        finished(unsafe { crustacean_own_flight_read_version(self.0.raw()) })
    }

    fn interrupt(&self, fault: Fault) {
        unsafe { crustacean_own_flight_interrupt(self.0.raw(), fault.into()) };
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_own_flight_commit(self.0.raw()) })
    }
}

#[derive(Clone)]
struct FlowDeadline(Seat);

impl Hosted for FlowDeadline {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Deadline for FlowDeadline {
    fn interrupt(&self, fault: Fault) {
        unsafe { crustacean_own_deadline_interrupt(self.0.raw(), fault.into()) };
    }
}

#[derive(Clone)]
struct FlowWatched(Seat);

impl Hosted for FlowWatched {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Watched for FlowWatched {
    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_own_watched_read(self.0.raw()) })
    }

    fn finish_reading(&self) {
        unsafe { crustacean_own_watched_finish_reading(self.0.raw()) };
    }

    fn interruption(&self) -> Operation<()> {
        finished(unsafe { crustacean_own_watched_interruption(self.0.raw()) })
    }

    fn triggered(&self) -> Operation<()> {
        finished(unsafe { crustacean_own_watched_triggered(self.0.raw()) })
    }

    fn trigger(&self) {
        unsafe { crustacean_own_watched_trigger(self.0.raw()) };
    }

    fn adopt(&self) -> Sighting {
        unsafe { crustacean_own_watched_adopt(self.0.raw()) }
    }

    fn watch(&self) -> Result<Operation<()>, Fault> {
        let mut operation = std::ptr::null_mut();
        unsafe { crustacean_own_watched_watch(self.0.raw(), &raw mut operation) }
            .finished()
            .map(|()| finished(operation))
    }
}

#[derive(Clone)]
struct FlowPassage(Seat);

impl Hosted for FlowPassage {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Passage for FlowPassage {
    fn last_key(&self) -> Bytes {
        text(|text| unsafe { crustacean_own_passage_last_key(self.0.raw(), text) })
    }

    fn find_end(&self) -> Operation<Bytes> {
        fetched(unsafe { crustacean_own_passage_find_end(self.0.raw()) })
            .map_ok(Bytes::from)
            .boxed_local()
    }

    fn move_end(&self, end: &Bytes) {
        unsafe { crustacean_own_passage_move_end(self.0.raw(), end.as_ref().into()) };
    }

    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_own_passage_read(self.0.raw()) })
    }

    fn rows(&self) -> usize {
        unsafe { crustacean_own_passage_rows(self.0.raw()) }
    }

    fn key(&self, row: usize) -> Bytes {
        text(|text| unsafe { crustacean_own_passage_key(self.0.raw(), row, text) })
    }

    fn keep(&self, row: usize) {
        unsafe { crustacean_own_passage_keep(self.0.raw(), row) };
    }
}

#[repr(C)]
pub struct RawPerhaps {
    is_present: i32,
    key: Items<u8>,
}

impl RawPerhaps {
    unsafe fn to_option(&self) -> Option<&[u8]> {
        (self.is_present != 0).then(|| unsafe { self.key.as_slice() })
    }
}

#[repr(C)]
pub struct RawExpectation {
    is_triggered: i32,
    is_read: i32,
    is_written: i32,
    read: RawPerhaps,
    written: RawPerhaps,
}

impl RawExpectation {
    unsafe fn to_expectation(&self) -> Expectation<'_> {
        match self.is_triggered {
            0 => Expectation::Waiting {
                read: (self.is_read != 0).then(|| unsafe { self.read.to_option() }),
                written: (self.is_written != 0).then(|| unsafe { self.written.to_option() }),
            },
            _ => Expectation::Triggered,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_watch_reaction(
    expectation: &RawExpectation,
    is_known: i32,
    value: RawPerhaps,
) -> Reaction {
    let written = match is_known {
        0 => Written::Unknown,
        _ => Written::Known(unsafe { value.to_option() }),
    };
    unsafe { expectation.to_expectation() }.reaction(written)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_session_run_commit(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    let desk = FlowSession(Seat::taken(desk, crustacean_own_session_drop));
    completion.run(commit(desk))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_session_run_retry(
    desk: *mut RawDesk,
    fault: Outcome,
    completion: RawCompletion,
) -> u64 {
    let desk = FlowSession(Seat::taken(desk, crustacean_own_session_drop));
    completion.run(async move {
        match fault.finished() {
            Ok(()) => Err(Fault::INTERNAL),
            Err(fault) => retry(desk, fault).await,
        }
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_flight_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    let desk = FlowFlight(Seat::taken(desk, crustacean_own_flight_drop));
    completion.run(finish_lost_commit(desk))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_deadline_run(
    desk: *mut RawDesk,
    end: f64,
    interval: f64,
    completion: RawCompletion,
) -> u64 {
    let desk = FlowDeadline(Seat::taken(desk, crustacean_own_deadline_drop));
    completion.run(expire(desk, end, interval))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_watched_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    let desk = FlowWatched(Seat::taken(desk, crustacean_own_watched_drop));
    completion.run(watch(desk))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_passage_run(
    desk: *mut RawDesk,
    end: End,
    completion: RawCompletion,
) -> u64 {
    let desk = FlowPassage(Seat::taken(desk, crustacean_own_passage_drop));
    completion.run(read_through(desk, end))
}
