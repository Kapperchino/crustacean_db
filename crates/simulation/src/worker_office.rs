use std::ptr::NonNull;

use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_worker::{
    office::{
        Cache, Call, Chaos, Component, Data, Ending, Files, Incumbent, Injection, MetricsTarget,
        ProfilePaths, Recruit, Seat, Singleton, WorkerOffice, hold_office,
    },
    recruitment::{Recruitment, Request},
};
use futures::TryFutureExt;

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items, collected, flagged},
};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawSurvey {
    outcome: Outcome,
    stores: usize,
}

#[repr(C)]
struct RawIncumbent {
    outcome: Outcome,
    standing: i32,
}

unsafe extern "C-unwind" {
    fn crustacean_worker_office_drop(office: *mut RawOffice);
    fn crustacean_worker_office_metrics_target(office: *mut RawOffice) -> i32;
    fn crustacean_worker_office_log_to_trace_files(office: *mut RawOffice);
    fn crustacean_worker_office_log_to_own_cluster(office: *mut RawOffice);
    fn crustacean_worker_office_log_to_other_cluster(office: *mut RawOffice) -> Outcome;
    fn crustacean_worker_office_report_bad_cluster_file(office: *mut RawOffice, fault: Outcome);
    fn crustacean_worker_office_begin(office: *mut RawOffice);
    fn crustacean_worker_office_survey_stores(office: *mut RawOffice) -> RawSurvey;
    fn crustacean_worker_office_component(office: *mut RawOffice, store: usize) -> i32;
    fn crustacean_worker_office_storage_start_delay(office: *mut RawOffice) -> f64;
    fn crustacean_worker_office_restore_storage(office: *mut RawOffice, store: usize) -> Outcome;
    fn crustacean_worker_office_restore_log(office: *mut RawOffice, store: usize) -> Outcome;
    fn crustacean_worker_office_restore_blob_worker(
        office: *mut RawOffice,
        store: usize,
    ) -> Outcome;
    fn crustacean_worker_office_discard_store(office: *mut RawOffice, store: usize);
    fn crustacean_worker_office_restores_blob_worker(office: *mut RawOffice) -> i32;
    fn crustacean_worker_office_has_cache(office: *mut RawOffice) -> i32;
    fn crustacean_worker_office_start_cache(office: *mut RawOffice);
    fn crustacean_worker_office_open(office: *mut RawOffice, cache: Cache) -> Outcome;
    fn crustacean_worker_office_listen(office: *mut RawOffice, call: Call) -> *mut RawOperation;
    fn crustacean_worker_office_receive_info(office: *mut RawOffice) -> Outcome;
    fn crustacean_worker_office_suspend(office: *mut RawOffice);
    fn crustacean_worker_office_checks_files(office: *mut RawOffice) -> i32;
    fn crustacean_worker_office_open_marker(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_worker_office_sync_marker(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_worker_office_deletes_data(office: *mut RawOffice) -> i32;
    fn crustacean_worker_office_report_simulated_reboot(office: *mut RawOffice);
    fn crustacean_worker_office_leave_process(office: *mut RawOffice) -> Outcome;
    fn crustacean_worker_office_allows_chaos(office: *mut RawOffice) -> i32;
    fn crustacean_worker_office_injection(office: *mut RawOffice) -> i32;
    fn crustacean_worker_office_slow_disks(office: *mut RawOffice);
    fn crustacean_worker_office_flip_bits(office: *mut RawOffice);
    fn crustacean_worker_office_answer_injection(office: *mut RawOffice);
    fn crustacean_worker_office_refuse_injection(office: *mut RawOffice);
    fn crustacean_worker_office_profile_paths(
        office: *mut RawOffice,
        visitor: Collector<Items<u8>>,
    ) -> Outcome;
    fn crustacean_worker_office_profile(office: *mut RawOffice) -> Outcome;
    fn crustacean_worker_office_answer_profiler(office: *mut RawOffice);
    fn crustacean_worker_office_refuse_profiler(office: *mut RawOffice, fault: Outcome);
    fn crustacean_worker_office_recruit(office: *mut RawOffice, recruit: Recruit) -> Outcome;
    fn crustacean_worker_office_propose(office: *mut RawOffice, singleton: Singleton);
    fn crustacean_worker_office_incumbent(
        office: *mut RawOffice,
        singleton: Singleton,
    ) -> RawIncumbent;
    fn crustacean_worker_office_install(office: *mut RawOffice, singleton: Singleton) -> Outcome;
    fn crustacean_worker_office_defer(office: *mut RawOffice, singleton: Singleton);
    fn crustacean_worker_office_answer_proposal(office: *mut RawOffice, singleton: Singleton);
    fn crustacean_worker_office_knows_backup(office: *mut RawOffice) -> i32;
    fn crustacean_worker_office_start_backup(office: *mut RawOffice) -> Outcome;
    fn crustacean_worker_office_repeat_backup(office: *mut RawOffice);
    fn crustacean_worker_office_check_log_version(office: *mut RawOffice);
    fn crustacean_worker_office_has_shared_log(office: *mut RawOffice) -> i32;
    fn crustacean_worker_office_start_log(office: *mut RawOffice) -> Outcome;
    fn crustacean_worker_office_hand_to_log(office: *mut RawOffice);
    fn crustacean_worker_office_consider_storage(office: *mut RawOffice) -> i32;
    fn crustacean_worker_office_start_storage(office: *mut RawOffice) -> Outcome;
    fn crustacean_worker_office_repeat_storage(office: *mut RawOffice);
    fn crustacean_worker_office_refuse_storage(office: *mut RawOffice);
    fn crustacean_worker_office_lacks_blob_worker(office: *mut RawOffice) -> i32;
    fn crustacean_worker_office_start_blob_worker(office: *mut RawOffice) -> Outcome;
    fn crustacean_worker_office_refuse_blob_worker(office: *mut RawOffice);
    fn crustacean_worker_office_report_ping(office: *mut RawOffice);
    fn crustacean_worker_office_change_logging_rate(office: *mut RawOffice, current: f64) -> f64;
    fn crustacean_worker_office_monitor_now(office: *mut RawOffice);
    fn crustacean_worker_office_monitor_in(office: *mut RawOffice, seconds: f64);
    fn crustacean_worker_office_monitor(office: *mut RawOffice);
    fn crustacean_worker_office_logging_interval(office: *mut RawOffice) -> f64;
    fn crustacean_worker_office_answer_event_log(office: *mut RawOffice);
    fn crustacean_worker_office_dump_trace_batch(office: *mut RawOffice);
    fn crustacean_worker_office_answer_stores(office: *mut RawOffice);
    fn crustacean_worker_office_take_snapshot(office: *mut RawOffice);
    fn crustacean_worker_office_cancel_recoveries(office: *mut RawOffice);
    fn crustacean_worker_office_end_role(office: *mut RawOffice, ending: Ending, fault: Outcome);
    fn crustacean_worker_office_dismiss(office: *mut RawOffice);
    fn crustacean_worker_office_begin_shutdown(office: *mut RawOffice);
    fn crustacean_worker_office_files_closed(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_worker_office_report_shutdown(office: *mut RawOffice);
}

struct FlowOffice {
    office: NonNull<RawOffice>,
    host: FlowHost,
}

impl FlowOffice {
    fn raw(&self) -> *mut RawOffice {
        self.office.as_ptr()
    }
}

impl Drop for FlowOffice {
    fn drop(&mut self) {
        unsafe { crustacean_worker_office_drop(self.raw()) };
    }
}

impl WorkerOffice for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn metrics_target(&self) -> MetricsTarget {
        match unsafe { crustacean_worker_office_metrics_target(self.raw()) } {
            0 => MetricsTarget::TraceFiles,
            1 => MetricsTarget::OwnCluster,
            _ => MetricsTarget::OtherCluster,
        }
    }

    fn log_to_trace_files(&self) {
        unsafe { crustacean_worker_office_log_to_trace_files(self.raw()) };
    }

    fn log_to_own_cluster(&self) {
        unsafe { crustacean_worker_office_log_to_own_cluster(self.raw()) };
    }

    fn log_to_other_cluster(&self) -> Result<(), Fault> {
        unsafe { crustacean_worker_office_log_to_other_cluster(self.raw()) }.finished()
    }

    fn report_bad_cluster_file(&self, fault: &Fault) {
        unsafe {
            crustacean_worker_office_report_bad_cluster_file(self.raw(), Outcome::from(*fault))
        };
    }

    fn begin(&self) {
        unsafe { crustacean_worker_office_begin(self.raw()) };
    }

    fn survey_stores(&self) -> Result<usize, Fault> {
        let survey = unsafe { crustacean_worker_office_survey_stores(self.raw()) };
        survey.outcome.finished().map(|()| survey.stores)
    }

    fn component(&self, store: usize) -> Component {
        match unsafe { crustacean_worker_office_component(self.raw(), store) } {
            0 => Component::Unknown,
            1 => Component::Storage,
            2 => Component::Log,
            _ => Component::BlobWorker,
        }
    }

    fn storage_start_delay(&self) -> f64 {
        unsafe { crustacean_worker_office_storage_start_delay(self.raw()) }
    }

    fn restore_storage(&self, store: usize) -> Result<(), Fault> {
        unsafe { crustacean_worker_office_restore_storage(self.raw(), store) }.finished()
    }

    fn restore_log(&self, store: usize) -> Result<(), Fault> {
        unsafe { crustacean_worker_office_restore_log(self.raw(), store) }.finished()
    }

    fn restore_blob_worker(&self, store: usize) -> Result<(), Fault> {
        unsafe { crustacean_worker_office_restore_blob_worker(self.raw(), store) }.finished()
    }

    fn discard_store(&self, store: usize) {
        unsafe { crustacean_worker_office_discard_store(self.raw(), store) };
    }

    fn stored_blob_seat(&self) -> Seat {
        flagged(
            unsafe { crustacean_worker_office_restores_blob_worker(self.raw()) },
            Seat::Vacant,
            Seat::Taken,
        )
    }

    fn cache(&self) -> Cache {
        flagged(
            unsafe { crustacean_worker_office_has_cache(self.raw()) },
            Cache::Present,
            Cache::Absent,
        )
    }

    fn start_cache(&self) {
        unsafe { crustacean_worker_office_start_cache(self.raw()) };
    }

    fn open(&self, cache: Cache) -> Result<(), Fault> {
        unsafe { crustacean_worker_office_open(self.raw(), cache) }.finished()
    }

    fn listen(&self, call: Call) -> Operation<()> {
        finished(unsafe { crustacean_worker_office_listen(self.raw(), call) })
    }

    fn receive_info(&self) -> Result<(), Fault> {
        unsafe { crustacean_worker_office_receive_info(self.raw()) }.finished()
    }

    fn suspend(&self) {
        unsafe { crustacean_worker_office_suspend(self.raw()) };
    }

    fn files(&self) -> Files {
        flagged(
            unsafe { crustacean_worker_office_checks_files(self.raw()) },
            Files::Checked,
            Files::Trusted,
        )
    }

    fn open_marker(&self) -> Operation<()> {
        finished(unsafe { crustacean_worker_office_open_marker(self.raw()) })
    }

    fn sync_marker(&self) -> Operation<()> {
        finished(unsafe { crustacean_worker_office_sync_marker(self.raw()) })
    }

    fn data(&self) -> Data {
        flagged(
            unsafe { crustacean_worker_office_deletes_data(self.raw()) },
            Data::Deleted,
            Data::Kept,
        )
    }

    fn report_simulated_reboot(&self) {
        unsafe { crustacean_worker_office_report_simulated_reboot(self.raw()) };
    }

    fn leave_process(&self) -> Result<(), Fault> {
        unsafe { crustacean_worker_office_leave_process(self.raw()) }.finished()
    }

    fn chaos(&self) -> Chaos {
        flagged(
            unsafe { crustacean_worker_office_allows_chaos(self.raw()) },
            Chaos::Allowed,
            Chaos::Forbidden,
        )
    }

    fn injection(&self) -> Injection {
        match unsafe { crustacean_worker_office_injection(self.raw()) } {
            0 => Injection::Nothing,
            1 => Injection::SlowDisks,
            _ => Injection::FlippedBits,
        }
    }

    fn slow_disks(&self) {
        unsafe { crustacean_worker_office_slow_disks(self.raw()) };
    }

    fn flip_bits(&self) {
        unsafe { crustacean_worker_office_flip_bits(self.raw()) };
    }

    fn answer_injection(&self) {
        unsafe { crustacean_worker_office_answer_injection(self.raw()) };
    }

    fn refuse_injection(&self) {
        unsafe { crustacean_worker_office_refuse_injection(self.raw()) };
    }

    fn profile_paths(&self) -> Result<ProfilePaths, Fault> {
        let mut outcome = Outcome::NONE;
        let paths: Vec<Bytes> = collected(|visitor| {
            outcome = unsafe { crustacean_worker_office_profile_paths(self.raw(), visitor) };
        });
        outcome.finished().map(|()| ProfilePaths {
            folder: paths[0].to_vec(),
            output: paths[1].to_vec(),
        })
    }

    fn profile(&self) -> Result<(), Fault> {
        unsafe { crustacean_worker_office_profile(self.raw()) }.finished()
    }

    fn answer_profiler(&self) {
        unsafe { crustacean_worker_office_answer_profiler(self.raw()) };
    }

    fn refuse_profiler(&self, fault: &Fault) {
        unsafe { crustacean_worker_office_refuse_profiler(self.raw(), Outcome::from(*fault)) };
    }

    fn recruit(&self, recruit: Recruit) -> Result<(), Fault> {
        unsafe { crustacean_worker_office_recruit(self.raw(), recruit) }.finished()
    }

    fn propose(&self, singleton: Singleton) {
        unsafe { crustacean_worker_office_propose(self.raw(), singleton) };
    }

    fn incumbent(&self, singleton: Singleton) -> Result<Incumbent, Fault> {
        let raw = unsafe { crustacean_worker_office_incumbent(self.raw(), singleton) };
        raw.outcome.finished().map(|()| match raw.standing {
            0 => Incumbent::Nobody,
            1 => Incumbent::Known,
            _ => Incumbent::Departed,
        })
    }

    fn install(&self, singleton: Singleton) -> Result<(), Fault> {
        unsafe { crustacean_worker_office_install(self.raw(), singleton) }.finished()
    }

    fn defer(&self, singleton: Singleton) {
        unsafe { crustacean_worker_office_defer(self.raw(), singleton) };
    }

    fn answer_proposal(&self, singleton: Singleton) {
        unsafe { crustacean_worker_office_answer_proposal(self.raw(), singleton) };
    }

    fn backup_request(&self) -> Request {
        flagged(
            unsafe { crustacean_worker_office_knows_backup(self.raw()) },
            Request::Repeated,
            Request::New,
        )
    }

    fn start_backup(&self) -> Result<(), Fault> {
        unsafe { crustacean_worker_office_start_backup(self.raw()) }.finished()
    }

    fn repeat_backup(&self) {
        unsafe { crustacean_worker_office_repeat_backup(self.raw()) };
    }

    fn check_log_version(&self) {
        unsafe { crustacean_worker_office_check_log_version(self.raw()) };
    }

    fn shared_log(&self) -> Seat {
        flagged(
            unsafe { crustacean_worker_office_has_shared_log(self.raw()) },
            Seat::Taken,
            Seat::Vacant,
        )
    }

    fn start_log(&self) -> Result<(), Fault> {
        unsafe { crustacean_worker_office_start_log(self.raw()) }.finished()
    }

    fn hand_to_log(&self) {
        unsafe { crustacean_worker_office_hand_to_log(self.raw()) };
    }

    fn consider_storage(&self) -> Recruitment {
        match unsafe { crustacean_worker_office_consider_storage(self.raw()) } {
            0 => Recruitment::Start,
            1 => Recruitment::Repeat,
            _ => Recruitment::Refuse,
        }
    }

    fn start_storage(&self) -> Result<(), Fault> {
        unsafe { crustacean_worker_office_start_storage(self.raw()) }.finished()
    }

    fn repeat_storage(&self) {
        unsafe { crustacean_worker_office_repeat_storage(self.raw()) };
    }

    fn refuse_storage(&self) {
        unsafe { crustacean_worker_office_refuse_storage(self.raw()) };
    }

    fn blob_seat(&self) -> Seat {
        flagged(
            unsafe { crustacean_worker_office_lacks_blob_worker(self.raw()) },
            Seat::Vacant,
            Seat::Taken,
        )
    }

    fn start_blob_worker(&self) -> Result<(), Fault> {
        unsafe { crustacean_worker_office_start_blob_worker(self.raw()) }.finished()
    }

    fn refuse_blob_worker(&self) {
        unsafe { crustacean_worker_office_refuse_blob_worker(self.raw()) };
    }

    fn report_ping(&self) {
        unsafe { crustacean_worker_office_report_ping(self.raw()) };
    }

    fn change_logging_rate(&self, current: f64) -> f64 {
        unsafe { crustacean_worker_office_change_logging_rate(self.raw(), current) }
    }

    fn monitor_now(&self) {
        unsafe { crustacean_worker_office_monitor_now(self.raw()) };
    }

    fn monitor_in(&self, seconds: f64) {
        unsafe { crustacean_worker_office_monitor_in(self.raw(), seconds) };
    }

    fn monitor(&self) {
        unsafe { crustacean_worker_office_monitor(self.raw()) };
    }

    fn logging_interval(&self) -> f64 {
        unsafe { crustacean_worker_office_logging_interval(self.raw()) }
    }

    fn answer_event_log(&self) {
        unsafe { crustacean_worker_office_answer_event_log(self.raw()) };
    }

    fn dump_trace_batch(&self) {
        unsafe { crustacean_worker_office_dump_trace_batch(self.raw()) };
    }

    fn answer_stores(&self) {
        unsafe { crustacean_worker_office_answer_stores(self.raw()) };
    }

    fn take_snapshot(&self) {
        unsafe { crustacean_worker_office_take_snapshot(self.raw()) };
    }

    fn cancel_recoveries(&self) {
        unsafe { crustacean_worker_office_cancel_recoveries(self.raw()) };
    }

    fn end_role(&self, ending: Ending, fault: &Fault) {
        unsafe { crustacean_worker_office_end_role(self.raw(), ending, Outcome::from(*fault)) };
    }

    fn dismiss(&self) {
        unsafe { crustacean_worker_office_dismiss(self.raw()) };
    }

    fn begin_shutdown(&self) {
        unsafe { crustacean_worker_office_begin_shutdown(self.raw()) };
    }

    fn files_closed(&self) -> Operation<()> {
        finished(unsafe { crustacean_worker_office_files_closed(self.raw()) })
    }

    fn report_shutdown(&self) {
        unsafe { crustacean_worker_office_report_shutdown(self.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_worker_office_hold(
    office: NonNull<RawOffice>,
    worker: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *worker },
    };
    let life = hold_office(FlowOffice { office, host });
    completion.run::<()>(life.map_ok(|never| match never {}))
}
