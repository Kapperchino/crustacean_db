use std::ptr::NonNull;

use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::core::{
    Audit, Core, CostReport, Counter, Event, Lag, LagTuning, Logs, Pacer, Pull, Recovery, Reporter,
    ShardQuestion, attend, check_lag, run_core,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
};

#[repr(C)]
struct RawCostReport {
    is_new_reporter: u32,
    posted: f64,
    latest: f64,
}

#[repr(C)]
struct RawLagTuning {
    interval: f64,
    versions: i64,
    checks: i32,
}

#[repr(C)]
pub struct RawCounter {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_counter_drop(source: *mut RawCounter);
    fn crustacean_storage_counter_asked(source: *mut RawCounter) -> *mut RawOperation;
    fn crustacean_storage_counter_admit(source: *mut RawCounter);
}

struct FlowCounter {
    source: NonNull<RawCounter>,
}

impl FlowCounter {
    fn raw(&self) -> *mut RawCounter {
        self.source.as_ptr()
    }
}

impl Drop for FlowCounter {
    fn drop(&mut self) {
        unsafe { crustacean_storage_counter_drop(self.raw()) };
    }
}

impl Counter for FlowCounter {
    fn asked(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_counter_asked(self.raw()) })
    }

    fn admit(&self) {
        unsafe { crustacean_storage_counter_admit(self.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_counter_run(
    source: NonNull<RawCounter>,
    completion: RawCompletion,
) -> u64 {
    let source = FlowCounter { source };
    completion.run::<()>(attend(source).map_ok(|never| match never {}))
}

#[repr(C)]
pub struct RawPacer {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_pacer_drop(source: *mut RawPacer);
    fn crustacean_storage_pacer_tuning(source: *mut RawPacer) -> RawLagTuning;
    fn crustacean_storage_pacer_open_read(source: *mut RawPacer);
    fn crustacean_storage_pacer_newest_committed(source: *mut RawPacer) -> *mut RawOperation;
    fn crustacean_storage_pacer_recover(source: *mut RawPacer, fault: Outcome)
    -> *mut RawOperation;
    fn crustacean_storage_pacer_version(source: *mut RawPacer) -> i64;
    fn crustacean_storage_pacer_set_lag(source: *mut RawPacer, lag: u32);
}

struct FlowPacer {
    source: NonNull<RawPacer>,
    host: FlowHost,
}

impl FlowPacer {
    fn raw(&self) -> *mut RawPacer {
        self.source.as_ptr()
    }
}

impl Drop for FlowPacer {
    fn drop(&mut self) {
        unsafe { crustacean_storage_pacer_drop(self.raw()) };
    }
}

impl Pacer for FlowPacer {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn tuning(&self) -> LagTuning {
        let raw = unsafe { crustacean_storage_pacer_tuning(self.raw()) };
        LagTuning {
            interval: raw.interval,
            versions: raw.versions,
            checks: raw.checks,
        }
    }

    fn open_read(&self) {
        unsafe { crustacean_storage_pacer_open_read(self.raw()) };
    }

    fn newest_committed(&self) -> Operation<Version> {
        started(unsafe { crustacean_storage_pacer_newest_committed(self.raw()) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_storage_pacer_recover(self.raw(), fault.into()) })
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_storage_pacer_version(self.raw()) })
    }

    fn set_lag(&self, lag: Lag) {
        unsafe { crustacean_storage_pacer_set_lag(self.raw(), u32::from(lag == Lag::Large)) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_pacer_run(
    source: NonNull<RawPacer>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let source = FlowPacer {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<()>(check_lag(source).map_ok(|never| match never {}))
}

#[repr(C)]
pub struct RawCore {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_core_drop(source: *mut RawCore);
    fn crustacean_storage_core_open(source: *mut RawCore);
    fn crustacean_storage_core_count_loop(source: *mut RawCore);
    fn crustacean_storage_core_report_slow_loop(source: *mut RawCore, elapsed: f64);
    fn crustacean_storage_core_occurred(source: *mut RawCore, event: u32) -> *mut RawOperation;
    fn crustacean_storage_core_quiet_period(source: *mut RawCore) -> f64;
    fn crustacean_storage_core_last_update(source: *mut RawCore) -> f64;
    fn crustacean_storage_core_become_quiet(source: *mut RawCore);
    fn crustacean_storage_core_check_traffic_after(source: *mut RawCore, seconds: f64);
    fn crustacean_storage_core_follow_servers(source: *mut RawCore);
    fn crustacean_storage_core_recovery(source: *mut RawCore) -> u32;
    fn crustacean_storage_core_connect_logs(source: *mut RawCore) -> Outcome;
    fn crustacean_storage_core_read_logs(source: *mut RawCore) -> Outcome;
    fn crustacean_storage_core_pull(source: *mut RawCore) -> u32;
    fn crustacean_storage_core_restart_updates(source: *mut RawCore);
    fn crustacean_storage_core_follow_latency_bands(source: *mut RawCore);
    fn crustacean_storage_core_shard_question(source: *mut RawCore) -> u32;
    fn crustacean_storage_core_answer_shard_state(source: *mut RawCore);
    fn crustacean_storage_core_await_shard(source: *mut RawCore);
    fn crustacean_storage_core_answer_queue(source: *mut RawCore) -> Outcome;
    fn crustacean_storage_core_answer_engine(source: *mut RawCore);
    fn crustacean_storage_core_finish_pull(source: *mut RawCore);
    fn crustacean_storage_core_logs(source: *mut RawCore) -> u32;
    fn crustacean_storage_core_update(source: *mut RawCore);
    fn crustacean_storage_core_stop_updates(source: *mut RawCore);
    fn crustacean_storage_core_make_checkpoint(source: *mut RawCore);
    fn crustacean_storage_core_send_checkpoint(source: *mut RawCore);
    fn crustacean_storage_core_cost_report(source: *mut RawCore) -> RawCostReport;
    fn crustacean_storage_core_follow_reporter(source: *mut RawCore);
    fn crustacean_storage_core_accept_costs(source: *mut RawCore);
    fn crustacean_storage_core_send_checkpoint_rows(source: *mut RawCore);
    fn crustacean_storage_core_audit(source: *mut RawCore) -> u32;
    fn crustacean_storage_core_refuse_audit(source: *mut RawCore);
    fn crustacean_storage_core_audit_replicas(source: *mut RawCore);
    fn crustacean_storage_core_audit_shard(source: *mut RawCore);
    fn crustacean_storage_core_refuse_unknown_audit(source: *mut RawCore);
    fn crustacean_storage_core_publish_statistics(source: *mut RawCore);
    fn crustacean_storage_core_refuse_hot_shards(source: *mut RawCore);
    fn crustacean_storage_core_refuse_check_sum(source: *mut RawCore);
    fn crustacean_storage_core_forget(source: *mut RawCore, event: u32);
}

struct FlowCore {
    source: NonNull<RawCore>,
    host: FlowHost,
}

impl FlowCore {
    fn raw(&self) -> *mut RawCore {
        self.source.as_ptr()
    }
}

impl Drop for FlowCore {
    fn drop(&mut self) {
        unsafe { crustacean_storage_core_drop(self.raw()) };
    }
}

impl Core for FlowCore {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn open(&self) {
        unsafe { crustacean_storage_core_open(self.raw()) };
    }

    fn count_loop(&self) {
        unsafe { crustacean_storage_core_count_loop(self.raw()) };
    }

    fn report_slow_loop(&self, elapsed: f64) {
        unsafe { crustacean_storage_core_report_slow_loop(self.raw(), elapsed) };
    }

    fn occurred(&self, event: Event) -> Operation<()> {
        finished(unsafe { crustacean_storage_core_occurred(self.raw(), event as u32) })
    }

    fn quiet_period(&self) -> f64 {
        unsafe { crustacean_storage_core_quiet_period(self.raw()) }
    }

    fn last_update(&self) -> f64 {
        unsafe { crustacean_storage_core_last_update(self.raw()) }
    }

    fn become_quiet(&self) {
        unsafe { crustacean_storage_core_become_quiet(self.raw()) };
    }

    fn check_traffic_after(&self, seconds: f64) {
        unsafe { crustacean_storage_core_check_traffic_after(self.raw(), seconds) };
    }

    fn follow_servers(&self) {
        unsafe { crustacean_storage_core_follow_servers(self.raw()) };
    }

    fn recovery(&self) -> Recovery {
        match unsafe { crustacean_storage_core_recovery(self.raw()) } {
            0 => Recovery::Underway,
            _ => Recovery::AcceptingCommits,
        }
    }

    fn connect_logs(&self) -> Result<Logs, Fault> {
        unsafe { crustacean_storage_core_connect_logs(self.raw()) }.finished()?;
        Ok(self.logs())
    }

    fn read_logs(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_core_read_logs(self.raw()) }.finished()
    }

    fn pull(&self) -> Pull {
        match unsafe { crustacean_storage_core_pull(self.raw()) } {
            0 => Pull::Waiting,
            _ => Pull::Received,
        }
    }

    fn restart_updates(&self) {
        unsafe { crustacean_storage_core_restart_updates(self.raw()) };
    }

    fn follow_latency_bands(&self) {
        unsafe { crustacean_storage_core_follow_latency_bands(self.raw()) };
    }

    fn shard_question(&self) -> ShardQuestion {
        match unsafe { crustacean_storage_core_shard_question(self.raw()) } {
            0 => ShardQuestion::Now,
            _ => ShardQuestion::WhenReady,
        }
    }

    fn answer_shard_state(&self) {
        unsafe { crustacean_storage_core_answer_shard_state(self.raw()) };
    }

    fn await_shard(&self) {
        unsafe { crustacean_storage_core_await_shard(self.raw()) };
    }

    fn answer_queue(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_core_answer_queue(self.raw()) }.finished()
    }

    fn answer_engine(&self) {
        unsafe { crustacean_storage_core_answer_engine(self.raw()) };
    }

    fn finish_pull(&self) {
        unsafe { crustacean_storage_core_finish_pull(self.raw()) };
    }

    fn logs(&self) -> Logs {
        match unsafe { crustacean_storage_core_logs(self.raw()) } {
            0 => Logs::Missing,
            _ => Logs::Known,
        }
    }

    fn update(&self) {
        unsafe { crustacean_storage_core_update(self.raw()) };
    }

    fn stop_updates(&self) {
        unsafe { crustacean_storage_core_stop_updates(self.raw()) };
    }

    fn make_checkpoint(&self) {
        unsafe { crustacean_storage_core_make_checkpoint(self.raw()) };
    }

    fn send_checkpoint(&self) {
        unsafe { crustacean_storage_core_send_checkpoint(self.raw()) };
    }

    fn cost_report(&self) -> CostReport {
        let raw = unsafe { crustacean_storage_core_cost_report(self.raw()) };
        CostReport {
            reporter: match raw.is_new_reporter {
                0 => Reporter::Known,
                _ => Reporter::New,
            },
            posted: raw.posted,
            latest: raw.latest,
        }
    }

    fn follow_reporter(&self) {
        unsafe { crustacean_storage_core_follow_reporter(self.raw()) };
    }

    fn accept_costs(&self) {
        unsafe { crustacean_storage_core_accept_costs(self.raw()) };
    }

    fn send_checkpoint_rows(&self) {
        unsafe { crustacean_storage_core_send_checkpoint_rows(self.raw()) };
    }

    fn audit(&self) -> Audit {
        match unsafe { crustacean_storage_core_audit(self.raw()) } {
            0 => Audit::Invalid,
            1 => Audit::Replicas,
            2 => Audit::Shard,
            _ => Audit::Unknown,
        }
    }

    fn refuse_audit(&self) {
        unsafe { crustacean_storage_core_refuse_audit(self.raw()) };
    }

    fn audit_replicas(&self) {
        unsafe { crustacean_storage_core_audit_replicas(self.raw()) };
    }

    fn audit_shard(&self) {
        unsafe { crustacean_storage_core_audit_shard(self.raw()) };
    }

    fn refuse_unknown_audit(&self) {
        unsafe { crustacean_storage_core_refuse_unknown_audit(self.raw()) };
    }

    fn publish_statistics(&self) {
        unsafe { crustacean_storage_core_publish_statistics(self.raw()) };
    }

    fn refuse_hot_shards(&self) {
        unsafe { crustacean_storage_core_refuse_hot_shards(self.raw()) };
    }

    fn refuse_check_sum(&self) {
        unsafe { crustacean_storage_core_refuse_check_sum(self.raw()) };
    }

    fn forget(&self, event: Event) {
        unsafe { crustacean_storage_core_forget(self.raw(), event as u32) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_core_run(
    source: NonNull<RawCore>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let source = FlowCore {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<()>(run_core(source).map_ok(|never| match never {}))
}
