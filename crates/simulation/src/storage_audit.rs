use std::ptr::NonNull;

use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::{
    audit::{Desk, Finding, Mismatch, Pace, Verdict},
    replica_audit::{ReplicaDesk, Work, audit_replicas},
    shard_audit::{Count, Holdings, Oddity, ShardDesk, Tracking, audit_shard},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Items, Span},
    storage_reads::{FlowRows, RawRows},
};

#[repr(C)]
pub struct RawAudit {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawRival {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawHoldings {
    complete: Span,
    version: i64,
    ranges: usize,
}

#[derive(Clone, Copy)]
#[repr(u32)]
enum View {
    Local,
    ServerKeys,
    KeyServers,
}

unsafe extern "C-unwind" {
    fn crustacean_storage_audit_drop(audit: *mut RawAudit);
    fn crustacean_storage_audit_range(audit: *mut RawAudit) -> Span;
    fn crustacean_storage_audit_take_slot(audit: *mut RawAudit) -> *mut RawOperation;
    fn crustacean_storage_audit_hold_slot(audit: *mut RawAudit);
    fn crustacean_storage_audit_open(audit: *mut RawAudit);
    fn crustacean_storage_audit_throttle(audit: *mut RawAudit, bytes: i64) -> *mut RawOperation;
    fn crustacean_storage_audit_recover(audit: *mut RawAudit, fault: Outcome) -> *mut RawOperation;
    fn crustacean_storage_audit_restart(audit: *mut RawAudit);
    fn crustacean_storage_audit_read(audit: *mut RawAudit, range: Span) -> *mut RawOperation;
    fn crustacean_storage_audit_persist(
        audit: *mut RawAudit,
        finding: u32,
        range: Span,
    ) -> *mut RawOperation;
    fn crustacean_storage_audit_accept(audit: *mut RawAudit);
    fn crustacean_storage_audit_refuse(audit: *mut RawAudit, code: i32);
    fn crustacean_storage_audit_report_partial(audit: *mut RawAudit, claim: Span, pace: Pace);
    fn crustacean_storage_audit_report_failure(
        audit: *mut RawAudit,
        fault: Outcome,
        reason: Items<u8>,
        pace: Pace,
        elapsed: f64,
    );

    fn crustacean_storage_shard_audit_is_tracking(audit: *mut RawAudit) -> u32;
    fn crustacean_storage_shard_audit_start_tracking(audit: *mut RawAudit, version: i64);
    fn crustacean_storage_shard_audit_stop_tracking(audit: *mut RawAudit);
    fn crustacean_storage_shard_audit_version(audit: *mut RawAudit) -> i64;
    fn crustacean_storage_shard_audit_caught_up(
        audit: *mut RawAudit,
        version: i64,
        seconds: f64,
    ) -> *mut RawOperation;
    fn crustacean_storage_shard_audit_find_shards(audit: *mut RawAudit, range: Span) -> Outcome;
    fn crustacean_storage_shard_audit_holdings(audit: *mut RawAudit, view: u32) -> RawHoldings;
    fn crustacean_storage_shard_audit_holding(
        audit: *mut RawAudit,
        view: u32,
        index: usize,
    ) -> Span;
    fn crustacean_storage_shard_audit_read_bytes(audit: *mut RawAudit) -> i64;
    fn crustacean_storage_shard_audit_most_rereads(audit: *mut RawAudit) -> i32;
    fn crustacean_storage_shard_audit_assignments(
        audit: *mut RawAudit,
        since: i64,
        until: i64,
    ) -> usize;
    fn crustacean_storage_shard_audit_report_oddity(audit: *mut RawAudit, oddity: u32);
    fn crustacean_storage_shard_audit_report_slow(audit: *mut RawAudit, version: i64);
    fn crustacean_storage_shard_audit_report_read(audit: *mut RawAudit, claim: Span, version: i64);
    fn crustacean_storage_shard_audit_report_count(
        audit: *mut RawAudit,
        claim: Span,
        current: Count,
        total: Count,
    );
    fn crustacean_storage_shard_audit_report_orphans(
        audit: *mut RawAudit,
        claim: Span,
        ranges: Items<Span>,
    );
    fn crustacean_storage_shard_audit_report_key_servers(
        audit: *mut RawAudit,
        claim: Span,
        server_key: Span,
        key_server: Span,
    );
    fn crustacean_storage_shard_audit_report_local(
        audit: *mut RawAudit,
        claim: Span,
        server_key: Span,
        shard: Span,
    );
    fn crustacean_storage_shard_audit_report_complete(
        audit: *mut RawAudit,
        claim: Span,
        count: Count,
        pace: Pace,
        elapsed: f64,
    );

    fn crustacean_storage_replica_audit_report_round(audit: *mut RawAudit, rest: Span);
    fn crustacean_storage_replica_audit_find_servers(audit: *mut RawAudit) -> *mut RawOperation;
    fn crustacean_storage_replica_audit_choose_version(audit: *mut RawAudit) -> *mut RawOperation;
    fn crustacean_storage_replica_audit_remotes(audit: *mut RawAudit) -> usize;
    fn crustacean_storage_replica_audit_check(
        audit: *mut RawAudit,
        index: usize,
        rest: Span,
    ) -> Outcome;
    fn crustacean_storage_replica_audit_copy(audit: *mut RawAudit, index: usize) -> *mut RawRows;
    fn crustacean_storage_replica_audit_copy_bytes(audit: *mut RawAudit, index: usize) -> i64;
    fn crustacean_storage_replica_audit_identify(
        audit: *mut RawAudit,
        server: usize,
    ) -> *mut RawRival;
    fn crustacean_storage_replica_audit_dismiss(rival: *mut RawRival);
    fn crustacean_storage_replica_audit_report_nothing_to_compare(audit: *mut RawAudit);
    fn crustacean_storage_replica_audit_report_difference(
        audit: *mut RawAudit,
        server: usize,
        rival: *const RawRival,
        row: usize,
        verdict: u32,
        claim: Span,
    );
    fn crustacean_storage_replica_audit_report_statistics(
        audit: *mut RawAudit,
        claim: Span,
        work: Work,
    );
    fn crustacean_storage_replica_audit_report_errors(
        audit: *mut RawAudit,
        errors: usize,
        claim: Span,
    );
    fn crustacean_storage_replica_audit_report_complete(
        audit: *mut RawAudit,
        claim: Span,
        work: Work,
        pace: Pace,
        elapsed: f64,
    );
}

struct FlowAudit {
    audit: NonNull<RawAudit>,
    host: FlowHost,
}

impl FlowAudit {
    fn raw(&self) -> *mut RawAudit {
        self.audit.as_ptr()
    }

    fn holdings(&self, view: View) -> Holdings {
        let view = view as u32;
        let found = unsafe { crustacean_storage_shard_audit_holdings(self.raw(), view) };
        Holdings {
            complete: unsafe { found.complete.to_range() },
            version: Version(found.version),
            ranges: (0..found.ranges)
                .map(|index| unsafe {
                    crustacean_storage_shard_audit_holding(self.raw(), view, index).to_range()
                })
                .collect(),
        }
    }
}

impl Drop for FlowAudit {
    fn drop(&mut self) {
        unsafe { crustacean_storage_audit_drop(self.raw()) };
    }
}

impl Desk for FlowAudit {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn range(&self) -> KeyRange {
        unsafe { crustacean_storage_audit_range(self.raw()).to_range() }
    }

    fn take_slot(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_audit_take_slot(self.raw()) })
    }

    fn hold_slot(&self) {
        unsafe { crustacean_storage_audit_hold_slot(self.raw()) };
    }

    fn open(&self) {
        unsafe { crustacean_storage_audit_open(self.raw()) };
    }

    fn throttle(&self, bytes: i64) -> Operation<()> {
        finished(unsafe { crustacean_storage_audit_throttle(self.raw(), bytes) })
    }

    fn recover(&self, fault: &Fault) -> Operation<()> {
        finished(unsafe { crustacean_storage_audit_recover(self.raw(), (*fault).into()) })
    }

    fn restart(&self) {
        unsafe { crustacean_storage_audit_restart(self.raw()) };
    }

    fn read(&self, range: &KeyRange) -> Operation<()> {
        finished(unsafe { crustacean_storage_audit_read(self.raw(), Span::from(range)) })
    }

    fn persist(&self, finding: Finding, range: &KeyRange) -> Operation<()> {
        finished(unsafe {
            crustacean_storage_audit_persist(self.raw(), finding as u32, Span::from(range))
        })
    }

    fn accept(&self) {
        unsafe { crustacean_storage_audit_accept(self.raw()) };
    }

    fn refuse(&self, code: ErrorCode) {
        unsafe { crustacean_storage_audit_refuse(self.raw(), code.0) };
    }

    fn report_partial(&self, claim: &KeyRange, pace: Pace) {
        unsafe { crustacean_storage_audit_report_partial(self.raw(), Span::from(claim), pace) };
    }

    fn report_failure(&self, fault: &Fault, reason: &'static str, pace: Pace, elapsed: f64) {
        unsafe {
            crustacean_storage_audit_report_failure(
                self.raw(),
                (*fault).into(),
                Items::from(reason.as_bytes()),
                pace,
                elapsed,
            );
        };
    }
}

fn spans(mismatch: &Mismatch) -> (Span, Span) {
    let nothing = KeyRange::until_key("".into());
    (
        Span::from(mismatch.left.as_ref().unwrap_or(&nothing)),
        Span::from(mismatch.right.as_ref().unwrap_or(&nothing)),
    )
}

impl ShardDesk for FlowAudit {
    fn tracking(&self) -> Tracking {
        match unsafe { crustacean_storage_shard_audit_is_tracking(self.raw()) } {
            0 => Tracking::Idle,
            _ => Tracking::Busy,
        }
    }

    fn start_tracking(&self, version: Version) {
        unsafe { crustacean_storage_shard_audit_start_tracking(self.raw(), version.0) };
    }

    fn stop_tracking(&self) {
        unsafe { crustacean_storage_shard_audit_stop_tracking(self.raw()) };
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_storage_shard_audit_version(self.raw()) })
    }

    fn caught_up(&self, version: Version, seconds: f64) -> Operation<()> {
        finished(unsafe {
            crustacean_storage_shard_audit_caught_up(self.raw(), version.0, seconds)
        })
    }

    fn local_shards(&self, range: &KeyRange) -> Result<Holdings, Fault> {
        unsafe { crustacean_storage_shard_audit_find_shards(self.raw(), Span::from(range)) }
            .finished()?;
        Ok(self.holdings(View::Local))
    }

    fn server_keys(&self) -> Holdings {
        self.holdings(View::ServerKeys)
    }

    fn key_servers(&self) -> Holdings {
        self.holdings(View::KeyServers)
    }

    fn read_bytes(&self) -> i64 {
        unsafe { crustacean_storage_shard_audit_read_bytes(self.raw()) }
    }

    fn most_rereads(&self) -> i32 {
        unsafe { crustacean_storage_shard_audit_most_rereads(self.raw()) }
    }

    fn assignments(&self, since: Version, until: Version) -> usize {
        unsafe { crustacean_storage_shard_audit_assignments(self.raw(), since.0, until.0) }
    }

    fn report_oddity(&self, oddity: Oddity) {
        unsafe { crustacean_storage_shard_audit_report_oddity(self.raw(), oddity as u32) };
    }

    fn report_slow(&self, version: Version) {
        unsafe { crustacean_storage_shard_audit_report_slow(self.raw(), version.0) };
    }

    fn report_read(&self, claim: &KeyRange, version: Version) {
        unsafe {
            crustacean_storage_shard_audit_report_read(self.raw(), Span::from(claim), version.0);
        };
    }

    fn report_count(&self, claim: &KeyRange, current: Count, total: Count) {
        unsafe {
            crustacean_storage_shard_audit_report_count(
                self.raw(),
                Span::from(claim),
                current,
                total,
            );
        };
    }

    fn report_orphans(&self, claim: &KeyRange, ranges: &[KeyRange]) {
        let ranges: Vec<_> = ranges.iter().map(Span::from).collect();
        unsafe {
            crustacean_storage_shard_audit_report_orphans(
                self.raw(),
                Span::from(claim),
                Items::from(ranges.as_slice()),
            );
        };
    }

    fn report_key_servers(&self, claim: &KeyRange, mismatch: &Mismatch) {
        let (server_key, key_server) = spans(mismatch);
        unsafe {
            crustacean_storage_shard_audit_report_key_servers(
                self.raw(),
                Span::from(claim),
                server_key,
                key_server,
            );
        };
    }

    fn report_local(&self, claim: &KeyRange, mismatch: &Mismatch) {
        let (server_key, shard) = spans(mismatch);
        unsafe {
            crustacean_storage_shard_audit_report_local(
                self.raw(),
                Span::from(claim),
                server_key,
                shard,
            );
        };
    }

    fn report_shards_complete(&self, claim: &KeyRange, count: Count, pace: Pace, elapsed: f64) {
        unsafe {
            crustacean_storage_shard_audit_report_complete(
                self.raw(),
                Span::from(claim),
                count,
                pace,
                elapsed,
            );
        };
    }
}

pub struct FlowRival {
    raw: *mut RawRival,
    server: usize,
}

impl Drop for FlowRival {
    fn drop(&mut self) {
        unsafe { crustacean_storage_replica_audit_dismiss(self.raw) };
    }
}

impl ReplicaDesk for FlowAudit {
    type Copy = FlowRows;
    type Rival = FlowRival;

    fn report_round(&self, rest: &KeyRange) {
        unsafe { crustacean_storage_replica_audit_report_round(self.raw(), Span::from(rest)) };
    }

    fn find_servers(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_replica_audit_find_servers(self.raw()) })
    }

    fn choose_version(&self) -> Operation<Version> {
        started(unsafe { crustacean_storage_replica_audit_choose_version(self.raw()) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn remotes(&self) -> usize {
        unsafe { crustacean_storage_replica_audit_remotes(self.raw()) }
    }

    fn copy(&self, index: usize, rest: &KeyRange) -> Result<FlowRows, Fault> {
        unsafe { crustacean_storage_replica_audit_check(self.raw(), index, Span::from(rest)) }
            .finished()?;
        Ok(FlowRows::received(unsafe {
            crustacean_storage_replica_audit_copy(self.raw(), index)
        }))
    }

    fn copy_bytes(&self, index: usize) -> i64 {
        unsafe { crustacean_storage_replica_audit_copy_bytes(self.raw(), index) }
    }

    fn identify(&self, server: usize) -> FlowRival {
        FlowRival {
            raw: unsafe { crustacean_storage_replica_audit_identify(self.raw(), server) },
            server,
        }
    }

    fn report_nothing_to_compare(&self) {
        unsafe { crustacean_storage_replica_audit_report_nothing_to_compare(self.raw()) };
    }

    fn report_difference(&self, rival: &FlowRival, row: usize, verdict: Verdict, claim: &KeyRange) {
        unsafe {
            crustacean_storage_replica_audit_report_difference(
                self.raw(),
                rival.server,
                rival.raw,
                row,
                verdict as u32,
                Span::from(claim),
            );
        };
    }

    fn report_statistics(&self, claim: &KeyRange, work: Work) {
        unsafe {
            crustacean_storage_replica_audit_report_statistics(self.raw(), Span::from(claim), work);
        };
    }

    fn report_errors(&self, errors: usize, claim: &KeyRange) {
        unsafe {
            crustacean_storage_replica_audit_report_errors(self.raw(), errors, Span::from(claim));
        };
    }

    fn report_copies_complete(&self, claim: &KeyRange, work: Work, pace: Pace, elapsed: f64) {
        unsafe {
            crustacean_storage_replica_audit_report_complete(
                self.raw(),
                Span::from(claim),
                work,
                pace,
                elapsed,
            );
        };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_shard_audit_run(
    audit: NonNull<RawAudit>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run(audit_shard(FlowAudit { audit, host }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_replica_audit_run(
    audit: NonNull<RawAudit>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run(audit_replicas(FlowAudit { audit, host }))
}
