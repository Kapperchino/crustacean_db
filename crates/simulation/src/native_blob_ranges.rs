use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_native_client::blob_ranges::{
    Activity, Alignment, Census, Checking, Flushing, Listing, Marking, Outlasting, Presence,
    Progress, Purge, Remainder, Restoring, Span, Verdict, Verifying, Wish, check, flush, list,
    mark, outlast, purge, restore, take_census, verify,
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
    memory::{Collector, Items, collected, flagged},
};

#[repr(C)]
pub struct RawSpan {
    begin: Items<u8>,
    end: Items<u8>,
}

impl From<&Span> for RawSpan {
    fn from(span: &Span) -> Self {
        Self {
            begin: span.begin.as_ref().into(),
            end: span.end.as_ref().into(),
        }
    }
}

impl From<RawSpan> for Span {
    fn from(span: RawSpan) -> Self {
        Self {
            begin: Bytes::copy_from_slice(unsafe { span.begin.as_slice() }),
            end: Bytes::copy_from_slice(unsafe { span.end.as_slice() }),
        }
    }
}

#[repr(C)]
pub struct PerhapsVersion {
    is_present: i32,
    version: i64,
}

impl From<PerhapsVersion> for Option<Version> {
    fn from(raw: PerhapsVersion) -> Self {
        flagged(raw.is_present, Some(Version(raw.version)), None)
    }
}

impl From<Option<Version>> for PerhapsVersion {
    fn from(version: Option<Version>) -> Self {
        Self {
            is_present: i32::from(version.is_some()),
            version: version.map_or(0, |version| version.0),
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_blob_ranges_listing_drop(desk: *mut RawDesk);
    fn crustacean_blob_ranges_listing_read(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_listing_activities(desk: *mut RawDesk, activities: Collector<i32>);
    fn crustacean_blob_ranges_listing_keep(desk: *mut RawDesk, row: usize);
    fn crustacean_blob_ranges_listing_remainder(desk: *mut RawDesk) -> i32;
    fn crustacean_blob_ranges_purge_drop(desk: *mut RawDesk);
    fn crustacean_blob_ranges_purge_prefer(desk: *mut RawDesk);
    fn crustacean_blob_ranges_purge_read_version(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_purge_reset(desk: *mut RawDesk);
    fn crustacean_blob_ranges_purge_reject_version(desk: *mut RawDesk, version: i64);
    fn crustacean_blob_ranges_purge_tenant_ready(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_purge_enter_tenant(desk: *mut RawDesk);
    fn crustacean_blob_ranges_purge_find_edges(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_purge_alignment(desk: *mut RawDesk) -> i32;
    fn crustacean_blob_ranges_purge_reject_range(desk: *mut RawDesk, version: i64);
    fn crustacean_blob_ranges_purge_write(desk: *mut RawDesk, version: i64);
    fn crustacean_blob_ranges_purge_commit(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_purge_learn_key(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_purge_recover(
        desk: *mut RawDesk,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_blob_ranges_outlasting_drop(desk: *mut RawDesk);
    fn crustacean_blob_ranges_outlasting_read(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_outlasting_presence(desk: *mut RawDesk) -> i32;
    fn crustacean_blob_ranges_outlasting_watch(desk: *mut RawDesk);
    fn crustacean_blob_ranges_outlasting_commit(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_outlasting_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_outlasting_reset(desk: *mut RawDesk);
    fn crustacean_blob_ranges_outlasting_recover(
        desk: *mut RawDesk,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_blob_ranges_verifying_drop(desk: *mut RawDesk);
    fn crustacean_blob_ranges_verifying_read_version(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_verifying_reject_version(desk: *mut RawDesk, version: i64);
    fn crustacean_blob_ranges_verifying_tenant_ready(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_verifying_enter_tenant(desk: *mut RawDesk);
    fn crustacean_blob_ranges_verifying_range(desk: *mut RawDesk, spans: Collector<RawSpan>);
    fn crustacean_blob_ranges_verifying_load(
        desk: *mut RawDesk,
        begin: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_blob_ranges_verifying_granules(desk: *mut RawDesk, spans: Collector<RawSpan>);
    fn crustacean_blob_ranges_verifying_check(
        desk: *mut RawDesk,
        span: RawSpan,
        version: PerhapsVersion,
    );
    fn crustacean_blob_ranges_verifying_checked(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_verifying_recover(
        desk: *mut RawDesk,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_blob_ranges_verifying_settle(desk: *mut RawDesk, version: i64);
    fn crustacean_blob_ranges_checking_drop(desk: *mut RawDesk);
    fn crustacean_blob_ranges_checking_read_version(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_checking_summarize(
        desk: *mut RawDesk,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_blob_ranges_checking_recover(
        desk: *mut RawDesk,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_blob_ranges_checking_settle(desk: *mut RawDesk, version: i64);
    fn crustacean_blob_ranges_census_drop(desk: *mut RawDesk);
    fn crustacean_blob_ranges_census_tenant_ready(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_census_enter_tenant(desk: *mut RawDesk);
    fn crustacean_blob_ranges_census_read(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_census_recover(
        desk: *mut RawDesk,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_blob_ranges_census_publish(desk: *mut RawDesk);
    fn crustacean_blob_ranges_restoring_drop(desk: *mut RawDesk);
    fn crustacean_blob_ranges_restoring_read(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_restoring_progress(desk: *mut RawDesk) -> Outcome;
    fn crustacean_blob_ranges_restoring_write(desk: *mut RawDesk);
    fn crustacean_blob_ranges_restoring_commit(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_restoring_recover(
        desk: *mut RawDesk,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_blob_ranges_restoring_settle(desk: *mut RawDesk, is_done: i32);
    fn crustacean_blob_ranges_marking_drop(desk: *mut RawDesk);
    fn crustacean_blob_ranges_marking_tenant_ready(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_marking_enter_tenant(desk: *mut RawDesk);
    fn crustacean_blob_ranges_marking_range(desk: *mut RawDesk, spans: Collector<RawSpan>);
    fn crustacean_blob_ranges_marking_find_begin(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_marking_find_end(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_marking_found(desk: *mut RawDesk, spans: Collector<RawSpan>);
    fn crustacean_blob_ranges_marking_write(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_marking_write_log(desk: *mut RawDesk);
    fn crustacean_blob_ranges_marking_commit(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_marking_recover(
        desk: *mut RawDesk,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_blob_ranges_marking_settle(desk: *mut RawDesk, is_done: i32);
    fn crustacean_blob_ranges_flushing_drop(desk: *mut RawDesk);
    fn crustacean_blob_ranges_flushing_tenant_ready(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_flushing_enter_tenant(desk: *mut RawDesk);
    fn crustacean_blob_ranges_flushing_read_version(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_flushing_flush(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_blob_ranges_flushing_settle(desk: *mut RawDesk, is_done: i32);
}

#[derive(Clone)]
struct FlowListing(Seat);

impl Hosted for FlowListing {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Listing for FlowListing {
    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_listing_read(self.0.raw()) })
    }

    fn activities(&self) -> Vec<Activity> {
        let activities: Vec<i32> = collected(|activities| unsafe {
            crustacean_blob_ranges_listing_activities(self.0.raw(), activities)
        });
        activities
            .into_iter()
            .map(|activity| flagged(activity, Activity::Active, Activity::Inactive))
            .collect()
    }

    fn keep(&self, row: usize) {
        unsafe { crustacean_blob_ranges_listing_keep(self.0.raw(), row) };
    }

    fn remainder(&self) -> Remainder {
        flagged(
            unsafe { crustacean_blob_ranges_listing_remainder(self.0.raw()) },
            Remainder::Some,
            Remainder::Nothing,
        )
    }
}

#[derive(Clone)]
struct FlowPurge(Seat);

impl Hosted for FlowPurge {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Purge for FlowPurge {
    fn prefer(&self) {
        unsafe { crustacean_blob_ranges_purge_prefer(self.0.raw()) };
    }

    fn read_version(&self) -> Operation<i64> {
        started(unsafe { crustacean_blob_ranges_purge_read_version(self.0.raw()) })
            .map_ok(|number| number as i64)
            .boxed_local()
    }

    fn reset(&self) {
        unsafe { crustacean_blob_ranges_purge_reset(self.0.raw()) };
    }

    fn reject_version(&self, version: Version) {
        unsafe { crustacean_blob_ranges_purge_reject_version(self.0.raw(), version.0) };
    }

    fn tenant_ready(&self) -> Option<Operation<()>> {
        let operation = unsafe { crustacean_blob_ranges_purge_tenant_ready(self.0.raw()) };
        (!operation.is_null()).then(|| finished(operation))
    }

    fn enter_tenant(&self) {
        unsafe { crustacean_blob_ranges_purge_enter_tenant(self.0.raw()) };
    }

    fn find_edges(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_purge_find_edges(self.0.raw()) })
    }

    fn alignment(&self) -> Alignment {
        flagged(
            unsafe { crustacean_blob_ranges_purge_alignment(self.0.raw()) },
            Alignment::Straight,
            Alignment::Crooked,
        )
    }

    fn reject_range(&self, version: Version) {
        unsafe { crustacean_blob_ranges_purge_reject_range(self.0.raw(), version.0) };
    }

    fn write(&self, version: Version) {
        unsafe { crustacean_blob_ranges_purge_write(self.0.raw(), version.0) };
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_purge_commit(self.0.raw()) })
    }

    fn learn_key(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_purge_learn_key(self.0.raw()) })
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_purge_recover(self.0.raw(), fault.into()) })
    }
}

#[derive(Clone)]
struct FlowOutlasting(Seat);

impl Hosted for FlowOutlasting {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Outlasting for FlowOutlasting {
    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_outlasting_read(self.0.raw()) })
    }

    fn presence(&self) -> Presence {
        flagged(
            unsafe { crustacean_blob_ranges_outlasting_presence(self.0.raw()) },
            Presence::Present,
            Presence::Absent,
        )
    }

    fn watch(&self) {
        unsafe { crustacean_blob_ranges_outlasting_watch(self.0.raw()) };
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_outlasting_commit(self.0.raw()) })
    }

    fn changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_outlasting_changed(self.0.raw()) })
    }

    fn reset(&self) {
        unsafe { crustacean_blob_ranges_outlasting_reset(self.0.raw()) };
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_outlasting_recover(self.0.raw(), fault.into()) })
    }
}

#[derive(Clone)]
struct FlowVerifying(Seat);

impl Hosted for FlowVerifying {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Verifying for FlowVerifying {
    fn read_version(&self) -> Operation<i64> {
        started(unsafe { crustacean_blob_ranges_verifying_read_version(self.0.raw()) })
            .map_ok(|number| number as i64)
            .boxed_local()
    }

    fn reject_version(&self, version: Version) {
        unsafe { crustacean_blob_ranges_verifying_reject_version(self.0.raw(), version.0) };
    }

    fn tenant_ready(&self) -> Option<Operation<()>> {
        let operation = unsafe { crustacean_blob_ranges_verifying_tenant_ready(self.0.raw()) };
        (!operation.is_null()).then(|| finished(operation))
    }

    fn enter_tenant(&self) {
        unsafe { crustacean_blob_ranges_verifying_enter_tenant(self.0.raw()) };
    }

    fn range(&self) -> Span {
        let mut spans: Vec<Span> = collected(|spans| unsafe {
            crustacean_blob_ranges_verifying_range(self.0.raw(), spans)
        });
        spans.remove(0)
    }

    fn load(&self, begin: &Bytes) -> Operation<()> {
        finished(unsafe {
            crustacean_blob_ranges_verifying_load(self.0.raw(), begin.as_ref().into())
        })
    }

    fn granules(&self) -> Vec<Span> {
        let spans: Vec<Span> = collected(|spans| unsafe {
            crustacean_blob_ranges_verifying_granules(self.0.raw(), spans)
        });
        spans
    }

    fn check(&self, span: &Span, version: Option<Version>) {
        unsafe {
            crustacean_blob_ranges_verifying_check(self.0.raw(), span.into(), version.into())
        };
    }

    fn checked(&self) -> Operation<i64> {
        started(unsafe { crustacean_blob_ranges_verifying_checked(self.0.raw()) })
            .map_ok(|number| number as i64)
            .boxed_local()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_verifying_recover(self.0.raw(), fault.into()) })
    }

    fn settle(&self, version: Version) {
        unsafe { crustacean_blob_ranges_verifying_settle(self.0.raw(), version.0) };
    }
}

#[derive(Clone)]
struct FlowChecking(Seat);

impl Hosted for FlowChecking {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Checking for FlowChecking {
    fn read_version(&self) -> Operation<i64> {
        started(unsafe { crustacean_blob_ranges_checking_read_version(self.0.raw()) })
            .map_ok(|number| number as i64)
            .boxed_local()
    }

    fn summarize(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_checking_summarize(self.0.raw(), version.0) })
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_checking_recover(self.0.raw(), fault.into()) })
    }

    fn settle(&self, version: Version) {
        unsafe { crustacean_blob_ranges_checking_settle(self.0.raw(), version.0) };
    }
}

#[derive(Clone)]
struct FlowCensus(Seat);

impl Hosted for FlowCensus {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Census for FlowCensus {
    fn tenant_ready(&self) -> Option<Operation<()>> {
        let operation = unsafe { crustacean_blob_ranges_census_tenant_ready(self.0.raw()) };
        (!operation.is_null()).then(|| finished(operation))
    }

    fn enter_tenant(&self) {
        unsafe { crustacean_blob_ranges_census_enter_tenant(self.0.raw()) };
    }

    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_census_read(self.0.raw()) })
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_census_recover(self.0.raw(), fault.into()) })
    }

    fn publish(&self) {
        unsafe { crustacean_blob_ranges_census_publish(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowRestoring(Seat);

impl Hosted for FlowRestoring {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Restoring for FlowRestoring {
    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_restoring_read(self.0.raw()) })
    }

    fn progress(&self) -> Result<Progress, Fault> {
        unsafe { crustacean_blob_ranges_restoring_progress(self.0.raw()) }
            .result()
            .map(|busy| flagged(busy as i32, Progress::Busy, Progress::Idle))
    }

    fn write(&self) {
        unsafe { crustacean_blob_ranges_restoring_write(self.0.raw()) };
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_restoring_commit(self.0.raw()) })
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_restoring_recover(self.0.raw(), fault.into()) })
    }

    fn settle(&self, verdict: Verdict) {
        unsafe {
            crustacean_blob_ranges_restoring_settle(
                self.0.raw(),
                i32::from(verdict == Verdict::Done),
            )
        };
    }
}

#[derive(Clone)]
struct FlowMarking(Seat);

impl Hosted for FlowMarking {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Marking for FlowMarking {
    fn tenant_ready(&self) -> Option<Operation<()>> {
        let operation = unsafe { crustacean_blob_ranges_marking_tenant_ready(self.0.raw()) };
        (!operation.is_null()).then(|| finished(operation))
    }

    fn enter_tenant(&self) {
        unsafe { crustacean_blob_ranges_marking_enter_tenant(self.0.raw()) };
    }

    fn range(&self) -> Span {
        let mut spans: Vec<Span> =
            collected(|spans| unsafe { crustacean_blob_ranges_marking_range(self.0.raw(), spans) });
        spans.remove(0)
    }

    fn find_begin(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_marking_find_begin(self.0.raw()) })
    }

    fn find_end(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_marking_find_end(self.0.raw()) })
    }

    fn found(&self) -> Option<Span> {
        let mut spans: Vec<Span> =
            collected(|spans| unsafe { crustacean_blob_ranges_marking_found(self.0.raw(), spans) });
        spans.pop()
    }

    fn write(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_marking_write(self.0.raw()) })
    }

    fn write_log(&self) {
        unsafe { crustacean_blob_ranges_marking_write_log(self.0.raw()) };
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_marking_commit(self.0.raw()) })
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_marking_recover(self.0.raw(), fault.into()) })
    }

    fn settle(&self, verdict: Verdict) {
        unsafe {
            crustacean_blob_ranges_marking_settle(self.0.raw(), i32::from(verdict == Verdict::Done))
        };
    }
}

#[derive(Clone)]
struct FlowFlushing(Seat);

impl Hosted for FlowFlushing {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Flushing for FlowFlushing {
    fn tenant_ready(&self) -> Option<Operation<()>> {
        let operation = unsafe { crustacean_blob_ranges_flushing_tenant_ready(self.0.raw()) };
        (!operation.is_null()).then(|| finished(operation))
    }

    fn enter_tenant(&self) {
        unsafe { crustacean_blob_ranges_flushing_enter_tenant(self.0.raw()) };
    }

    fn read_version(&self) -> Option<Operation<()>> {
        let operation = unsafe { crustacean_blob_ranges_flushing_read_version(self.0.raw()) };
        (!operation.is_null()).then(|| finished(operation))
    }

    fn flush(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_ranges_flushing_flush(self.0.raw()) })
    }

    fn settle(&self, verdict: Verdict) {
        unsafe {
            crustacean_blob_ranges_flushing_settle(
                self.0.raw(),
                i32::from(verdict == Verdict::Done),
            )
        };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_blob_ranges_listing_run(
    desk: *mut RawDesk,
    limit: usize,
    completion: RawCompletion,
) -> u64 {
    completion.run(list(
        FlowListing(Seat::taken(desk, crustacean_blob_ranges_listing_drop)),
        limit,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_blob_ranges_purge_run(
    desk: *mut RawDesk,
    wanted: i64,
    completion: RawCompletion,
) -> u64 {
    completion.run(purge(
        FlowPurge(Seat::taken(desk, crustacean_blob_ranges_purge_drop)),
        Version(wanted),
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_blob_ranges_outlasting_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(outlast(FlowOutlasting(Seat::taken(
        desk,
        crustacean_blob_ranges_outlasting_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_blob_ranges_verifying_run(
    desk: *mut RawDesk,
    wanted: PerhapsVersion,
    batch: usize,
    completion: RawCompletion,
) -> u64 {
    completion.run(verify(
        FlowVerifying(Seat::taken(desk, crustacean_blob_ranges_verifying_drop)),
        wanted.into(),
        batch,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_blob_ranges_checking_run(
    desk: *mut RawDesk,
    wanted: PerhapsVersion,
    completion: RawCompletion,
) -> u64 {
    completion.run(check(
        FlowChecking(Seat::taken(desk, crustacean_blob_ranges_checking_drop)),
        wanted.into(),
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_blob_ranges_census_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(take_census(FlowCensus(Seat::taken(
        desk,
        crustacean_blob_ranges_census_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_blob_ranges_restoring_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(restore(FlowRestoring(Seat::taken(
        desk,
        crustacean_blob_ranges_restoring_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_blob_ranges_marking_run(
    desk: *mut RawDesk,
    is_active: i32,
    completion: RawCompletion,
) -> u64 {
    completion.run(mark(
        FlowMarking(Seat::taken(desk, crustacean_blob_ranges_marking_drop)),
        flagged(is_active, Wish::Mark, Wish::Clear),
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_blob_ranges_flushing_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(flush(FlowFlushing(Seat::taken(
        desk,
        crustacean_blob_ranges_flushing_drop,
    ))))
}
