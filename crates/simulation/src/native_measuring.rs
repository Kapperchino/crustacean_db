use crustacean_exported::exported;
use crustacean_native_client::measuring::{
    Bound, Errand, Measure, Remainder, Rests, Review, Splitting, Spreading, Totals, Tracking,
    measure, run, split, spread, total, track, visit,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};

use crate::{
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::flagged,
};

unsafe extern "C-unwind" {
    fn crustacean_metrics_measure_drop(desk: *mut RawDesk);
    fn crustacean_metrics_measure_ask(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_metrics_measure_forget(desk: *mut RawDesk);
    fn crustacean_metrics_measure_complain(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_metrics_measure_start_over(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_metrics_errand_drop(desk: *mut RawDesk);
    fn crustacean_metrics_errand_start(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_metrics_errand_tenant(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_metrics_errand_locate(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_metrics_errand_review(desk: *mut RawDesk) -> Review;
    fn crustacean_metrics_errand_ask(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_metrics_errand_lament(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_metrics_errand_complain(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_metrics_errand_forget(desk: *mut RawDesk);
    fn crustacean_metrics_totals_drop(desk: *mut RawDesk);
    fn crustacean_metrics_totals_ask_all(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_metrics_totals_gather(desk: *mut RawDesk) -> Bound;
    fn crustacean_metrics_totals_track(desk: *mut RawDesk);
    fn crustacean_metrics_totals_hear(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_metrics_totals_add(desk: *mut RawDesk) -> Bound;
    fn crustacean_metrics_tracking_drop(desk: *mut RawDesk);
    fn crustacean_metrics_tracking_ask(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_metrics_tracking_tell(desk: *mut RawDesk);
    fn crustacean_metrics_tracking_fail(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_metrics_splitting_drop(desk: *mut RawDesk);
    fn crustacean_metrics_splitting_places(desk: *mut RawDesk) -> usize;
    fn crustacean_metrics_splitting_enter(desk: *mut RawDesk, place: usize);
    fn crustacean_metrics_splitting_ask(desk: *mut RawDesk, place: usize) -> *mut RawOperation;
    fn crustacean_metrics_splitting_take(desk: *mut RawDesk) -> Outcome;
    fn crustacean_metrics_splitting_finish(desk: *mut RawDesk);
    fn crustacean_metrics_splitting_complain(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_metrics_spreading_drop(desk: *mut RawDesk);
    fn crustacean_metrics_spreading_announce(desk: *mut RawDesk);
    fn crustacean_metrics_spreading_locate(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_metrics_spreading_begin(desk: *mut RawDesk) -> usize;
    fn crustacean_metrics_spreading_ask(desk: *mut RawDesk, place: usize) -> *mut RawOperation;
    fn crustacean_metrics_spreading_take(desk: *mut RawDesk) -> Outcome;
    fn crustacean_metrics_spreading_publish(desk: *mut RawDesk) -> i32;
    fn crustacean_metrics_spreading_fail(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_metrics_spreading_forget(desk: *mut RawDesk);
}

#[derive(Clone)]
struct FlowMeasure(Seat);

impl Hosted for FlowMeasure {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Measure for FlowMeasure {
    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_metrics_measure_ask(self.0.raw()) })
    }

    fn forget(&self) {
        unsafe { crustacean_metrics_measure_forget(self.0.raw()) };
    }

    fn complain(&self, fault: Fault) {
        unsafe { crustacean_metrics_measure_complain(self.0.raw(), fault.into()) };
    }

    fn start_over(&self) -> Operation<()> {
        finished(unsafe { crustacean_metrics_measure_start_over(self.0.raw()) })
    }
}

#[derive(Clone)]
struct FlowErrand(Seat);

impl Hosted for FlowErrand {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Errand for FlowErrand {
    fn start(&self) -> Option<Operation<()>> {
        let operation = unsafe { crustacean_metrics_errand_start(self.0.raw()) };
        (!operation.is_null()).then(|| finished(operation))
    }

    fn tenant(&self) -> Option<Operation<()>> {
        let operation = unsafe { crustacean_metrics_errand_tenant(self.0.raw()) };
        (!operation.is_null()).then(|| finished(operation))
    }

    fn locate(&self) -> Operation<()> {
        finished(unsafe { crustacean_metrics_errand_locate(self.0.raw()) })
    }

    fn review(&self) -> Review {
        unsafe { crustacean_metrics_errand_review(self.0.raw()) }
    }

    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_metrics_errand_ask(self.0.raw()) })
    }

    fn lament(&self, fault: Fault) {
        unsafe { crustacean_metrics_errand_lament(self.0.raw(), fault.into()) };
    }

    fn complain(&self, fault: Fault) {
        unsafe { crustacean_metrics_errand_complain(self.0.raw(), fault.into()) };
    }

    fn forget(&self) {
        unsafe { crustacean_metrics_errand_forget(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowTotals(Seat);

impl Hosted for FlowTotals {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Totals for FlowTotals {
    fn ask_all(&self) -> Operation<()> {
        finished(unsafe { crustacean_metrics_totals_ask_all(self.0.raw()) })
    }

    fn gather(&self) -> Bound {
        unsafe { crustacean_metrics_totals_gather(self.0.raw()) }
    }

    fn track(&self) {
        unsafe { crustacean_metrics_totals_track(self.0.raw()) };
    }

    fn hear(&self) -> Operation<()> {
        finished(unsafe { crustacean_metrics_totals_hear(self.0.raw()) })
    }

    fn add(&self) -> Bound {
        unsafe { crustacean_metrics_totals_add(self.0.raw()) }
    }
}

#[derive(Clone)]
struct FlowTracking(Seat);

impl Hosted for FlowTracking {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Tracking for FlowTracking {
    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_metrics_tracking_ask(self.0.raw()) })
    }

    fn tell(&self) {
        unsafe { crustacean_metrics_tracking_tell(self.0.raw()) };
    }

    fn fail(&self, fault: Fault) {
        unsafe { crustacean_metrics_tracking_fail(self.0.raw(), fault.into()) };
    }
}

#[derive(Clone)]
struct FlowSplitting(Seat);

impl Hosted for FlowSplitting {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Splitting for FlowSplitting {
    fn places(&self) -> usize {
        unsafe { crustacean_metrics_splitting_places(self.0.raw()) }
    }

    fn enter(&self, place: usize) {
        unsafe { crustacean_metrics_splitting_enter(self.0.raw(), place) };
    }

    fn ask(&self, place: usize) -> Operation<()> {
        finished(unsafe { crustacean_metrics_splitting_ask(self.0.raw(), place) })
    }

    fn take(&self) -> Result<Remainder, Fault> {
        unsafe { crustacean_metrics_splitting_take(self.0.raw()) }
            .result()
            .map(|some| flagged(some as i32, Remainder::Some, Remainder::Nothing))
    }

    fn finish(&self) {
        unsafe { crustacean_metrics_splitting_finish(self.0.raw()) };
    }

    fn complain(&self, fault: Fault) {
        unsafe { crustacean_metrics_splitting_complain(self.0.raw(), fault.into()) };
    }
}

#[derive(Clone)]
struct FlowSpreading(Seat);

impl Hosted for FlowSpreading {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Spreading for FlowSpreading {
    fn announce(&self) {
        unsafe { crustacean_metrics_spreading_announce(self.0.raw()) };
    }

    fn locate(&self) -> Operation<()> {
        finished(unsafe { crustacean_metrics_spreading_locate(self.0.raw()) })
    }

    fn begin(&self) -> usize {
        unsafe { crustacean_metrics_spreading_begin(self.0.raw()) }
    }

    fn ask(&self, place: usize) -> Operation<()> {
        finished(unsafe { crustacean_metrics_spreading_ask(self.0.raw(), place) })
    }

    fn take(&self) -> Result<(), Fault> {
        unsafe { crustacean_metrics_spreading_take(self.0.raw()) }.finished()
    }

    fn publish(&self) -> Remainder {
        flagged(
            unsafe { crustacean_metrics_spreading_publish(self.0.raw()) },
            Remainder::Some,
            Remainder::Nothing,
        )
    }

    fn fail(&self, fault: Fault) {
        unsafe { crustacean_metrics_spreading_fail(self.0.raw(), fault.into()) };
    }

    fn forget(&self) {
        unsafe { crustacean_metrics_spreading_forget(self.0.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_metrics_measure_run(
    desk: *mut RawDesk,
    moved: f64,
    early: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(measure(
        FlowMeasure(Seat::taken(desk, crustacean_metrics_measure_drop)),
        moved,
        early,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_metrics_errand_run(
    desk: *mut RawDesk,
    crowded: f64,
    moved: f64,
    early: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(run(
        FlowErrand(Seat::taken(desk, crustacean_metrics_errand_drop)),
        Rests {
            crowded,
            moved,
            early: (early >= 0.0).then_some(early),
        },
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_metrics_totals_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(total(FlowTotals(Seat::taken(
        desk,
        crustacean_metrics_totals_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_metrics_tracking_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(track(FlowTracking(Seat::taken(
        desk,
        crustacean_metrics_tracking_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_metrics_splitting_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(split(FlowSplitting(Seat::taken(
        desk,
        crustacean_metrics_splitting_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_metrics_spreading_run(
    desk: *mut RawDesk,
    moved: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(spread(
        FlowSpreading(Seat::taken(desk, crustacean_metrics_spreading_drop)),
        moved,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_metrics_errand_visit(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(visit(FlowErrand(Seat::taken(
        desk,
        crustacean_metrics_errand_drop,
    ))))
}
