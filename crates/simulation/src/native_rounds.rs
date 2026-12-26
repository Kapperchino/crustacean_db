use crustacean_exported::exported;
use crustacean_native_client::{
    rounds::{
        Gauge, Generation, Lookout, Rounds as Patrol, Saturation, Spell, look_out, measure, patrol,
    },
    transacting::{
        Charting, Costing, Effort, Retried, Vigil, chart, estimate, keep_vigil, persevere,
    },
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};

use crate::{
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
};

unsafe extern "C-unwind" {
    fn crustacean_rounds_patrol_drop(desk: *mut RawDesk);
    fn crustacean_rounds_patrol_log(desk: *mut RawDesk, elapsed: f64);
    fn crustacean_rounds_gauge_drop(desk: *mut RawDesk);
    fn crustacean_rounds_gauge_spell(desk: *mut RawDesk) -> Spell;
    fn crustacean_rounds_gauge_settle(desk: *mut RawDesk, busyness: f64);
    fn crustacean_rounds_lookout_drop(desk: *mut RawDesk);
    fn crustacean_rounds_lookout_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_rounds_lookout_failed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_rounds_lookout_generation(desk: *mut RawDesk) -> Generation;
    fn crustacean_rounds_lookout_doubt(desk: *mut RawDesk) -> f64;
    fn crustacean_rounds_lookout_probe(desk: *mut RawDesk);
    fn crustacean_rounds_lookout_adopt(desk: *mut RawDesk);
    fn crustacean_rounds_retried_drop(desk: *mut RawDesk);
    fn crustacean_rounds_retried_begin(desk: *mut RawDesk);
    fn crustacean_rounds_retried_prepare(desk: *mut RawDesk) -> Outcome;
    fn crustacean_rounds_retried_read(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_rounds_retried_commit(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_rounds_retried_conclude(desk: *mut RawDesk) -> Outcome;
    fn crustacean_rounds_retried_complain(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_rounds_retried_recover(desk: *mut RawDesk, fault: Outcome) -> *mut RawOperation;
    fn crustacean_rounds_vigil_drop(desk: *mut RawDesk);
    fn crustacean_rounds_vigil_overwritten(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_rounds_vigil_armed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_rounds_vigil_tenant(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_rounds_vigil_fired(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_rounds_vigil_cluster_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_rounds_vigil_restart(desk: *mut RawDesk);
    fn crustacean_rounds_vigil_let_go(desk: *mut RawDesk);
    fn crustacean_rounds_costing_drop(desk: *mut RawDesk);
    fn crustacean_rounds_costing_mutations(desk: *mut RawDesk) -> u64;
    fn crustacean_rounds_costing_effort(desk: *mut RawDesk, place: usize) -> Effort;
    fn crustacean_rounds_costing_count_write(desk: *mut RawDesk, place: usize);
    fn crustacean_rounds_costing_begin_clear(desk: *mut RawDesk, place: usize);
    fn crustacean_rounds_costing_tenant(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_rounds_costing_weigh(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_rounds_costing_count_bytes(desk: *mut RawDesk, place: usize);
    fn crustacean_rounds_costing_locate(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_rounds_costing_count_shards(desk: *mut RawDesk, place: usize);
    fn crustacean_rounds_costing_conclude(desk: *mut RawDesk);
    fn crustacean_rounds_charting_drop(desk: *mut RawDesk);
    fn crustacean_rounds_charting_begin(desk: *mut RawDesk) -> Outcome;
    fn crustacean_rounds_charting_ask_tags(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_rounds_charting_ranges(desk: *mut RawDesk) -> Outcome;
    fn crustacean_rounds_charting_ask_shards(desk: *mut RawDesk, place: usize)
    -> *mut RawOperation;
    fn crustacean_rounds_charting_note_shards(desk: *mut RawDesk) -> Outcome;
    fn crustacean_rounds_charting_conclude(desk: *mut RawDesk) -> Outcome;
}

#[derive(Clone)]
struct FlowPatrol(Seat);

impl Hosted for FlowPatrol {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Patrol for FlowPatrol {
    fn log(&self, elapsed: f64) {
        unsafe { crustacean_rounds_patrol_log(self.0.raw(), elapsed) };
    }
}

#[derive(Clone)]
struct FlowGauge(Seat);

impl Hosted for FlowGauge {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Gauge for FlowGauge {
    fn spell(&self) -> Spell {
        unsafe { crustacean_rounds_gauge_spell(self.0.raw()) }
    }

    fn settle(&self, busyness: f64) {
        unsafe { crustacean_rounds_gauge_settle(self.0.raw(), busyness) };
    }
}

#[derive(Clone)]
struct FlowLookout(Seat);

impl Hosted for FlowLookout {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Lookout for FlowLookout {
    fn changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_rounds_lookout_changed(self.0.raw()) })
    }

    fn failed(&self) -> Operation<()> {
        finished(unsafe { crustacean_rounds_lookout_failed(self.0.raw()) })
    }

    fn generation(&self) -> Generation {
        unsafe { crustacean_rounds_lookout_generation(self.0.raw()) }
    }

    fn doubt(&self) -> f64 {
        unsafe { crustacean_rounds_lookout_doubt(self.0.raw()) }
    }

    fn probe(&self) {
        unsafe { crustacean_rounds_lookout_probe(self.0.raw()) };
    }

    fn adopt(&self) {
        unsafe { crustacean_rounds_lookout_adopt(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowRetried(Seat);

impl Hosted for FlowRetried {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Retried for FlowRetried {
    fn begin(&self) {
        unsafe { crustacean_rounds_retried_begin(self.0.raw()) };
    }

    fn prepare(&self) -> Result<(), Fault> {
        unsafe { crustacean_rounds_retried_prepare(self.0.raw()) }.finished()
    }

    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_rounds_retried_read(self.0.raw()) })
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_rounds_retried_commit(self.0.raw()) })
    }

    fn conclude(&self) -> Result<(), Fault> {
        unsafe { crustacean_rounds_retried_conclude(self.0.raw()) }.finished()
    }

    fn complain(&self, fault: Fault) {
        unsafe { crustacean_rounds_retried_complain(self.0.raw(), fault.into()) };
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_rounds_retried_recover(self.0.raw(), fault.into()) })
    }
}

#[derive(Clone)]
struct FlowVigil(Seat);

impl Hosted for FlowVigil {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Vigil for FlowVigil {
    fn overwritten(&self) -> Operation<()> {
        finished(unsafe { crustacean_rounds_vigil_overwritten(self.0.raw()) })
    }

    fn armed(&self) -> Operation<()> {
        finished(unsafe { crustacean_rounds_vigil_armed(self.0.raw()) })
    }

    fn tenant(&self) -> Operation<()> {
        finished(unsafe { crustacean_rounds_vigil_tenant(self.0.raw()) })
    }

    fn fired(&self) -> Operation<()> {
        finished(unsafe { crustacean_rounds_vigil_fired(self.0.raw()) })
    }

    fn cluster_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_rounds_vigil_cluster_changed(self.0.raw()) })
    }

    fn restart(&self) {
        unsafe { crustacean_rounds_vigil_restart(self.0.raw()) };
    }

    fn let_go(&self) {
        unsafe { crustacean_rounds_vigil_let_go(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowCosting(Seat);

impl Hosted for FlowCosting {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Costing for FlowCosting {
    fn mutations(&self) -> usize {
        let tally = unsafe { crustacean_rounds_costing_mutations(self.0.raw()) };
        tally as usize
    }

    fn effort(&self, place: usize) -> Effort {
        unsafe { crustacean_rounds_costing_effort(self.0.raw(), place) }
    }

    fn count_write(&self, place: usize) {
        unsafe { crustacean_rounds_costing_count_write(self.0.raw(), place) };
    }

    fn begin_clear(&self, place: usize) {
        unsafe { crustacean_rounds_costing_begin_clear(self.0.raw(), place) };
    }

    fn tenant(&self) -> Operation<()> {
        finished(unsafe { crustacean_rounds_costing_tenant(self.0.raw()) })
    }

    fn weigh(&self) -> Operation<()> {
        finished(unsafe { crustacean_rounds_costing_weigh(self.0.raw()) })
    }

    fn count_bytes(&self, place: usize) {
        unsafe { crustacean_rounds_costing_count_bytes(self.0.raw(), place) };
    }

    fn locate(&self) -> Operation<()> {
        finished(unsafe { crustacean_rounds_costing_locate(self.0.raw()) })
    }

    fn count_shards(&self, place: usize) {
        unsafe { crustacean_rounds_costing_count_shards(self.0.raw(), place) };
    }

    fn conclude(&self) {
        unsafe { crustacean_rounds_costing_conclude(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowCharting(Seat);

impl Hosted for FlowCharting {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Charting for FlowCharting {
    fn begin(&self) -> Result<(), Fault> {
        unsafe { crustacean_rounds_charting_begin(self.0.raw()) }.finished()
    }

    fn ask_tags(&self) -> Operation<()> {
        finished(unsafe { crustacean_rounds_charting_ask_tags(self.0.raw()) })
    }

    fn ranges(&self) -> Result<usize, Fault> {
        unsafe { crustacean_rounds_charting_ranges(self.0.raw()) }
            .result()
            .map(|places| places as usize)
    }

    fn ask_shards(&self, place: usize) -> Operation<()> {
        finished(unsafe { crustacean_rounds_charting_ask_shards(self.0.raw(), place) })
    }

    fn note_shards(&self) -> Result<(), Fault> {
        unsafe { crustacean_rounds_charting_note_shards(self.0.raw()) }.finished()
    }

    fn conclude(&self) -> Result<(), Fault> {
        unsafe { crustacean_rounds_charting_conclude(self.0.raw()) }.finished()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rounds_patrol_run(
    desk: *mut RawDesk,
    interval: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(patrol(
        FlowPatrol(Seat::taken(desk, crustacean_rounds_patrol_drop)),
        interval,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rounds_gauge_run(
    desk: *mut RawDesk,
    interval: f64,
    start: f64,
    full: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(measure(
        FlowGauge(Seat::taken(desk, crustacean_rounds_gauge_drop)),
        interval,
        Saturation { start, full },
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rounds_lookout_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(look_out(FlowLookout(Seat::taken(
        desk,
        crustacean_rounds_lookout_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rounds_retried_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(persevere(FlowRetried(Seat::taken(
        desk,
        crustacean_rounds_retried_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rounds_vigil_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(keep_vigil(FlowVigil(Seat::taken(
        desk,
        crustacean_rounds_vigil_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rounds_costing_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(estimate(FlowCosting(Seat::taken(
        desk,
        crustacean_rounds_costing_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rounds_charting_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(chart(FlowCharting(Seat::taken(
        desk,
        crustacean_rounds_charting_drop,
    ))))
}
