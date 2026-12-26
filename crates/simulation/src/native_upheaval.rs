use crustacean_exported::exported;
use crustacean_native_client::{
    checkpoints::{Rests, Shard, Sweep, inspect, sweep},
    upheaval::{Exclusion, Knock, Reboot, Verdict, Worker, knock, reboot, weigh_exclusion},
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
    fn crustacean_upheaval_shard_drop(desk: *mut RawDesk);
    fn crustacean_upheaval_shard_ask_all(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upheaval_shard_replicas(desk: *mut RawDesk) -> u64;
    fn crustacean_upheaval_shard_outcome(desk: *mut RawDesk, place: usize) -> Outcome;
    fn crustacean_upheaval_shard_complain(desk: *mut RawDesk, place: usize, fault: Outcome);
    fn crustacean_upheaval_shard_settle(desk: *mut RawDesk, place: usize);
    fn crustacean_upheaval_sweep_drop(desk: *mut RawDesk);
    fn crustacean_upheaval_sweep_begin(desk: *mut RawDesk);
    fn crustacean_upheaval_sweep_locate(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upheaval_sweep_ask_all(desk: *mut RawDesk);
    fn crustacean_upheaval_sweep_cluster_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upheaval_sweep_answered(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upheaval_sweep_forget(desk: *mut RawDesk);
    fn crustacean_upheaval_sweep_lament_silence(desk: *mut RawDesk);
    fn crustacean_upheaval_sweep_complain(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_upheaval_sweep_conclude(desk: *mut RawDesk);
    fn crustacean_upheaval_exclusion_drop(desk: *mut RawDesk);
    fn crustacean_upheaval_exclusion_ask_distributor(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upheaval_exclusion_ask_coordinators(desk: *mut RawDesk);
    fn crustacean_upheaval_exclusion_quorum(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upheaval_exclusion_lament_silence(desk: *mut RawDesk);
    fn crustacean_upheaval_exclusion_conclude(desk: *mut RawDesk);
    fn crustacean_upheaval_knock_drop(desk: *mut RawDesk);
    fn crustacean_upheaval_knock_take_turn(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upheaval_knock_hold_turn(desk: *mut RawDesk);
    fn crustacean_upheaval_knock_ask(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upheaval_knock_settle(desk: *mut RawDesk, is_granted: i32);
    fn crustacean_upheaval_reboot_drop(desk: *mut RawDesk);
    fn crustacean_upheaval_reboot_list_workers(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upheaval_reboot_requested(desk: *mut RawDesk) -> u64;
    fn crustacean_upheaval_reboot_worker(desk: *mut RawDesk, place: usize) -> i32;
    fn crustacean_upheaval_reboot_knock(desk: *mut RawDesk, place: usize);
    fn crustacean_upheaval_reboot_all_heard(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upheaval_reboot_silent(desk: *mut RawDesk) -> u64;
    fn crustacean_upheaval_reboot_send(desk: *mut RawDesk, place: usize);
    fn crustacean_upheaval_reboot_settle(desk: *mut RawDesk, is_granted: i32);
}

#[derive(Clone)]
struct FlowShard(Seat);

impl Hosted for FlowShard {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Shard for FlowShard {
    fn ask_all(&self) -> Operation<()> {
        finished(unsafe { crustacean_upheaval_shard_ask_all(self.0.raw()) })
    }

    fn replicas(&self) -> usize {
        let tally = unsafe { crustacean_upheaval_shard_replicas(self.0.raw()) };
        tally as usize
    }

    fn outcome(&self, place: usize) -> Result<(), Fault> {
        unsafe { crustacean_upheaval_shard_outcome(self.0.raw(), place) }.finished()
    }

    fn complain(&self, place: usize, fault: Fault) {
        unsafe { crustacean_upheaval_shard_complain(self.0.raw(), place, fault.into()) };
    }

    fn settle(&self, place: usize) {
        unsafe { crustacean_upheaval_shard_settle(self.0.raw(), place) };
    }
}

#[derive(Clone)]
struct FlowSweep(Seat);

impl Hosted for FlowSweep {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Sweep for FlowSweep {
    fn begin(&self) {
        unsafe { crustacean_upheaval_sweep_begin(self.0.raw()) };
    }

    fn locate(&self) -> Operation<()> {
        finished(unsafe { crustacean_upheaval_sweep_locate(self.0.raw()) })
    }

    fn ask_all(&self) {
        unsafe { crustacean_upheaval_sweep_ask_all(self.0.raw()) };
    }

    fn cluster_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_upheaval_sweep_cluster_changed(self.0.raw()) })
    }

    fn answered(&self) -> Operation<()> {
        finished(unsafe { crustacean_upheaval_sweep_answered(self.0.raw()) })
    }

    fn forget(&self) {
        unsafe { crustacean_upheaval_sweep_forget(self.0.raw()) };
    }

    fn lament_silence(&self) {
        unsafe { crustacean_upheaval_sweep_lament_silence(self.0.raw()) };
    }

    fn complain(&self, fault: Fault) {
        unsafe { crustacean_upheaval_sweep_complain(self.0.raw(), fault.into()) };
    }

    fn conclude(&self) {
        unsafe { crustacean_upheaval_sweep_conclude(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowExclusion(Seat);

impl Hosted for FlowExclusion {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Exclusion for FlowExclusion {
    fn ask_distributor(&self) -> Operation<()> {
        finished(unsafe { crustacean_upheaval_exclusion_ask_distributor(self.0.raw()) })
    }

    fn ask_coordinators(&self) {
        unsafe { crustacean_upheaval_exclusion_ask_coordinators(self.0.raw()) };
    }

    fn quorum(&self) -> Operation<()> {
        finished(unsafe { crustacean_upheaval_exclusion_quorum(self.0.raw()) })
    }

    fn lament_silence(&self) {
        unsafe { crustacean_upheaval_exclusion_lament_silence(self.0.raw()) };
    }

    fn conclude(&self) {
        unsafe { crustacean_upheaval_exclusion_conclude(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowKnock(Seat);

impl Hosted for FlowKnock {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Knock for FlowKnock {
    fn take_turn(&self) -> Operation<()> {
        finished(unsafe { crustacean_upheaval_knock_take_turn(self.0.raw()) })
    }

    fn hold_turn(&self) {
        unsafe { crustacean_upheaval_knock_hold_turn(self.0.raw()) };
    }

    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_upheaval_knock_ask(self.0.raw()) })
    }

    fn settle(&self, verdict: Verdict) {
        unsafe {
            crustacean_upheaval_knock_settle(self.0.raw(), i32::from(verdict == Verdict::Granted))
        };
    }
}

#[derive(Clone)]
struct FlowReboot(Seat);

impl Hosted for FlowReboot {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Reboot for FlowReboot {
    fn list_workers(&self) -> Operation<()> {
        finished(unsafe { crustacean_upheaval_reboot_list_workers(self.0.raw()) })
    }

    fn requested(&self) -> usize {
        let tally = unsafe { crustacean_upheaval_reboot_requested(self.0.raw()) };
        tally as usize
    }

    fn worker(&self, place: usize) -> Worker {
        flagged(
            unsafe { crustacean_upheaval_reboot_worker(self.0.raw(), place) },
            Worker::Known,
            Worker::Unknown,
        )
    }

    fn knock(&self, place: usize) {
        unsafe { crustacean_upheaval_reboot_knock(self.0.raw(), place) };
    }

    fn all_heard(&self) -> Operation<()> {
        finished(unsafe { crustacean_upheaval_reboot_all_heard(self.0.raw()) })
    }

    fn silent(&self) -> usize {
        let tally = unsafe { crustacean_upheaval_reboot_silent(self.0.raw()) };
        tally as usize
    }

    fn send(&self, place: usize) {
        unsafe { crustacean_upheaval_reboot_send(self.0.raw(), place) };
    }

    fn settle(&self, verdict: Verdict) {
        unsafe {
            crustacean_upheaval_reboot_settle(self.0.raw(), i32::from(verdict == Verdict::Granted))
        };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_upheaval_shard_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(inspect(FlowShard(Seat::taken(
        desk,
        crustacean_upheaval_shard_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_upheaval_sweep_run(
    desk: *mut RawDesk,
    patience: f64,
    moved: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(sweep(
        FlowSweep(Seat::taken(desk, crustacean_upheaval_sweep_drop)),
        Rests { patience, moved },
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_upheaval_exclusion_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(weigh_exclusion(FlowExclusion(Seat::taken(
        desk,
        crustacean_upheaval_exclusion_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_upheaval_knock_run(
    desk: *mut RawDesk,
    patience: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(knock(
        FlowKnock(Seat::taken(desk, crustacean_upheaval_knock_drop)),
        patience,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_upheaval_reboot_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(reboot(FlowReboot(Seat::taken(
        desk,
        crustacean_upheaval_reboot_drop,
    ))))
}
