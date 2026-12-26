use crustacean_exported::exported;
use crustacean_native_client::monitoring::{
    Election, Electorate, Follower, Nomination, Registrant, Reply, Staleness, follow_leader,
    register, watch_election,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::TryFutureExt;

use crate::{
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
};

unsafe extern "C-unwind" {
    fn crustacean_electorate_drop(desk: *mut RawDesk);
    fn crustacean_electorate_coordinators(desk: *mut RawDesk) -> usize;
    fn crustacean_electorate_ask(desk: *mut RawDesk, coordinator: usize) -> *mut RawOperation;
    fn crustacean_electorate_adopt(desk: *mut RawDesk, coordinator: usize) -> Nomination;
    fn crustacean_electorate_companion(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_electorate_judge(desk: *mut RawDesk, election: *mut Election) -> Outcome;
    fn crustacean_electorate_keep_connection(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_electorate_proclaim(desk: *mut RawDesk);

    fn crustacean_follower_drop(desk: *mut RawDesk);
    fn crustacean_follower_is_led(desk: *mut RawDesk) -> i32;
    fn crustacean_follower_leader_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_follower_renew_request(desk: *mut RawDesk);
    fn crustacean_follower_reuse_request(desk: *mut RawDesk);
    fn crustacean_follower_ask(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_follower_adopt(desk: *mut RawDesk);

    fn crustacean_registrant_drop(desk: *mut RawDesk);
    fn crustacean_registrant_coordinators(desk: *mut RawDesk) -> usize;
    fn crustacean_registrant_prepare(desk: *mut RawDesk, coordinator: usize);
    fn crustacean_registrant_compare_file(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_registrant_stored_coordinators(desk: *mut RawDesk) -> usize;
    fn crustacean_registrant_adopt_file(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_registrant_report_stale_file(desk: *mut RawDesk, staleness: Staleness);
    fn crustacean_registrant_ask(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_registrant_hear(desk: *mut RawDesk, reply: *mut Reply) -> Outcome;
    fn crustacean_registrant_keep_connection(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_registrant_proclaim(desk: *mut RawDesk);
}

fn perhaps(operation: *mut RawOperation) -> Option<Operation<()>> {
    (!operation.is_null()).then(|| finished(operation))
}

#[derive(Clone)]
struct FlowElectorate(Seat);

impl Hosted for FlowElectorate {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Electorate for FlowElectorate {
    fn coordinators(&self) -> usize {
        unsafe { crustacean_electorate_coordinators(self.0.raw()) }
    }

    fn ask(&self, coordinator: usize) -> Operation<()> {
        finished(unsafe { crustacean_electorate_ask(self.0.raw(), coordinator) })
    }

    fn adopt(&self, coordinator: usize) -> Nomination {
        unsafe { crustacean_electorate_adopt(self.0.raw(), coordinator) }
    }

    fn companion(&self) -> Option<Operation<()>> {
        perhaps(unsafe { crustacean_electorate_companion(self.0.raw()) })
    }

    fn judge(&self) -> Result<Election, Fault> {
        let mut election = Election::Undecided;
        unsafe { crustacean_electorate_judge(self.0.raw(), &raw mut election) }
            .finished()
            .map(|()| election)
    }

    fn keep_connection(&self) -> Option<Operation<()>> {
        perhaps(unsafe { crustacean_electorate_keep_connection(self.0.raw()) })
    }

    fn proclaim(&self) {
        unsafe { crustacean_electorate_proclaim(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowFollower(Seat);

impl Hosted for FlowFollower {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Follower for FlowFollower {
    fn is_led(&self) -> bool {
        unsafe { crustacean_follower_is_led(self.0.raw()) != 0 }
    }

    fn leader_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_follower_leader_changed(self.0.raw()) })
    }

    fn renew_request(&self) {
        unsafe { crustacean_follower_renew_request(self.0.raw()) };
    }

    fn reuse_request(&self) {
        unsafe { crustacean_follower_reuse_request(self.0.raw()) };
    }

    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_follower_ask(self.0.raw()) })
    }

    fn adopt(&self) {
        unsafe { crustacean_follower_adopt(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowRegistrant(Seat);

impl Hosted for FlowRegistrant {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Registrant for FlowRegistrant {
    fn coordinators(&self) -> usize {
        unsafe { crustacean_registrant_coordinators(self.0.raw()) }
    }

    fn prepare(&self, coordinator: usize) {
        unsafe { crustacean_registrant_prepare(self.0.raw(), coordinator) };
    }

    fn compare_file(&self) -> Option<Operation<bool>> {
        let comparing = unsafe { crustacean_registrant_compare_file(self.0.raw()) };
        (!comparing.is_null()).then(|| -> Operation<bool> {
            Box::pin(started(comparing).map_ok(|is_current| is_current != 0))
        })
    }

    fn stored_coordinators(&self) -> usize {
        unsafe { crustacean_registrant_stored_coordinators(self.0.raw()) }
    }

    fn adopt_file(&self) -> Operation<()> {
        finished(unsafe { crustacean_registrant_adopt_file(self.0.raw()) })
    }

    fn report_stale_file(&self, staleness: Staleness) {
        unsafe { crustacean_registrant_report_stale_file(self.0.raw(), staleness) };
    }

    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_registrant_ask(self.0.raw()) })
    }

    fn hear(&self) -> Result<Reply, Fault> {
        let mut reply = Reply::Failed;
        unsafe { crustacean_registrant_hear(self.0.raw(), &raw mut reply) }
            .finished()
            .map(|()| reply)
    }

    fn keep_connection(&self) -> Option<Operation<()>> {
        perhaps(unsafe { crustacean_registrant_keep_connection(self.0.raw()) })
    }

    fn proclaim(&self) {
        unsafe { crustacean_registrant_proclaim(self.0.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_electorate_watch(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    let electorate = FlowElectorate(Seat::taken(desk, crustacean_electorate_drop));
    completion.run(watch_election(electorate))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_follower_follow(
    desk: *mut RawDesk,
    longest_age: f64,
    completion: RawCompletion,
) -> u64 {
    let follower = FlowFollower(Seat::taken(desk, crustacean_follower_drop));
    completion.run(follow_leader(follower, longest_age).map_ok(|_| ()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_registrant_register(
    desk: *mut RawDesk,
    reconnection_delay: f64,
    completion: RawCompletion,
) -> u64 {
    let registrant = FlowRegistrant(Seat::taken(desk, crustacean_registrant_drop));
    completion.run(register(registrant, reconnection_delay))
}
