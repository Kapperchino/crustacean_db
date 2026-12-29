use crustacean_native_coordinator::knobs::Broadcasts;
use crustacean_native_network::service::Asked;
use crustacean_runtime::{
    event::{Event, Severity},
    host::Host,
    priority::Priority,
};
use crustacean_wire::interface::configuration::{
    BroadcastInterface, KnobChangesReply, KnobChangesRequest, KnobSnapshotReply,
    KnobSnapshotRequest,
};

use crate::{doors::Doors, household::Household};

fn note(household: &Household, count: usize) {
    if count > 0 {
        let ignored = Event::new(Severity::Alarm, c"DynamicKnobsIgnored")
            .unnamed()
            .detail(c"Count", count);
        household.host().report(ignored);
    }
}

pub fn listen(doors: &Doors, broadcasts: &Broadcasts) -> BroadcastInterface {
    let (snapshots, changes) = (doors.0.clone(), doors.0.clone());
    BroadcastInterface {
        snapshot: doors.attend(
            Priority::DEFAULT_ENDPOINT,
            move |asked: Asked<KnobSnapshotRequest>| {
                note(&snapshots, asked.request.snapshot.len());
                asked.caller.answer(Ok(KnobSnapshotReply {}));
            },
        ),
        changes: doors.attend(
            Priority::DEFAULT_ENDPOINT,
            move |asked: Asked<KnobChangesRequest>| {
                note(&changes, asked.request.changes.len());
                asked.caller.answer(Ok(KnobChangesReply {}));
            },
        ),
        ..broadcasts.interface.clone()
    }
}
