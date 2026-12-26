use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_native_client::{
    journey::Shard,
    submission::{
        CommitRecord, Decoy, Finding, Inquest, Moment, Repetition, Row, Rows, Sighting, Submitter,
        submit,
    },
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::TryFutureExt;

use crate::{
    correspondence::told,
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    management::Text,
    memory::{Collector, Items, collected, flagged},
};

unsafe extern "C-unwind" {
    fn crustacean_submitter_drop(desk: *mut RawDesk);
    fn crustacean_submitter_start(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_submitter_misfires(desk: *mut RawDesk, moment: Moment) -> i32;
    fn crustacean_submitter_estimate_cost(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_submitter_prepare(desk: *mut RawDesk) -> Outcome;
    fn crustacean_submitter_send(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_submitter_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_submitter_accept(desk: *mut RawDesk);
    fn crustacean_submitter_reject(desk: *mut RawDesk);
    fn crustacean_submitter_lament(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_submitter_repeats_harmlessly(desk: *mut RawDesk) -> i32;
    fn crustacean_submitter_idempotency_id(desk: *mut RawDesk, id: Collector<Items<u8>>);
    fn crustacean_submitter_snapshot(desk: *mut RawDesk) -> i64;
    fn crustacean_submitter_decoy(desk: *mut RawDesk) -> *mut RawDesk;
    fn crustacean_submitter_inquest(desk: *mut RawDesk) -> *mut RawDesk;
    fn crustacean_submitter_stamp(desk: *mut RawDesk, record: CommitRecord);

    fn crustacean_decoy_drop(desk: *mut RawDesk);
    fn crustacean_decoy_commit(desk: *mut RawDesk, retries: i32) -> *mut RawOperation;
    fn crustacean_decoy_lament(desk: *mut RawDesk, fault: Outcome, retries: i32);
    fn crustacean_decoy_recover(desk: *mut RawDesk, fault: Outcome) -> *mut RawOperation;

    fn crustacean_inquest_drop(desk: *mut RawDesk);
    fn crustacean_inquest_expired_version(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_inquest_read_version(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_inquest_sight(desk: *mut RawDesk, sighting: Sighting);
    fn crustacean_inquest_rows(
        desk: *mut RawDesk,
        begin: Items<u8>,
        end: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_inquest_conclude(desk: *mut RawDesk, finding: Finding, retries: i32);
    fn crustacean_inquest_lament(desk: *mut RawDesk, fault: Outcome, retries: i32);
    fn crustacean_inquest_recover(desk: *mut RawDesk, fault: Outcome) -> *mut RawOperation;
}

fn versioned(operation: *mut RawOperation) -> Operation<i64> {
    Box::pin(started(operation).map_ok(|version| version as i64))
}

#[derive(Clone)]
struct FlowDecoy(Seat);

impl Hosted for FlowDecoy {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Decoy for FlowDecoy {
    fn commit(&self, retries: i32) -> Operation<()> {
        finished(unsafe { crustacean_decoy_commit(self.0.raw(), retries) })
    }

    fn lament(&self, fault: Fault, retries: i32) {
        unsafe { crustacean_decoy_lament(self.0.raw(), fault.into(), retries) };
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_decoy_recover(self.0.raw(), fault.into()) })
    }
}

#[derive(Clone)]
struct FlowInquest(Seat);

impl Hosted for FlowInquest {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Inquest for FlowInquest {
    fn expired_version(&self) -> Operation<i64> {
        versioned(unsafe { crustacean_inquest_expired_version(self.0.raw()) })
    }

    fn read_version(&self) -> Operation<i64> {
        versioned(unsafe { crustacean_inquest_read_version(self.0.raw()) })
    }

    fn sight(&self, sighting: Sighting) {
        unsafe { crustacean_inquest_sight(self.0.raw(), sighting) };
    }

    fn rows(&self, Shard { begin, end }: &Shard) -> Operation<Rows> {
        let (begin, end) = (begin[..].into(), end[..].into());
        told(unsafe { crustacean_inquest_rows(self.0.raw(), begin, end) })
    }

    fn conclude(&self, finding: Finding, retries: i32) {
        unsafe { crustacean_inquest_conclude(self.0.raw(), finding, retries) };
    }

    fn lament(&self, fault: Fault, retries: i32) {
        unsafe { crustacean_inquest_lament(self.0.raw(), fault.into(), retries) };
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_inquest_recover(self.0.raw(), fault.into()) })
    }
}

#[derive(Clone)]
struct FlowSubmitter(Seat);

impl Hosted for FlowSubmitter {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Submitter for FlowSubmitter {
    type Decoy = FlowDecoy;
    type Inquest = FlowInquest;

    fn start(&self) -> Operation<()> {
        finished(unsafe { crustacean_submitter_start(self.0.raw()) })
    }

    fn misfires(&self, moment: Moment) -> bool {
        unsafe { crustacean_submitter_misfires(self.0.raw(), moment) != 0 }
    }

    fn estimate_cost(&self) -> Option<Operation<()>> {
        let estimate = unsafe { crustacean_submitter_estimate_cost(self.0.raw()) };
        (!estimate.is_null()).then(|| finished(estimate))
    }

    fn prepare(&self) -> Result<(), Fault> {
        unsafe { crustacean_submitter_prepare(self.0.raw()) }.finished()
    }

    fn send(&self) -> Operation<i64> {
        versioned(unsafe { crustacean_submitter_send(self.0.raw()) })
    }

    fn proxies_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_submitter_changed(self.0.raw()) })
    }

    fn accept(&self) {
        unsafe { crustacean_submitter_accept(self.0.raw()) };
    }

    fn reject(&self) {
        unsafe { crustacean_submitter_reject(self.0.raw()) };
    }

    fn lament(&self, fault: Fault) {
        unsafe { crustacean_submitter_lament(self.0.raw(), fault.into()) };
    }

    fn repetition(&self) -> Repetition {
        flagged(
            unsafe { crustacean_submitter_repeats_harmlessly(self.0.raw()) },
            Repetition::Harmless,
            Repetition::Harmful,
        )
    }

    fn idempotency_id(&self) -> Option<Bytes> {
        let read = |id| unsafe { crustacean_submitter_idempotency_id(self.0.raw(), id) };
        let id: Vec<Text> = collected(read);
        id.into_iter().next().map(|Text(id)| id)
    }

    fn snapshot(&self) -> i64 {
        unsafe { crustacean_submitter_snapshot(self.0.raw()) }
    }

    fn decoy(&self) -> FlowDecoy {
        let decoy = unsafe { crustacean_submitter_decoy(self.0.raw()) };
        FlowDecoy(Seat::taken(decoy, crustacean_decoy_drop))
    }

    fn inquest(&self) -> FlowInquest {
        let inquest = unsafe { crustacean_submitter_inquest(self.0.raw()) };
        FlowInquest(Seat::taken(inquest, crustacean_inquest_drop))
    }

    fn stamp(&self, record: CommitRecord) {
        unsafe { crustacean_submitter_stamp(self.0.raw(), record) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_submission_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    let submitter = FlowSubmitter(Seat::taken(desk, crustacean_submitter_drop));
    completion.run(submit(submitter))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_submission_find(
    key: Items<u8>,
    value: Items<u8>,
    id: Items<u8>,
    record: *mut CommitRecord,
) -> Outcome {
    let row = Row {
        key: unsafe { key.to_bytes() },
        value: unsafe { value.to_bytes() },
    };
    let found = row.commit_of(&unsafe { id.to_bytes() });
    Outcome::from(found.map(|found| {
        found.map_or(0, |found| {
            unsafe { record.write(found) };
            1
        })
    }))
}
