use std::ptr::NonNull;

use bytes::Bytes;
use crustacean_backup::{
    database::Isolation,
    file::{depot::Shop, restoring::moving::Moving},
    replica::{
        agency::{
            Abort, Awaited, Course, Destination, Generation, Locking, Partners, Patience,
            ReplicaSubmission, Scrutiny, Switchover, abort_replica, destination_of,
            discontinue_replica, job_of, state_of, submit_replica, switch_over, unlock_replica,
            wait_for_replica, wait_for_upgrade,
        },
        start::Preparation,
        status::describe_replica,
    },
    uid::Uid,
};
use crustacean_core::key::KeyRange;
use crustacean_exported::exported;

use crate::{
    database::{FlowDatabase, FlowTransaction, RawDatabase, RawTransaction},
    flow::RawCompletion,
    memory::{Items, Span, flagged},
    replica::FlowMirror,
    task_bucket::RawBucket,
};

#[repr(C)]
pub struct RawReplicaSubmission {
    tag: Items<u8>,
    ranges: Items<Span>,
    added: Items<u8>,
    removed: Items<u8>,
    stops_when_done: i32,
    locks: i32,
    preparation: Preparation,
}

#[repr(C)]
pub struct RawAbort {
    tag: Items<u8>,
    is_partial: i32,
    is_legacy: i32,
    is_copy_only: i32,
    needs_destination: i32,
}

#[repr(C)]
pub struct RawSwitchover {
    tag: Items<u8>,
    ranges: Items<Span>,
    added: Items<u8>,
    removed: Items<u8>,
    compares_sites: i32,
}

unsafe fn owned_ranges(ranges: &Items<Span>) -> Vec<KeyRange> {
    unsafe { ranges.as_slice() }
        .iter()
        .map(|span| unsafe { span.to_range() })
        .collect()
}

fn shop(bucket: RawBucket) -> Shop<FlowMirror> {
    FlowMirror::open(unsafe { bucket.open() }.0)
}

unsafe fn owned_database(database: *mut RawDatabase) -> FlowDatabase {
    unsafe { FlowDatabase::retained(NonNull::new_unchecked(database)) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_replica_submit(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    submission: RawReplicaSubmission,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let transaction = FlowTransaction::received(transaction);
    let submission = ReplicaSubmission {
        tag: unsafe { submission.tag.to_bytes() },
        ranges: unsafe { owned_ranges(&submission.ranges) },
        course: flagged(
            submission.stops_when_done,
            Course::UntilDone,
            Course::Continuous,
        ),
        moving: Moving {
            removed: unsafe { submission.removed.to_bytes() },
            added: unsafe { submission.added.to_bytes() },
        },
        locking: flagged(submission.locks, Locking::Lock, Locking::CheckLock),
        preparation: submission.preparation,
    };
    completion.run(async move { submit_replica(&shop, &transaction, &submission).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_replica_unlock(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    tag: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let transaction = FlowTransaction::received(transaction);
    let tag = unsafe { tag.to_bytes() };
    completion.run(async move { unlock_replica(shop.host(), &transaction, &tag).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_replica_discontinue(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    tag: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let transaction = FlowTransaction::received(transaction);
    let tag = unsafe { tag.to_bytes() };
    completion.run(async move { discontinue_replica(shop.host(), &transaction, &tag).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_replica_abort(
    bucket: RawBucket,
    database: *mut RawDatabase,
    abort: RawAbort,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let database = unsafe { owned_database(database) };
    let abort = Abort {
        tag: unsafe { abort.tag.to_bytes() },
        patience: flagged(abort.is_partial, Patience::Limited, Patience::Endless),
        generation: flagged(abort.is_legacy, Generation::Legacy, Generation::Current),
        partners: flagged(abort.is_copy_only, Partners::CopyOnly, Partners::Both),
        destination: flagged(
            abort.needs_destination,
            Destination::Required,
            Destination::Optional,
        ),
    };
    completion.run(async move { abort_replica(&shop, &database, &abort).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_replica_switch_over(
    bucket: RawBucket,
    reversed: RawBucket,
    switchover: RawSwitchover,
    completion: RawCompletion,
) -> u64 {
    let (shop, reversed) = (shop(bucket), shop(reversed));
    let switchover = Switchover {
        tag: unsafe { switchover.tag.to_bytes() },
        ranges: unsafe { owned_ranges(&switchover.ranges) },
        moving: Moving {
            removed: unsafe { switchover.removed.to_bytes() },
            added: unsafe { switchover.added.to_bytes() },
        },
        scrutiny: flagged(
            switchover.compares_sites,
            Scrutiny::CompareSites,
            Scrutiny::Trust,
        ),
    };
    completion.run(async move { switch_over(&shop, &reversed, &switchover).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_replica_describe(
    bucket: RawBucket,
    database: *mut RawDatabase,
    errors: i32,
    tag: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let database = unsafe { owned_database(database) };
    let tag = unsafe { tag.to_bytes() };
    completion.run(async move {
        let errors = errors.max(0) as usize;
        let text = describe_replica(&shop, &database, errors, &tag).await;
        text.map(Bytes::from)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_replica_job(
    transaction: *mut RawTransaction,
    tag: Items<u8>,
    isolation: Isolation,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let tag = unsafe { tag.to_bytes() };
    completion.run(async move {
        let job = job_of(&transaction, &tag, isolation).await;
        job.map(Uid::bytes)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_replica_destination(
    transaction: *mut RawTransaction,
    job: Uid,
    isolation: Isolation,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move {
        let destination = destination_of(&transaction, job, isolation).await;
        destination.map(Uid::bytes)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_replica_state(
    transaction: *mut RawTransaction,
    job: Uid,
    isolation: Isolation,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move {
        let state = state_of(&transaction, job, isolation).await;
        state.map(|state| state as i64)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_replica_wait(
    database: *mut RawDatabase,
    tag: Items<u8>,
    awaited: Awaited,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { owned_database(database) };
    let tag = unsafe { tag.to_bytes() };
    completion.run(async move {
        let state = wait_for_replica(&database, &tag, awaited).await;
        state.map(|state| state as i64)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_replica_wait_for_upgrade(
    bucket: RawBucket,
    database: *mut RawDatabase,
    tag: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let database = unsafe { owned_database(database) };
    let tag = unsafe { tag.to_bytes() };
    completion.run(async move { wait_for_upgrade(shop.host(), &database, &tag).await })
}
