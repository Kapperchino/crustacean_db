use crustacean_backup::file::agency::{abort_backup, change_agency, discontinue_backup};
use crustacean_backup::file::restoring::submission::submit_restore;
use crustacean_backup::file::submission::submit_backup;
use std::ptr::NonNull;

use bytes::Bytes;
use crustacean_backup::file::{
    agency::{Agency, Awaited, Ending, Inquiry, wait_for_backup},
    depot::Shop,
    restoring::{
        moving::Moving,
        submission::{After, Before, Contents, RestoreSubmission, Snapshots},
    },
    status::BackupState,
    submission::{Course, LogSource, Place, Scope, Secrecy, Submission},
};
use crustacean_backup::uid::Uid;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use futures::FutureExt;

use crate::{
    database::{FlowDatabase, FlowTransaction, RawDatabase, RawTransaction},
    file_backup::FlowDepot,
    flow::RawCompletion,
    memory::{Items, Span, flagged},
    task_bucket::RawBucket,
};

#[repr(C)]
pub struct RawPlace {
    pub url: Items<u8>,
    pub proxy: Items<Items<u8>>,
    pub key_file: Items<Items<u8>>,
}

impl RawPlace {
    unsafe fn owned(&self) -> Place {
        let optional = |texts: &Items<Items<u8>>| unsafe {
            texts.as_slice().first().map(|text| text.to_bytes())
        };
        Place {
            url: unsafe { self.url.to_bytes() },
            proxy: optional(&self.proxy),
            key_file: optional(&self.key_file),
        }
    }
}

#[repr(C)]
pub struct RawSubmission {
    tag: Items<u8>,
    place: RawPlace,
    first_interval_seconds: i64,
    interval_seconds: i64,
    ranges: Items<Span>,
    stops_when_done: i32,
    uses_workers: i32,
    is_incremental_only: i32,
    is_encrypted: i32,
}

#[repr(C)]
pub struct RawRestoreSubmission {
    job: [u64; 2],
    tag: Items<u8>,
    place: RawPlace,
    ranges: Items<Span>,
    version: i64,
    begin: i64,
    added: Items<u8>,
    removed: Items<u8>,
    locks: i32,
    unlocks: i32,
    is_logs_only: i32,
    is_inconsistent: i32,
}

unsafe fn owned_ranges(ranges: &Items<Span>) -> Vec<KeyRange> {
    unsafe { ranges.as_slice() }
        .iter()
        .map(|span| unsafe { span.to_range() })
        .collect()
}

fn shop(bucket: RawBucket) -> Shop<FlowDepot> {
    FlowDepot::open(unsafe { bucket.open() }.0)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_submit(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    submission: RawSubmission,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let transaction = FlowTransaction::received(transaction);
    let submission = Submission {
        tag: unsafe { submission.tag.to_bytes() },
        place: unsafe { submission.place.owned() },
        first_interval_seconds: submission.first_interval_seconds,
        interval_seconds: submission.interval_seconds,
        ranges: unsafe { owned_ranges(&submission.ranges) },
        course: flagged(
            submission.stops_when_done,
            Course::UntilDone,
            Course::Continuous,
        ),
        logs: flagged(
            submission.uses_workers,
            LogSource::Workers,
            LogSource::Agents,
        ),
        scope: flagged(
            submission.is_incremental_only,
            Scope::LogsOnly,
            Scope::Complete,
        ),
        secrecy: flagged(submission.is_encrypted, Secrecy::Encrypted, Secrecy::Plain),
    };
    completion.run(async move { submit_backup(&shop, &transaction, &submission).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_submit_restore(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    submission: RawRestoreSubmission,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let transaction = FlowTransaction::received(transaction);
    let submission = RestoreSubmission {
        job: Uid(submission.job),
        tag: unsafe { submission.tag.to_bytes() },
        place: unsafe { submission.place.owned() },
        ranges: unsafe { owned_ranges(&submission.ranges) },
        version: Version(submission.version),
        begin: Version(submission.begin),
        moving: Moving {
            removed: unsafe { submission.removed.to_bytes() },
            added: unsafe { submission.added.to_bytes() },
        },
        contents: flagged(
            submission.is_logs_only,
            Contents::LogsOnly,
            Contents::Everything,
        ),
        snapshots: flagged(
            submission.is_inconsistent,
            Snapshots::Inconsistent,
            Snapshots::Consistent,
        ),
        before: flagged(submission.locks, Before::Lock, Before::CheckLock),
        after: flagged(submission.unlocks, After::Unlock, After::StayLocked),
    };
    completion.run(async move { submit_restore(&shop, &transaction, &submission).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_discontinue(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    tag: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let transaction = FlowTransaction::received(transaction);
    let tag = unsafe { tag.to_bytes() };
    completion.run(async move { discontinue_backup(&shop, &transaction, &tag).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_abort(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    tag: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let transaction = FlowTransaction::received(transaction);
    let tag = unsafe { tag.to_bytes() };
    completion.run(async move { abort_backup(&shop, &transaction, &tag).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_change_agency(
    bucket: RawBucket,
    database: *mut RawDatabase,
    pauses: i32,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let database = unsafe { FlowDatabase::retained(NonNull::new_unchecked(database)) };
    let agency = flagged(pauses, Agency::Paused, Agency::Resumed);
    completion.run(async move { change_agency(&shop, &database, agency).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_wait(
    database: *mut RawDatabase,
    tag: Items<u8>,
    stops_when_done: i32,
    wants_container: i32,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { FlowDatabase::retained(NonNull::new_unchecked(database)) };
    let tag = unsafe { tag.to_bytes() };
    let awaited = flagged(stops_when_done, Awaited::Stopped, Awaited::Restorable);
    let inquiry = flagged(wants_container, Inquiry::WithContainer, Inquiry::StateOnly);
    completion.run(
        async move { wait_for_backup(&database, &tag, awaited, inquiry).await }
            .map(|ending| ending.map(told)),
    )
}

fn told(ending: Ending) -> Bytes {
    match ending {
        Ending::NeverRan => told_state(BackupState::NeverRan, &[]),
        Ending::Reached {
            records,
            state,
            container,
        } => {
            let job = records.job().bytes();
            let container = container.unwrap_or_default();
            told_state(state, &[job.as_ref(), container.as_ref()].concat())
        }
    }
}

fn told_state(state: BackupState, rest: &[u8]) -> Bytes {
    [&(state as i32).to_le_bytes(), rest].concat().into()
}
