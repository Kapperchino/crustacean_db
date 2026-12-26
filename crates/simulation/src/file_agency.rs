use crustacean_backup::file::agency::{abort_backup, change_agency, discontinue_backup};
use crustacean_backup::file::restoring::submission::submit_restore;
use crustacean_backup::file::submission::submit_backup;
use std::ptr::NonNull;

use bytes::Bytes;
use crustacean_backup::file::{
    agency::{Agency, Awaited, Ending, Inquiry, wait_for_backup},
    depot::Shop,
    describing::{Errors, describe_backup, describe_restores, document_backup, last_restorable},
    restoring::{
        abort::abort_restore_for_good,
        atomic::{AtomicRestore, Manner, restore_atomically},
        moving::Moving,
        parallel::{ParallelRestore, finish_parallel_restore, submit_parallel_restore},
        records::abort_restore,
        request::{Patience, RestoreRequest, restore},
        submission::{After, Before, Contents, RestoreSubmission, Snapshots},
        watching::{Reporting, wait_for_restore},
    },
    status::BackupState,
    submission::{Course, LogSource, Place, Scope, Secrecy, Submission},
};
use crustacean_backup::{database::Isolation, uid::Uid};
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

impl RawRestoreSubmission {
    unsafe fn owned(&self) -> RestoreSubmission {
        RestoreSubmission {
            job: Uid(self.job),
            tag: unsafe { self.tag.to_bytes() },
            place: unsafe { self.place.owned() },
            ranges: unsafe { owned_ranges(&self.ranges) },
            version: Version(self.version),
            begin: Version(self.begin),
            moving: Moving {
                removed: unsafe { self.removed.to_bytes() },
                added: unsafe { self.added.to_bytes() },
            },
            contents: flagged(self.is_logs_only, Contents::LogsOnly, Contents::Everything),
            snapshots: flagged(
                self.is_inconsistent,
                Snapshots::Inconsistent,
                Snapshots::Consistent,
            ),
            before: flagged(self.locks, Before::Lock, Before::CheckLock),
            after: flagged(self.unlocks, After::Unlock, After::StayLocked),
        }
    }
}

pub unsafe fn owned_ranges(ranges: &Items<Span>) -> Vec<KeyRange> {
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
    let submission = unsafe { submission.owned() };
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

#[repr(C)]
pub struct RawRestoreRequest {
    submission: RawRestoreSubmission,
    begins: Items<i64>,
    calendar: *mut RawDatabase,
    waits: i32,
    speaks: i32,
}

pub unsafe fn owned_database(database: *mut RawDatabase) -> FlowDatabase {
    unsafe { FlowDatabase::retained(NonNull::new_unchecked(database)) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_restore(
    bucket: RawBucket,
    database: *mut RawDatabase,
    request: RawRestoreRequest,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let database = unsafe { owned_database(database) };
    let begins = unsafe { request.begins.as_slice() };
    let request = RestoreRequest {
        submission: unsafe { request.submission.owned() },
        begins: begins.iter().copied().map(Version).collect(),
        patience: flagged(request.waits, Patience::UntilDone, Patience::UntilSubmitted),
        reporting: flagged(request.speaks, Reporting::Spoken, Reporting::Silent),
        calendar: NonNull::new(request.calendar)
            .map(|calendar| unsafe { FlowDatabase::retained(calendar) }),
    };
    completion.run(async move {
        let version = restore(&shop, &database, request).await?;
        Ok(version.0)
    })
}

#[repr(C)]
pub struct RawAtomicRestore {
    tag: Items<u8>,
    ranges: Items<Span>,
    added: Items<u8>,
    removed: Items<u8>,
    uses_workers: i32,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_restore_atomically(
    bucket: RawBucket,
    database: *mut RawDatabase,
    order: RawAtomicRestore,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let database = unsafe { owned_database(database) };
    let order = AtomicRestore {
        tag: unsafe { order.tag.to_bytes() },
        ranges: unsafe { owned_ranges(&order.ranges) },
        moving: Moving {
            removed: unsafe { order.removed.to_bytes() },
            added: unsafe { order.added.to_bytes() },
        },
        manner: flagged(order.uses_workers, Manner::ByWorkers, Manner::ByAgents),
    };
    completion.run(async move {
        let version = restore_atomically(&shop, &database, &order).await?;
        Ok(version.0)
    })
}

#[repr(C)]
pub struct RawParallelRestore {
    job: [u64; 2],
    tag: Items<u8>,
    ranges: Items<Span>,
    place: RawPlace,
    version: i64,
    locks: i32,
    added: Items<u8>,
    removed: Items<u8>,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_submit_parallel_restore(
    bucket: RawBucket,
    database: *mut RawDatabase,
    restore: RawParallelRestore,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let database = unsafe { owned_database(database) };
    let restore = ParallelRestore {
        job: Uid(restore.job),
        tag: unsafe { restore.tag.to_bytes() },
        ranges: unsafe { owned_ranges(&restore.ranges) },
        place: unsafe { restore.place.owned() },
        version: Version(restore.version),
        before: flagged(restore.locks, Before::Lock, Before::CheckLock),
        moving: Moving {
            removed: unsafe { restore.removed.to_bytes() },
            added: unsafe { restore.added.to_bytes() },
        },
    };
    completion.run(async move { submit_parallel_restore(&shop, &database, &restore).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_finish_parallel_restore(
    bucket: RawBucket,
    database: *mut RawDatabase,
    job: Uid,
    unlocks: i32,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let database = unsafe { owned_database(database) };
    let after = flagged(unlocks, After::Unlock, After::StayLocked);
    completion.run(async move { finish_parallel_restore(&shop, &database, job, after).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_wait_for_restore(
    bucket: RawBucket,
    database: *mut RawDatabase,
    tag: Items<u8>,
    speaks: i32,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let database = unsafe { owned_database(database) };
    let tag = unsafe { tag.to_bytes() };
    let reporting = flagged(speaks, Reporting::Spoken, Reporting::Silent);
    completion.run(async move {
        let state = wait_for_restore(&shop, &database, &tag, reporting).await;
        state.map(|state| state as i64)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_abort_restore(
    transaction: *mut RawTransaction,
    tag: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let tag = unsafe { tag.to_bytes() };
    completion.run(async move {
        let state = abort_restore(&transaction, &tag).await;
        state.map(|state| state as i64)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_abort_restore_for_good(
    database: *mut RawDatabase,
    tag: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { owned_database(database) };
    let tag = unsafe { tag.to_bytes() };
    completion.run(async move {
        let state = abort_restore_for_good(&database, &tag).await;
        state.map(|state| state as i64)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_describe_restores(
    bucket: RawBucket,
    transaction: *mut RawTransaction,
    tag: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let transaction = FlowTransaction::received(transaction);
    let tag = unsafe { tag.to_bytes() };
    completion.run(async move {
        let text = describe_restores(&shop, &transaction, &tag).await;
        text.map(Bytes::from)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_describe_backup(
    bucket: RawBucket,
    database: *mut RawDatabase,
    tag: Items<u8>,
    shows_errors: i32,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let database = unsafe { owned_database(database) };
    let tag = unsafe { tag.to_bytes() };
    let errors = flagged(shows_errors, Errors::Shown, Errors::Hidden);
    completion.run(async move {
        let text = describe_backup(&shop, &database, &tag, errors).await;
        text.map(Bytes::from)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_document_backup(
    bucket: RawBucket,
    database: *mut RawDatabase,
    tag: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let shop = shop(bucket);
    let database = unsafe { owned_database(database) };
    let tag = unsafe { tag.to_bytes() };
    completion.run(async move { document_backup(&shop, &database, &tag).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_file_last_restorable(
    transaction: *mut RawTransaction,
    tag: Items<u8>,
    isolation: Isolation,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let tag = unsafe { tag.to_bytes() };
    completion.run(async move {
        let version = last_restorable(&transaction, &tag, isolation).await?;
        Ok(version.map_or(-1, |Version(version)| version))
    })
}
