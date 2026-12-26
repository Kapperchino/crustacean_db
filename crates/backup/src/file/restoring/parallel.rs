use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    database::{Attempt, Database, Dialect, Transaction, transact},
    file::{
        depot::{Account, Archive, Consistency, Depot, Depth, Order, Shop, Wanted},
        restoring::{
            locking::{claim_access, lock_database, unlock_database},
            moving::Moving,
            records::check_lock,
            request::IMPOSSIBLE,
            submission::{After, Before},
        },
        submission::Place,
    },
    keys::INVALID,
    trace::unsigned,
    uid::Uid,
    wire::Writer,
};

const DONE: &[u8] = b"\xff\x02/restoreRequestDone";
const TRIGGER: &[u8] = b"\xff\x02/restoreRequestTrigger";
const ORDERS: &[u8] = b"\xff\x02/restoreRequests/";
const TRIGGER_FORMAT: u64 = 0x0fdb_00b0_6301_0000;
const TOLERATED_FAILURES: usize = 50;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParallelRestore {
    pub job: Uid,
    pub tag: Bytes,
    pub ranges: Vec<KeyRange>,
    pub place: Place,
    pub version: Version,
    pub before: Before,
    pub moving: Moving,
}

fn note(kind: &'static std::ffi::CStr) -> Event {
    unsigned(Severity::Info, kind)
}

fn setback(failures: usize, kind: &'static std::ffi::CStr, fault: Fault) -> Event {
    let severity = match failures > TOLERATED_FAILURES {
        true => Severity::Error,
        false => Severity::Info,
    };
    unsigned(severity, kind).because(fault)
}

pub async fn submit_parallel_restore<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    restore: &ParallelRestore,
) -> Result<(), Fault> {
    let place = Place {
        key_file: None,
        ..restore.place.clone()
    };
    let archive = shop.depot.open(&place)?;
    let described = archive.describe(Depth::Surface).await?;
    described.date(database).await?;
    let version = match (restore.version, described.last_restorable()) {
        (INVALID, Some(latest)) => {
            shop.host().report(
                unsigned(
                    Severity::Warning,
                    c"FastRestoreSubmitRestoreRequestWithInvalidTargetVersion",
                )
                .detail(c"OverrideTargetVersion", latest.0),
            );
            latest
        }
        (version, _) => version,
    };
    let wanted = Wanted {
        version,
        begin: INVALID,
        ranges: &[],
        consistency: Consistency::Complete,
    };
    if archive.restorable(wanted).await?.is_none() {
        let url = String::from_utf8_lossy(&archive.place().url).into_owned();
        shop.host().report(
            unsigned(Severity::Warning, c"FileBackupAgentRestoreNotPossible")
                .detail(c"BackupContainer", url)
                .detail(c"TargetVersion", version.0),
        );
        Err(IMPOSSIBLE)?;
    }
    shop.host().report(
        note(c"FastRestoreSubmitRestoreRequest")
            .detail(c"BackupDesc", described.text())
            .detail(c"TargetVersion", version.0),
    );
    let transaction = database.begin(Dialect::ReadsItsWrites);
    prepare_lock(shop, database, &transaction, restore).await?;
    transaction.reset()?;
    order_restores(shop, &transaction, restore, version).await
}

async fn prepare_lock<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    transaction: &<D::Database as Database>::Transaction,
    restore: &ParallelRestore,
) -> Result<(), Fault> {
    let attempt = async || {
        match restore.before {
            Before::Lock => lock_database(shop, database, restore.job).await?,
            Before::CheckLock => {}
        }
        check_lock(transaction, restore.job).await
    };
    let mut failures = 0;
    let mut locked = Attempt::on(transaction).settle(attempt()).await;
    while let Err(fault) = locked {
        let kind = c"FastRestoreToolSubmitRestoreRequestsMayFail";
        shop.host().report(
            setback(failures, kind, fault)
                .detail(c"Reason", "DB is not properly locked")
                .detail(c"ExpectedLockID", restore.job),
        );
        failures += 1;
        transaction.recover(fault).await?;
        locked = Attempt::on(transaction).settle(attempt()).await;
    }
    shop.host()
        .report(note(c"FastRestoreToolSubmitRestoreRequests").detail(c"DBIsLocked", restore.job));
    Ok(())
}

async fn order_restores<D: Depot>(
    shop: &Shop<D>,
    transaction: &<D::Database as Database>::Transaction,
    restore: &ParallelRestore,
    version: Version,
) -> Result<(), Fault> {
    let count = restore.ranges.len() as i32;
    let attempt = async || {
        claim_access(transaction)?;
        (0..).zip(&restore.ranges).try_for_each(|(index, range)| {
            let tag = [restore.tag.as_ref(), format!("_{index}").as_bytes()].concat();
            let order = Order {
                index,
                tag: tag.into(),
                place: &restore.place,
                version,
                range,
                moving: &restore.moving,
            };
            let key = Writer::starting_with(ORDERS).i32(index).finish();
            transaction.set(&key, &shop.depot.order_text(&order))
        })?;
        let trigger = Writer::starting_with(&TRIGGER_FORMAT.to_le_bytes())
            .i32(count)
            .bytes(&shop.depot.unique_id().bytes())
            .finish();
        transaction.set(TRIGGER, &trigger)?;
        transaction.commit().await
    };
    let mut failures = 0;
    let mut ordered = Attempt::on(transaction).settle(attempt()).await;
    while let Err(fault) = ordered {
        let kind = c"FastRestoreToolSubmitRestoreRequestsRetry";
        shop.host()
            .report(setback(failures, kind, fault).detail(c"RestoreIndex", i64::from(count)));
        failures += 1;
        transaction.recover(fault).await?;
        ordered = Attempt::on(transaction).settle(attempt()).await;
    }
    ordered
}

pub async fn finish_parallel_restore<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    job: Uid,
    after: After,
) -> Result<(), Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    shop.host()
        .report(note(c"FastRestoreToolWaitForRestoreToFinish").detail(c"DBLock", job));
    let was_done = crate::database::persevere(
        &transaction,
        &crate::file::depot::ACCESS,
        async |transaction| match transaction.get(DONE).await? {
            Some(_) => Ok(true),
            None => {
                let finished = transaction.watch(DONE);
                transaction.commit().await?;
                finished.await?;
                Ok(false)
            }
        },
    )
    .await?;
    let finished = || note(c"FastRestoreToolRestoreFinished");
    shop.host()
        .report(finished().detail(c"ClearRestoreRequestDoneKey", i64::from(was_done)));
    transact(database, async |transaction| {
        claim_access(transaction)?;
        transaction.clear(&KeyRange::single(Bytes::from_static(DONE)))
    })
    .await?;
    match after {
        After::Unlock => {
            shop.host().report(finished().detail(c"UnlockDBStart", job));
            unlock_database(database, job).await?;
            shop.host()
                .report(finished().detail(c"UnlockDBFinish", job));
        }
        After::StayLocked => shop
            .host()
            .report(finished().detail(c"DBLeftLockedAfterRestore", job)),
    }
    Ok(())
}
