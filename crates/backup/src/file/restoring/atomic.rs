use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host, priority::Priority};

use crate::{
    database::{Attempt, Database, Dialect, Transaction, persevere, transact},
    file::{
        agency::{Awaited, DUPLICATE, Inquiry, UNNEEDED, discontinue_backup, wait_for_backup},
        depot::{ACCESS, Archive, Configuration, Depot, Shop, Tenancy},
        records::{BACKUP_AGENT, BackupRecords, claim_of},
        restoring::{
            locking::{claim_access, normal_keys, system_keys, unlock_database},
            moving::Moving,
            parallel::{ParallelRestore, finish_parallel_restore, submit_parallel_restore},
            records::{RestoreRecords, lock},
            request::{Patience, RestoreRequest, restore},
            submission::{After, Before, Contents, RestoreSubmission, Snapshots},
            transforming::undo_prefixes,
            watching::Reporting,
        },
        status::BackupState,
        submission::Place,
    },
    keys::INVALID,
    trace::unsigned,
    uid::Uid,
};

const SYSTEM_TAG: &[u8] = b"system_restore";
const LOOK_SECONDS: f64 = 0.2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Manner {
    ByAgents,
    ByWorkers,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AtomicRestore {
    pub tag: Bytes,
    pub ranges: Vec<KeyRange>,
    pub moving: Moving,
    pub manner: Manner,
}

#[derive(Debug, Default)]
struct Shares {
    user: Vec<KeyRange>,
    system: Vec<KeyRange>,
}

impl Shares {
    fn of(ranges: &[KeyRange], tenancy: Tenancy, standard: &[KeyRange]) -> Self {
        let is_mixed = |range: &KeyRange| {
            let mut system = standard.iter().filter(|kept| !kept.begin().is_empty());
            tenancy == Tenancy::Required && system.any(|kept| range.intersects(kept))
        };
        ranges.iter().fold(Self::default(), |mut shares, range| {
            match is_mixed(range) {
                false => shares.user.push(range.clone()),
                true => {
                    let common = |keys: KeyRange| {
                        let shared = range.since(keys.begin()).until(keys.end());
                        Some(shared).filter(|shared| !shared.is_empty())
                    };
                    shares.user.extend(common(normal_keys()));
                    shares.system.extend(common(system_keys()));
                }
            }
            shares
        })
    }
}

pub async fn restore_atomically<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    order: &AtomicRestore,
) -> Result<Version, Fault> {
    let note = |kind| unsigned(Severity::Info, kind);
    let transaction = database.begin(Dialect::ReadsItsWrites);
    database.discard_unbound(Dialect::Native);
    let configuration = shop.depot.configuration(database).await?;
    let records = persevere(&transaction, &ACCESS, async |transaction| {
        let claim = claim_of(BACKUP_AGENT, &order.tag);
        let records = BackupRecords::of(claim.demand(transaction).await?.job);
        match records.state().demand(transaction).await? {
            BackupState::Differential => Ok(records),
            _ => Err(DUPLICATE),
        }
    })
    .await?;
    let locking = database.begin_untraced(Dialect::Native);
    let job = shop.depot.unique_id();
    let locked = persevere(&locking, &[], async |locking| {
        locking.guard_writes(&records.dispatched_ranges().range())?;
        lock(locking, job).await?;
        locking.commit().await?;
        Ok(locking.committed_version())
    })
    .await?;
    shop.host()
        .report(note(c"AS_Locked").detail(c"CommitVer", locked.0));
    transaction.reset()?;
    let restorable = persevere(&transaction, &[], async |transaction| {
        let mut latest = records.latest_restorable(transaction).await?;
        while latest.is_none_or(|latest| latest < locked) {
            transaction.reset()?;
            shop.host()
                .pause(LOOK_SECONDS, Priority::DEFAULT_DELAY)
                .await?;
            latest = records.latest_restorable(transaction).await?;
        }
        Ok(latest.unwrap_or(INVALID))
    })
    .await?;
    shop.host()
        .report(note(c"AS_RestoreVersion").detail(c"RestoreVer", restorable.0));
    transaction.reset()?;
    discontinue(shop, &transaction, &order.tag).await?;
    wait_for_backup(database, &order.tag, Awaited::Stopped, Inquiry::StateOnly).await?;
    shop.host().report(note(c"AS_BackupStopped"));
    transaction.reset()?;
    persevere(&transaction, &ACCESS, async |transaction| {
        order.ranges.iter().try_for_each(|range| {
            transaction.guard_reads(range)?;
            transaction.clear(range)
        })?;
        transaction.commit().await
    })
    .await?;
    shop.host().report(note(c"AS_ClearedRange"));
    let described = transact(database, async |transaction| {
        claim_access(transaction)?;
        let stored = transaction.property(&records.container()).await?;
        stored.ok_or(Fault::genuine(crustacean_core::error::ErrorCode(2015)))
    })
    .await?;
    let place = shop.depot.archive(&described)?.through_proxy()?.place();
    match order.manner {
        Manner::ByWorkers => restore_by_workers(shop, database, order, place, job).await,
        Manner::ByAgents => {
            restore_by_agents(shop, database, order, place, job, &configuration).await
        }
    }
}

async fn discontinue<D: Depot>(
    shop: &Shop<D>,
    transaction: &<D::Database as Database>::Transaction,
    tag: &Bytes,
) -> Result<(), Fault> {
    let attempt = async || {
        discontinue_backup(shop, transaction, tag).await?;
        transaction.commit().await?;
        shop.host()
            .report(unsigned(Severity::Info, c"AS_DiscontinuedBackup"));
        Ok::<(), Fault>(())
    };
    let mut outcome = Attempt::on(transaction).settle(attempt()).await;
    while let Err(fault) = outcome {
        outcome = match [UNNEEDED.code, DUPLICATE.code].contains(&fault.code) {
            true => Ok(()),
            false => {
                transaction.recover(fault).await?;
                Attempt::on(transaction).settle(attempt()).await
            }
        };
    }
    outcome
}

async fn restore_by_workers<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    order: &AtomicRestore,
    place: Place,
    job: Uid,
) -> Result<Version, Fault> {
    let note = |kind| unsigned(Severity::Info, kind);
    shop.host()
        .report(note(c"AtomicParallelRestoreStartRestore"));
    let moves = !order.moving.added.is_empty() || !order.moving.removed.is_empty();
    submit_parallel_restore(
        shop,
        database,
        &ParallelRestore {
            job,
            tag: order.tag.clone(),
            ranges: order.ranges.clone(),
            place,
            version: INVALID,
            before: Before::Lock,
            moving: order.moving.clone(),
        },
    )
    .await?;
    shop.host().report(
        note(c"AtomicParallelRestoreWaitForRestoreFinish").detail(c"HasPrefix", i64::from(moves)),
    );
    match moves {
        false => finish_parallel_restore(shop, database, job, After::Unlock).await?,
        true => {
            finish_parallel_restore(shop, database, job, After::StayLocked).await?;
            undo_prefixes(shop, database, &order.ranges, &order.moving).await?;
            unlock_database(database, job).await?;
        }
    }
    Ok(INVALID)
}

async fn restore_by_agents<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    order: &AtomicRestore,
    place: Place,
    job: Uid,
    configuration: &Configuration,
) -> Result<Version, Fault> {
    shop.host()
        .report(unsigned(Severity::Info, c"AS_StartRestore"));
    let standard = shop.depot.standard_ranges();
    let shares = Shares::of(&order.ranges, configuration.tenancy, &standard);
    let request = |tag: Bytes, ranges: Vec<KeyRange>, after: After| RestoreRequest {
        submission: RestoreSubmission {
            job,
            tag,
            place: place.clone(),
            ranges,
            version: INVALID,
            begin: INVALID,
            moving: order.moving.clone(),
            contents: Contents::Everything,
            snapshots: Snapshots::Consistent,
            before: Before::Lock,
            after,
        },
        begins: Vec::new(),
        patience: Patience::UntilDone,
        reporting: Reporting::Spoken,
        calendar: Some(database.clone()),
    };
    let mut held = None;
    if !shares.system.is_empty() {
        let tag = Bytes::from_static(SYSTEM_TAG);
        let system = request(tag, shares.system, After::StayLocked);
        restore(shop, database, system).await?;
        let transaction = held.insert(database.begin(Dialect::ReadsItsWrites));
        persevere(transaction, &ACCESS, async |transaction| {
            RestoreRecords::of(job).0.clear(transaction)?;
            transaction.commit().await
        })
        .await?;
    }
    let user = request(order.tag.clone(), shares.user, After::Unlock);
    restore(shop, database, user).await
}
