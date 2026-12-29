use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::CStr,
    rc::Rc,
};

use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    last_first::gathered,
    priority::Priority,
};
use futures::future::try_join_all;

use crate::{
    audit::Auditor,
    database::{Blank, Database, Dialect, Transaction},
    identity::{Id, describe},
    keyspace::{CHECKPOINTS, DATA_MOVES, owned_by},
    lease::{Intent, Lease},
    mover::{Mover, Stage, mention_move, narrated, ships_checkpoints, start_attempt, tag_book},
    partition::span,
    placement::{Holding, Placement},
    queue::whole,
    reasons::{METADATA_CORRUPTED, TOMBSTONE_ADDED},
    records::{MoveRecord, Phase},
    region_map::{Plot, Region, RegionMap, covered, pieced},
    reports::spell_range,
    transfer::holding,
    tuning::Switch,
};

const LEAST_PAUSE: f64 = 10.0;

#[derive(Clone)]
pub struct Salvage {
    pub id: Id,
    pub keys: KeyRange,
    pub lease: Lease,
    pub stage: Stage,
}

fn describe_placement(event: Event, placement: &Placement, version: Version) -> Event {
    event
        .detail(c"Src", describe(&placement.sources))
        .detail(c"Dest", describe(&placement.destinations))
        .detail(c"SrcID", placement.source_move)
        .detail(c"DestID", placement.destination_move)
        .detail(c"ReadVersion", version.0)
}

pub async fn unassign<M: Mover>(
    mover: &M,
    transaction: &impl Transaction,
    record: Id,
    keys: &KeyRange,
    server: Id,
    kept: &[Plot],
) -> Result<(), Fault> {
    let pieces = pieced(keys, kept);
    let rewrite = RegionMap::server_keys(server)
        .plan(transaction, keys, &whole(), &pieces)
        .await?;
    if !kept.is_empty() {
        rewrite.boundaries.iter().for_each(|boundary| {
            mover.mention(
                Event::new(Severity::Debug, c"UnassignServerKeys"),
                |event| {
                    event
                        .about(record)
                        .detail(c"SSID", server)
                        .detail(c"Range", keys)
                        .detail(c"Point", boundary)
                },
            );
        });
    }
    rewrite.apply(transaction);
    Ok(())
}

pub async fn delete_checkpoints<M: Mover>(
    mover: &M,
    transaction: &impl Transaction,
    record: &MoveRecord,
) -> Result<(), Fault> {
    if ships_checkpoints(mover, record.id) {
        let checkpoints: Vec<Id> = record.checkpoints.iter().copied().collect();
        mover.report(
            Event::new(Severity::Debug, c"DataMoveDeleteCheckpoints")
                .about(record.id)
                .detail(c"Checkpoints", describe(&checkpoints)),
        );
        let keys = checkpoints.iter().map(|id| owned_by(CHECKPOINTS, *id));
        let values = gathered(keys.map(|key| transaction.get(&key))).await?;
        values.into_iter().try_for_each(|value| match value {
            None => {
                let event = Event::new(Severity::Alarm, c"CheckpointNotFound");
                mover.report(event.about(record.id));
                Ok(())
            }
            Some(value) => {
                let retired = mover.retire_checkpoint(&value)?;
                assert!(
                    record.checkpoints.contains(&retired.id),
                    "a checkpoint belongs to its data move"
                );
                let key = owned_by(CHECKPOINTS, retired.id);
                transaction.set(&key, &retired.value);
                transaction.clear(&KeyRange::single(key));
                mover.report(
                    Event::new(Severity::Debug, c"DataMoveDeleteCheckpoint")
                        .about(record.id)
                        .detail(c"Checkpoint", retired.description),
                );
                Ok(())
            }
        })?;
    }
    Ok(())
}

pub struct Shard {
    pub region: Region,
    pub placement: Placement,
}

pub async fn shards<M: Mover>(
    mover: &M,
    transaction: &impl Transaction,
    keys: &KeyRange,
) -> Result<Vec<Shard>, Fault> {
    let portion = mover.rules().shard_portion();
    let regions = RegionMap::key_servers()
        .read(transaction, keys, portion)
        .await?;
    let book = tag_book(mover, transaction).await?;
    let shards = regions.into_iter().map(|region| {
        let placement = book.decode(&region.value)?;
        Ok(Shard { region, placement })
    });
    shards.collect()
}

enum Clearing {
    Cleared,
    Unneeded,
}

pub async fn clear_shard<M: Mover>(mover: M, id: Id, keys: KeyRange) -> Result<(), Fault> {
    mover.database().spend(Blank::Transaction);
    let begun = Event::info(c"CleanUpSingleShardDataMoveBegin").about(id);
    mover.report(begun.detail(c"Range", &keys));
    let mut audits = mover.rules().audits_before;
    let mut outcome = clear_once(&mover, id, &keys, audits).await;
    while let Err(Setback { fault, transaction }) = outcome {
        match fault.code {
            METADATA_CORRUPTED => Err(fault)?,
            _ => transaction.recover(fault).await?,
        }
        audits = Switch::Off;
        mover.report(
            Event::new(
                Severity::Warning,
                c"CleanUpSingleShardDataMoveRetriableError",
            )
            .about(id)
            .because(fault)
            .detail(c"Range", &keys),
        );
        outcome = clear_once(&mover, id, &keys, audits).await;
    }
    if let Ok(Clearing::Cleared) = outcome {
        let ended = Event::info(c"CleanUpSingleShardDataMoveEnd").about(id);
        mover.report(ended.detail(c"Range", &keys));
    }
    Ok(())
}

pub struct Setback<T> {
    pub fault: Fault,
    pub transaction: T,
}

type TransactionOf<M> = <<M as Mover>::Database as Database>::Transaction;

async fn clear_once<M: Mover>(
    mover: &M,
    id: Id,
    keys: &KeyRange,
    audits: Switch,
) -> Result<Clearing, Setback<TransactionOf<M>>> {
    let transaction = mover.database().begin_untraced(Dialect::Native);
    let outcome = clear_with(mover, &transaction, id, keys, audits).await;
    outcome.map_err(|fault| Setback { fault, transaction })
}

async fn clear_with<M: Mover>(
    mover: &M,
    transaction: &TransactionOf<M>,
    id: Id,
    keys: &KeyRange,
    audits: Switch,
) -> Result<Clearing, Fault> {
    start_attempt(transaction);
    let portion = mover.rules().shard_portion();
    let map = RegionMap::key_servers();
    let regions = map.read(transaction, keys, portion).await?;
    let book = tag_book(mover, transaction).await?;
    let region = regions.first().expect("a range has shards");
    (region.keys == *keys)
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::OPERATION_CANCELLED))?;
    let placement = book.decode(&region.value)?;
    match placement.destination_move == Id::ANONYMOUS_MOVE && !placement.destinations.is_empty() {
        false => Ok(Clearing::Unneeded),
        true => {
            let auditor = |occasion| Auditor {
                mover,
                record: id,
                occasion,
            };
            if audits.is_on() {
                auditor("cleanUpSingleShardDataMove_precheck")
                    .before(transaction, keys, &placement)
                    .await?;
            }
            let version = transaction.read_version().await?;
            let event = Event::info(c"CleanUpSingleShardDataMove").about(id);
            let event = event.detail(c"Range", keys);
            mover.report(describe_placement(event, &placement, version));
            map.replace(transaction, region, &book.encode(&placement.sources, &[])?);
            let strangers = placement
                .destinations
                .iter()
                .filter(|server| !placement.sources.contains(server));
            let cleared =
                strangers.map(|server| holding(transaction, *server, keys, Holding::Nothing));
            try_join_all(cleared).await?;
            transaction.commit().await?;
            if mover.rules().audits_after.is_on() {
                auditor("cleanUpSingleShardDataMove_postcheck")
                    .after(keys)
                    .await?;
            }
            Ok(Clearing::Cleared)
        }
    }
}

struct Clearance<M: Mover> {
    mover: M,
    order: Salvage,
    audits: Switch,
    last: Option<Fault>,
    reached: KeyRange,
}

enum Step {
    Partial,
    Complete,
    AlreadyDone,
}

impl<M: Mover> Clearance<M> {
    fn trace(&self, kind: &'static CStr, describe: impl FnOnce(Event) -> Event) {
        let id = self.order.id;
        mention_move(&self.mover, kind, |event| {
            describe(event.about(id).detail(c"DataMoveID", id))
        });
    }

    async fn record(&self, transaction: &TransactionOf<M>) -> Result<Option<MoveRecord>, Fault> {
        let (mover, id) = (&self.mover, self.order.id);
        let key = owned_by(DATA_MOVES, id);
        let stored = transaction.get(&key).await?;
        let record = stored.map(|value| mover.decode_move(&value)).transpose()?;
        let committed = self.last.map(|fault| fault.code) == Some(ErrorCode::COMMIT_UNKNOWN_RESULT);
        match record {
            Some(record) if record.ranges.is_empty() => Err(Fault::genuine(TOMBSTONE_ADDED)),
            Some(record) => {
                self.trace(c"CleanUpDataMoveMetaData", |event| {
                    event.detail(c"DataMoveMetaData", record.to_string())
                });
                Ok(Some(record))
            }
            None if committed => {
                self.trace(c"CleanUpDataMoveHaveDoneExit", |event| event);
                Ok(None)
            }
            None => {
                let tombstone = mover.encode_move(&MoveRecord::tombstone(id));
                transaction.set(&key, &tombstone);
                transaction.commit().await?;
                self.trace(c"CleanUpDataMovePlaceHolder", |event| event);
                Err(Fault::genuine(TOMBSTONE_ADDED))
            }
        }
    }

    async fn attempt(&mut self, transaction: &TransactionOf<M>) -> Result<Step, Fault> {
        let mover = self.mover.clone();
        start_attempt(transaction);
        let lease = self.order.lease;
        lease.hold(&mover, transaction, Intent::Change).await?;
        match self.record(transaction).await? {
            None => Ok(Step::AlreadyDone),
            Some(record) => self.clear(transaction, record).await,
        }
    }

    async fn clear(
        &mut self,
        transaction: &TransactionOf<M>,
        record: MoveRecord,
    ) -> Result<Step, Fault> {
        let (mover, id) = (self.mover.clone(), self.order.id);
        let whole_range = record.range().clone();
        assert!(!whole_range.is_empty(), "a data move covers keys");
        self.reached = whole_range.clone();
        let shards = shards(&mover, transaction, &whole_range).await?;
        let regions: Vec<Region> = shards.iter().map(|shard| shard.region.clone()).collect();
        let range = covered(&regions);
        self.reached = range.clone();
        let abandoned = self.release(transaction, &shards).await?;
        let key = owned_by(DATA_MOVES, id);
        let complete = range.end() == whole_range.end();
        match complete {
            true => {
                delete_checkpoints(&mover, transaction, &record).await?;
                transaction.clear(&KeyRange::single(key));
                mention_move(&mover, c"CleanUpDataMoveDeleteMetaData", |event| {
                    let deleted = MoveRecord {
                        phase: Phase::Deleting,
                        ..record
                    };
                    event.about(id).detail(c"DataMoveID", deleted.to_string())
                });
            }
            false => {
                let rest = MoveRecord {
                    ranges: vec![span(range.end(), whole_range.end())],
                    phase: Phase::Deleting,
                    ..record
                };
                transaction.set(&key, &mover.encode_move(&rest));
                self.trace(c"CleanUpDataMovePartial", |event| {
                    event
                        .detail(c"CurrentRange", &range)
                        .detail(c"NewDataMove", rest.to_string())
                });
            }
        }
        let cleared = abandoned
            .iter()
            .map(|(server, plots)| unassign(&mover, transaction, id, &range, *server, plots));
        try_join_all(cleared).await?;
        transaction.commit().await?;
        self.trace(c"CleanUpDataMoveCommitted", |event| {
            event.detail(c"Range", &range)
        });
        match complete {
            true => {
                if mover.rules().audits_after.is_on() {
                    let auditor = Auditor {
                        mover: &mover,
                        record: id,
                        occasion: "cleanUpDataMoveCore_postcheck",
                    };
                    auditor.after(&whole_range).await?;
                }
                Ok(Step::Complete)
            }
            false => Ok(Step::Partial),
        }
    }

    async fn release(
        &self,
        transaction: &TransactionOf<M>,
        shards: &[Shard],
    ) -> Result<BTreeMap<Id, Vec<Plot>>, Fault> {
        let (mover, id) = (&self.mover, self.order.id);
        let map = RegionMap::key_servers();
        let version = transaction.read_version().await?;
        let mut abandoned = BTreeSet::new();
        let mut kept: BTreeMap<Id, Vec<Plot>> = BTreeMap::new();
        let mut keep = |servers: &[Id], keys: &KeyRange, record: Id| {
            servers.iter().for_each(|server| {
                kept.entry(*server).or_default().push(Plot {
                    keys: keys.clone(),
                    value: Holding::for_move(record).encode(),
                });
            });
        };
        for Shard { region, placement } in shards {
            if self.audits.is_on() {
                let auditor = Auditor {
                    mover,
                    record: id,
                    occasion: "cleanUpDataMoveCore_precheck",
                };
                auditor.before(transaction, &region.keys, placement).await?;
            }
            keep(&placement.sources, &region.keys, placement.source_move);
            let severity = mover.rules().move_severity();
            let kind = c"CleanUpDataMoveShard";
            self.report_shard(severity, kind, version, region, placement);
            match placement.destination_move == id {
                true => {
                    abandoned.extend(placement.destinations.iter().copied());
                    let settled =
                        Placement::settled(placement.sources.clone(), placement.source_move);
                    map.replace(transaction, region, &settled.encode_located());
                }
                false => {
                    let other = placement.destination_move;
                    keep(&placement.destinations, &region.keys, other);
                    let kind = c"CleanUpDataMoveSkipShard";
                    self.report_shard(Severity::Warning, kind, version, region, placement);
                }
            }
        }
        let plots = |server| (server, kept.remove(&server).unwrap_or_default());
        Ok(abandoned.into_iter().map(plots).collect())
    }

    fn report_shard(
        &self,
        severity: Severity,
        kind: &'static CStr,
        version: Version,
        region: &Region,
        placement: &Placement,
    ) {
        let id = self.order.id;
        self.mover.mention(Event::new(severity, kind), |event| {
            let event = event
                .about(id)
                .detail(c"DataMoveID", id)
                .detail(c"ShardRange", &region.keys);
            describe_placement(event, placement, version)
        });
    }

    async fn advance(&mut self) -> Result<Step, Fault> {
        self.reached = whole().until(whole().begin());
        let transaction = self.mover.database().begin_untraced(Dialect::Native);
        match self.attempt(&transaction).await {
            Ok(step) => Ok(step),
            Err(fault) if fault.code == METADATA_CORRUPTED => Err(fault),
            Err(fault) => {
                self.audits = Switch::Off;
                self.last = Some(fault);
                transaction.recover(fault).await?;
                let event = Event::new(Severity::Warning, c"CleanUpDataMoveRetriableError");
                let event = event.about(self.order.id).because(fault);
                self.mover
                    .report(event.detail(c"DataMoveRange", spell_range(&self.reached)));
                Ok(Step::Partial)
            }
        }
    }
}

async fn clear_move<M: Mover>(mover: M, order: Salvage) -> Result<(), Fault> {
    mover.database().spend(Blank::Transaction);
    let mut clearance = Clearance {
        audits: mover.rules().audits_before,
        last: None,
        reached: order.keys.clone(),
        mover: mover.clone(),
        order,
    };
    clearance.trace(c"CleanUpDataMoveBegin", |event| {
        event.detail(c"Range", &clearance.order.keys)
    });
    let _permit = mover.permit(clearance.order.stage).await?;
    let mut step = clearance.advance().await?;
    while let Step::Partial = step {
        step = clearance.advance().await?;
    }
    if let Step::Complete = step {
        clearance.trace(c"CleanUpDataMoveEnd", |event| {
            event.detail(c"DataMoveRange", spell_range(&clearance.reached))
        });
    }
    Ok(())
}

pub trait Janitor {
    fn enlist(&self, work: futures::future::LocalBoxFuture<'static, Result<(), Fault>>);
}

pub async fn clean_up<M: Mover>(
    mover: M,
    order: Salvage,
    janitor: Option<Rc<dyn Janitor>>,
) -> Result<(), Fault> {
    let failure = |fault: Fault| {
        let event = Event::new(mover.rules().move_severity(), c"CleanUpDataMoveFail");
        (fault.code != TOMBSTONE_ADDED).then(|| event.about(order.id).because(fault))
    };
    let work = clear_move(mover.clone(), order.clone());
    let outcome = narrated(&mover, failure, work).await;
    match (outcome, janitor) {
        (Ok(()), _) => Ok(()),
        (Err(fault), Some(janitor)) if fault.code == TOMBSTONE_ADDED => {
            let kind = c"CleanUpDataMoveTriggerBackground";
            let event = Event::new(Severity::Debug, kind).about(order.id);
            mover.report(event.detail(c"DataMoveID", order.id));
            janitor.enlist(Box::pin(clean_up_later(mover, order)));
            Ok(())
        }
        (Err(fault), None) if fault.code == TOMBSTONE_ADDED => {
            let event = Event::new(Severity::Warning, c"CleanUpDataMoveNotFound");
            mover.report(event.about(order.id).because(fault));
            Ok(())
        }
        (Err(fault), _) => Err(fault),
    }
}

async fn clean_up_later<M: Mover>(mover: M, order: Salvage) -> Result<(), Fault> {
    mover.database().spend(Blank::Transaction);
    mover.pause(LEAST_PAUSE, Priority::DEFAULT_DELAY).await?;
    let event = |kind| {
        Event::new(Severity::Debug, kind)
            .about(order.id)
            .detail(c"DataMoveID", order.id)
    };
    mover.report(event(c"CleanUpDataMoveBackgroundBegin").detail(c"Range", &order.keys));
    let _permit = mover.permit(order.stage).await?;
    let transaction = mover.database().begin_untraced(Dialect::Native);
    let failure = |fault| {
        let event = Event::new(Severity::Warning, c"CleanUpDataMoveBackgroundFail");
        Some(event.about(order.id).because(fault))
    };
    let attempt = || narrated(&mover, failure, sweep(&mover, &order, &transaction));
    let mut outcome = attempt().await;
    while let Err(fault) = outcome {
        transaction.recover(fault).await?;
        outcome = attempt().await;
    }
    mover.report(event(c"CleanUpDataMoveBackgroundEnd").detail(c"DataMoveRange", &order.keys));
    Ok(())
}

async fn sweep<M: Mover>(
    mover: &M,
    order: &Salvage,
    transaction: &TransactionOf<M>,
) -> Result<(), Fault> {
    start_attempt(transaction);
    order.lease.hold(mover, transaction, Intent::Change).await?;
    let key = owned_by(DATA_MOVES, order.id);
    match transaction.get(&key).await? {
        None => Ok(()),
        Some(value) => {
            let record = mover.decode_move(&value)?;
            assert!(record.ranges.is_empty(), "a tombstone covers no keys");
            assert_eq!(record.phase, Phase::Deleting, "a tombstone is deleted");
            transaction.clear(&KeyRange::single(key));
            transaction.commit().await
        }
    }
}
