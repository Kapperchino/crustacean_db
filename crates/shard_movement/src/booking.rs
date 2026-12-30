use std::{cell::RefCell, ffi::CStr, rc::Rc};

use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};

use crate::{
    audit::Auditor,
    database::{Blank, Database, Dialect, Transaction},
    identity::{Id, describe},
    jobs::Job,
    keyspace::{CHECKPOINTS, DATA_MOVES, owned_by},
    lease::Intent,
    mover::{
        Mover, Shipment, Stage, listings, mention_move, narrated, ships_checkpoints, start_attempt,
        warn_when_slow,
    },
    partition::span,
    placement::{Holding, Placement},
    reasons::{METADATA_CORRUPTED, MOVE_CANCELLED, MOVE_KEYS_CONFLICT, RETRY, SERVER_REMOVED},
    records::{Checkpoint, MoveRecord, Phase},
    region_map::{Region, RegionMap, covered},
    reports::{spell_range, spell_ranges},
    salvage::{Salvage, Shard, clean_up, clear_shard, shards},
    transfer::{all_succeed, holding},
    tuning::Switch,
    twins::Twins,
};

const PAUSE: f64 = 1.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Rivals {
    Respected,
    Cancelled,
}

#[derive(Clone)]
pub struct Booking {
    pub id: Id,
    pub shipment: Shipment,
    pub rivals: Rivals,
}

impl Booking {
    pub fn with_sorted_team(self) -> Self {
        let mut team = self.shipment.team.to_vec();
        team.sort();
        Self {
            shipment: Shipment {
                team: team.into(),
                ..self.shipment
            },
            ..self
        }
    }
}

type TransactionOf<M> = <<M as Mover>::Database as Database>::Transaction;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Course {
    Booking,
    Withdrawing,
}

enum Finding {
    Open,
    Booked,
}

enum Step {
    Partial,
    Booked,
    AlreadyBooked,
}

struct Clerk<M: Mover> {
    latest: Option<TransactionOf<M>>,
    mover: M,
    record: Rc<RefCell<MoveRecord>>,
    order: Booking,
    course: Course,
    audits: Switch,
    twins: Twins,
    assignments: Vec<Job>,
}

impl<M: Mover> Clerk<M> {
    fn event(&self, severity: Severity, kind: &'static CStr) -> Event {
        Event::new(severity, kind).detail(c"DataMoveID", self.order.id)
    }

    fn trace(&self, kind: &'static CStr, describe: impl FnOnce(Event) -> Event) {
        let id = self.order.id;
        mention_move(&self.mover, kind, |event| {
            describe(event.detail(c"DataMoveID", id))
        });
    }

    fn trace_record(&self, kind: &'static CStr, describe: impl FnOnce(Event) -> Event) {
        let id = self.order.id;
        self.trace(kind, |event| describe(event.about(id)));
    }

    fn keys(&self) -> &KeyRange {
        &self.order.shipment.keys
    }

    async fn found(&self, transaction: &TransactionOf<M>) -> Result<Finding, Fault> {
        let mover = &self.mover;
        let record = self.record.borrow().clone();
        self.trace(c"StartMoveShardsFoundDataMove", |event| {
            event.detail(c"DataMove", record.to_string())
        });
        let stopped = |reason| {
            mention_move(mover, c"StartMoveShardsDataMove", |event| {
                event.detail(reason, self.order.id)
            });
        };
        let cancelled = |reason| {
            stopped(reason);
            Err(Fault::genuine(MOVE_CANCELLED))
        };
        match (record.phase, self.course) {
            (Phase::Deleting, _) if record.ranges.is_empty() => {
                cancelled(c"DataMoveBeingDeletedByBackgroundCleanup")
            }
            (_, Course::Withdrawing) => {
                self.check_begin(&record);
                self.record.borrow_mut().phase = Phase::Deleting;
                self.store(transaction);
                transaction.commit().await?;
                Err(Fault::genuine(MOVE_KEYS_CONFLICT))
            }
            (Phase::Deleting, Course::Booking) => {
                self.check_begin(&record);
                cancelled(c"DataMoveBeingDeleted")
            }
            (Phase::Running, Course::Booking) => {
                stopped(c"DataMoveAlreadyCommitted");
                assert_eq!(self.keys(), record.range(), "a data move keeps its range");
                Ok(Finding::Booked)
            }
            (_, Course::Booking) => {
                self.check_begin(&record);
                Ok(Finding::Open)
            }
        }
    }

    fn check_begin(&self, record: &MoveRecord) {
        assert_eq!(
            record.range().begin(),
            self.keys().begin(),
            "a data move keeps its beginning"
        );
    }

    fn store(&self, transaction: &TransactionOf<M>) {
        let key = owned_by(DATA_MOVES, self.order.id);
        transaction.set(&key, &self.mover.encode_move(&self.record.borrow()));
    }

    async fn find(&self, transaction: &TransactionOf<M>) -> Result<Finding, Fault> {
        let key = owned_by(DATA_MOVES, self.order.id);
        let stored = transaction.get(&key).await?;
        match (stored, self.course) {
            (Some(value), _) => {
                self.record.replace(self.mover.decode_move(&value)?);
                self.found(transaction).await
            }
            (None, Course::Withdrawing) => Err(Fault::genuine(MOVE_KEYS_CONFLICT)),
            (None, Course::Booking) => {
                self.record.replace(MoveRecord::begun(self.order.id));
                mention_move(&self.mover, c"StartMoveKeysNewDataMove", |event| {
                    event
                        .detail(c"DataMoveRange", self.keys())
                        .detail(c"DataMoveID", self.order.id)
                });
                Ok(Finding::Open)
            }
        }
    }

    async fn attempt(&mut self, transaction: &TransactionOf<M>) -> Result<Step, Fault> {
        let mover = self.mover.clone();
        start_attempt(transaction);
        let lease = self.order.shipment.lease;
        lease.hold(&mover, transaction, Intent::Change).await?;
        match self.find(transaction).await? {
            Finding::Booked => Ok(Step::AlreadyBooked),
            Finding::Open => self.book(transaction).await,
        }
    }

    async fn book(&mut self, transaction: &TransactionOf<M>) -> Result<Step, Fault> {
        let mover = self.mover.clone();
        let whole_range = self.keys().clone();
        self.twins
            .load(&mover, transaction, Dialect::Native)
            .await?;
        let team = self.order.shipment.team.clone();
        let listed = listings(transaction, team.iter().copied()).await?;
        listed
            .iter()
            .all(Option::is_some)
            .then_some(())
            .ok_or(Fault::genuine(SERVER_REMOVED))?;
        let begin = match self.record.borrow().ranges.first() {
            Some(range) => range.end().clone(),
            None => whole_range.begin().clone(),
        };
        let mut keys = whole_range.since(&begin);
        if !keys.is_empty() {
            let shards = shards(&mover, transaction, &keys).await?;
            for shard in &shards {
                self.take(transaction, shard).await?;
            }
            let regions: Vec<Region> = shards.into_iter().map(|shard| shard.region).collect();
            keys = covered(&regions);
            self.assignments = team
                .iter()
                .map(|server| self.assignment(transaction, *server, &keys))
                .collect();
            let mut record = self.record.borrow_mut();
            record.ranges = vec![span(whole_range.begin(), keys.end())];
            record.destinations.extend(team.iter());
        }
        let complete = keys.end() == whole_range.end();
        match complete {
            true => {
                self.record.borrow_mut().phase = Phase::Running;
                self.trace_record(c"StartMoveShardsDataMoveComplete", |event| {
                    event.detail(c"DataMove", self.spelled())
                });
            }
            false => {
                self.record.borrow_mut().phase = Phase::Prepare;
                self.trace_record(c"StartMoveShardsDataMovePartial", |event| {
                    event
                        .detail(c"CurrentRange", &keys)
                        .detail(c"DataMoveRange", &whole_range)
                        .detail(c"NewDataMoveMetaData", self.spelled())
                });
            }
        }
        self.store(transaction);
        all_succeed(&self.assignments).await?;
        transaction.commit().await?;
        self.trace_record(c"DataMoveMetaDataCommit", |event| {
            event
                .detail(c"DataMoveKey", owned_by(DATA_MOVES, self.order.id))
                .detail(c"CommitVersion", transaction.committed_version().0)
                .detail(c"DeltaRange", spell_range(&keys))
                .detail(c"Range", spell_ranges(&self.record.borrow().ranges))
                .detail(c"DataMove", self.spelled())
        });
        self.record.replace(MoveRecord::begun(Id::NONE));
        match complete {
            true => {
                if mover.rules().audits_after.is_on() {
                    let auditor = self.auditor("startMoveShards_postcheck");
                    auditor.after(&whole_range).await?;
                }
                Ok(Step::Booked)
            }
            false => Ok(Step::Partial),
        }
    }

    fn spelled(&self) -> String {
        self.record.borrow().to_string()
    }

    fn assignment(&self, transaction: &TransactionOf<M>, server: Id, keys: &KeyRange) -> Job {
        let held = Holding::for_move(self.order.id);
        let assignment = holding(transaction, server, keys, held);
        Job::start(async move { assignment.await.map(|_| ()) })
    }

    fn auditor(&self, occasion: &'static str) -> Auditor<'_, M> {
        Auditor {
            mover: &self.mover,
            record: self.order.id,
            occasion,
        }
    }

    async fn take(&mut self, transaction: &TransactionOf<M>, shard: &Shard) -> Result<(), Fault> {
        let Shard { region, placement } = shard;
        let version = transaction.read_version().await?;
        self.trace(c"StartMoveShardsProcessingShard", |event| {
            event
                .detail(c"Range", &region.keys)
                .detail(c"OldSrc", describe(&placement.sources))
                .detail(c"OldDest", describe(&placement.destinations))
                .detail(c"SrcID", placement.source_move)
                .detail(c"DestID", placement.destination_move)
                .detail(c"ReadVersion", version.0)
        });
        if self.audits.is_on() {
            let auditor = self.auditor("startMoveShards_precheck");
            auditor.before(transaction, &region.keys, placement).await?;
        }
        match placement.destination_move {
            Id::NONE => {
                self.claim(transaction, shard, version);
                Ok(())
            }
            holder => {
                assert!(
                    !placement.destinations.is_empty(),
                    "a moving range has destinations"
                );
                self.confront(transaction, &region.keys, holder).await
            }
        }
    }

    fn claim(&self, transaction: &TransactionOf<M>, shard: &Shard, version: Version) {
        let (mover, id) = (&self.mover, self.order.id);
        let Shard { region, placement } = shard;
        assert!(
            placement.destinations.is_empty(),
            "a settled range has no destinations"
        );
        let claimed = Placement {
            destinations: self.order.shipment.team.to_vec(),
            destination_move: id,
            ..placement.clone()
        };
        RegionMap::key_servers().replace(transaction, region, &claimed.encode_located());
        self.record.borrow_mut().sources.extend(&placement.sources);
        if ships_checkpoints(mover, id) {
            let checkpoint = Checkpoint {
                id: Id([mover.random_bits(), placement.source_move.first()]),
                mover: id,
                keys: region.keys.clone(),
                sources: placement.sources.clone(),
            };
            transaction.set(
                &owned_by(CHECKPOINTS, checkpoint.id),
                &mover.encode_checkpoint(&checkpoint),
            );
            self.record.borrow_mut().checkpoints.insert(checkpoint.id);
            mention_move(mover, c"InitiatedCheckpoint", |event| {
                event
                    .unnamed()
                    .detail(c"CheckpointID", checkpoint.id.to_string())
                    .detail(c"Range", &checkpoint.keys)
                    .detail(c"DataMoveID", id)
                    .detail(c"SrcServers", describe(&checkpoint.sources))
                    .detail(c"ReadVersion", version.0)
            });
        }
    }

    async fn confront(
        &mut self,
        transaction: &TransactionOf<M>,
        keys: &KeyRange,
        holder: Id,
    ) -> Result<(), Fault> {
        let (mover, id) = (self.mover.clone(), self.order.id);
        let event = |severity, kind| {
            Event::new(severity, kind)
                .detail(c"Range", keys)
                .detail(c"DataMoveID", id.to_string())
        };
        mover.report(
            event(Severity::Warning, c"StartMoveShardsDestIDExist")
                .detail(c"DestID", holder.to_string()),
        );
        match (holder, self.order.rivals) {
            (holder, _) if holder == id => {
                let kind = c"StartMoveShardsRangeAlreadyCommitted";
                mover.report(
                    Event::new(Severity::Warning, kind)
                        .detail(c"Range", keys)
                        .detail(c"DataMoveID", id),
                );
                Ok(())
            }
            (Id::ANONYMOUS_MOVE, _) => {
                clear_shard(mover, id, keys.clone()).await?;
                Err(Fault::genuine(RETRY))
            }
            (holder, Rivals::Cancelled) => {
                let kind = c"StartMoveShardsCancelConflictingDataMove";
                mover.report(
                    event(Severity::Warning, kind)
                        .detail(c"ExistingDataMoveID", holder.to_string()),
                );
                let salvage = Salvage {
                    id: holder,
                    keys: self.keys().clone(),
                    lease: self.order.shipment.lease,
                    stage: Stage::Starting,
                };
                clean_up(mover, salvage, None).await?;
                Err(Fault::genuine(RETRY))
            }
            (holder, Rivals::Respected) => {
                let stored = transaction.get(&owned_by(DATA_MOVES, holder)).await?;
                let rival = mover.decode_move(&stored.expect("a holder is recorded"))?;
                let kind = c"StartMoveShardsFoundConflictingDataMove";
                mover.report(
                    event(Severity::Alarm, kind)
                        .detail(c"ExistingDataMoveID", holder.to_string())
                        .detail(c"ExistingDataMove", rival.to_string()),
                );
                self.course = Course::Withdrawing;
                Err(Fault::genuine(RETRY))
            }
        }
    }

    async fn advance(&mut self) -> Result<Step, Fault> {
        self.assignments.clear();
        let mover = self.mover.clone();
        let (id, keys, record) = (self.order.id, self.keys().clone(), self.record.clone());
        let failure = move |fault: Fault| match fault.code {
            METADATA_CORRUPTED | RETRY => None,
            _ => Some(
                Event::new(Severity::Warning, c"StartMoveShardsError")
                    .about(id)
                    .because(fault)
                    .detail(c"DataMoveID", id)
                    .detail(c"DataMoveRange", &keys)
                    .detail(c"CurrentDataMoveMetaData", record.borrow().to_string()),
            ),
        };
        let transaction = mover.database().begin_untraced(Dialect::Native);
        self.latest = Some(transaction.clone());
        let outcome = narrated(&mover, failure, self.attempt(&transaction)).await;
        match outcome {
            Ok(step) => Ok(step),
            Err(fault) if fault.code == METADATA_CORRUPTED => Err(fault),
            Err(fault) => {
                self.audits = Switch::Off;
                match fault.code {
                    RETRY => mover.pause(PAUSE, Priority::DEFAULT_DELAY).await?,
                    _ => transaction.recover(fault).await?,
                }
                Ok(Step::Partial)
            }
        }
    }

    async fn run(&mut self) -> Result<Step, Fault> {
        let mut step = self.advance().await?;
        while let Step::Partial = step {
            step = self.advance().await?;
        }
        Ok(step)
    }
}

pub async fn book<M: Mover>(mover: M, order: Booking) -> Result<(), Fault> {
    mover.database().spend(Blank::Transaction);
    let _warning = warn_when_slow(&mover, c"StartMoveShardsTooLong", &order.shipment.team);
    let _permit = mover.permit(Stage::Starting).await?;
    let mut clerk = Clerk {
        latest: None,
        course: Course::Booking,
        audits: mover.rules().audits_before,
        twins: Twins::Unknown,
        assignments: Vec::new(),
        record: Rc::new(RefCell::new(MoveRecord::begun(Id::NONE))),
        mover: mover.clone(),
        order,
    };
    let begun = clerk.event(Severity::Info, c"StartMoveShardsBegin");
    let target = spell_ranges(std::slice::from_ref(clerk.keys()));
    mover.report(begun.detail(c"TargetRange", target));
    let ended = clerk.event(Severity::Info, c"StartMoveShardsEnd");
    let failed = clerk.event(Severity::Warning, c"StartMoveShardsError");
    let failure = |fault| Some(failed.clone().because(fault));
    if let Step::Booked = narrated(&mover, failure, clerk.run()).await? {
        mover.report(ended);
    }
    Ok(())
}
