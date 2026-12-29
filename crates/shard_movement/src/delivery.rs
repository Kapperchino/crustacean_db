use std::ffi::CStr;

use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::Host,
    priority::Priority,
};
use futures::TryFutureExt;

use crate::{
    arrivals::Arrivals,
    audit::Auditor,
    booking::Booking,
    database::{Blank, Database, Dialect, Retrying, Transaction},
    identity::{Id, describe},
    keyspace::{DATA_MOVES, owned_by},
    lease::Intent,
    mover::{
        Mover, Stage, listings, mention_move, narrated, start_attempt, tag_book, warn_when_slow,
    },
    partition::span,
    placement::{Holding, Placement},
    queue::whole,
    reasons::{METADATA_CORRUPTED, MOVE_CANCELLED, MOVE_KEYS_CONFLICT, RETRY},
    records::{MoveRecord, Phase},
    region_map::{Region, RegionMap, covered, uniform},
    salvage::{Shard, delete_checkpoints},
    settlement::{complete_sources, newcomers},
    transfer::holding,
    tuning::Switch,
};

const PAUSE: f64 = 1.0;

type TransactionOf<M> = <<M as Mover>::Database as Database>::Transaction;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Course {
    Delivering,
    Withdrawing,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum TwinWatch {
    Unready,
    Overdue { since: f64 },
    Skipped,
}

enum Step {
    Waiting,
    Delivered,
    AlreadyDelivered,
}

fn describe_shard(event: Event, region: &Region, placement: &Placement) -> Event {
    event
        .detail(c"Range", &region.keys)
        .detail(c"SrcID", placement.source_move)
        .detail(c"Src", describe(&placement.sources))
        .detail(c"DestID", placement.destination_move)
        .detail(c"Dest", describe(&placement.destinations))
}

struct Courier<M: Mover> {
    latest: Option<TransactionOf<M>>,
    mover: M,
    order: Booking,
    permit: Option<M::Permit>,
    course: Course,
    audits: Switch,
    twins: TwinWatch,
    arrivals: Arrivals<M::Server>,
    retries: u32,
}

impl<M: Mover> Courier<M> {
    fn event(&self, severity: Severity, kind: &'static CStr) -> Event {
        Event::new(severity, kind).detail(c"DataMoveID", self.order.id)
    }

    fn trace(&self, kind: &'static CStr, describe: impl FnOnce(Event) -> Event) {
        let id = self.order.id;
        mention_move(&self.mover, kind, |event| {
            describe(event.detail(c"DataMoveID", id))
        });
    }

    fn auditor(&self, occasion: &'static str) -> Auditor<'_, M> {
        Auditor {
            mover: &self.mover,
            record: self.order.id,
            occasion,
        }
    }

    async fn attempt(&mut self, transaction: &TransactionOf<M>) -> Result<Step, Fault> {
        let mover = self.mover.clone();
        start_attempt(transaction);
        let lease = self.order.shipment.lease;
        lease.hold(&mover, transaction, Intent::Change).await?;
        let key = owned_by(DATA_MOVES, self.order.id);
        match transaction.get(&key).await? {
            None => {
                let kind = c"FinishMoveShardsDataMoveDeleted";
                mover.report(self.event(Severity::Warning, kind));
                self.check_delivered().await?;
                Ok(Step::AlreadyDelivered)
            }
            Some(value) => {
                let record = mover.decode_move(&value)?;
                self.trace(c"FinishMoveShardsFoundDataMove", |event| {
                    event.detail(c"DataMove", record.to_string())
                });
                self.found(transaction, record).await
            }
        }
    }

    async fn found(
        &mut self,
        transaction: &TransactionOf<M>,
        record: MoveRecord,
    ) -> Result<Step, Fault> {
        match (self.course, record.phase) {
            (Course::Withdrawing, _) => {
                let withdrawn = MoveRecord {
                    phase: Phase::Deleting,
                    ..record
                };
                let key = owned_by(DATA_MOVES, self.order.id);
                transaction.set(&key, &self.mover.encode_move(&withdrawn));
                transaction.commit().await?;
                Err(Fault::genuine(MOVE_KEYS_CONFLICT))
            }
            (Course::Delivering, Phase::Deleting) => {
                let kind = c"FinishMoveShardsDataMoveDeleting";
                self.mover.report(self.event(Severity::Warning, kind));
                Err(Fault::genuine(MOVE_CANCELLED))
            }
            (Course::Delivering, phase) => {
                assert_eq!(phase, Phase::Running, "a booked data move is running");
                self.deliver(transaction, record).await
            }
        }
    }

    async fn deliver(
        &mut self,
        transaction: &TransactionOf<M>,
        record: MoveRecord,
    ) -> Result<Step, Fault> {
        let mover = self.mover.clone();
        let team: Vec<Id> = record.destinations.iter().copied().collect();
        let book = tag_book(&mover, transaction).await?;
        let regions = RegionMap::key_servers()
            .read(transaction, record.range(), mover.rules().shard_portion())
            .await?;
        let keys = covered(&regions);
        assert!(!keys.is_empty(), "a data move covers keys");
        let mut placements: Vec<Placement> = Vec::with_capacity(regions.len());
        for region in regions {
            let shard = Shard {
                placement: book.decode(&region.value)?,
                region,
            };
            self.inspect(transaction, &shard, &team).await?;
            placements.push(shard.placement);
        }
        self.arrivals = Arrivals::default();
        let awaited = newcomers(&team, &complete_sources(&placements), &self.order.shipment);
        let listed = listings(transaction, awaited.iter().copied()).await?;
        self.permit = None;
        let servers = listed
            .iter()
            .map(|listing| {
                let listing = listing.as_ref().ok_or(Fault::genuine(RETRY))?;
                mover.server(listing)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let version = transaction.read_version().await?;
        self.await_arrivals(servers, &awaited, &keys, version)
            .await?;
        match Arrivals::ready(&self.arrivals.servers).len() == awaited.len() {
            true => {
                let servers = placements.iter().flat_map(|placement| {
                    [&placement.sources, &placement.destinations]
                        .into_iter()
                        .flatten()
                });
                let servers = mover.hashed_order(&servers.copied().collect::<Vec<_>>());
                self.record(transaction, record, &servers, &keys).await
            }
            false => {
                transaction.reset();
                Ok(Step::Waiting)
            }
        }
    }

    async fn inspect(
        &mut self,
        transaction: &TransactionOf<M>,
        Shard { region, placement }: &Shard,
        team: &[Id],
    ) -> Result<(), Fault> {
        mention_move(&self.mover, c"FinishMoveShardsProcessingShard", |event| {
            describe_shard(event, region, placement)
        });
        match placement.destination_move == self.order.id {
            false => {
                let kind = c"FinishMoveShardsInconsistentIDs";
                self.mover.report(
                    self.event(Severity::Alarm, kind)
                        .detail(c"ExistingShardID", placement.destination_move),
                );
                self.course = Course::Withdrawing;
                Err(Fault::genuine(RETRY))
            }
            true => {
                if self.audits.is_on() {
                    let auditor = self.auditor("finishMoveShards_precheck");
                    auditor.before(transaction, &region.keys, placement).await?;
                }
                let mut destinations = placement.destinations.clone();
                destinations.sort_unstable();
                assert_eq!(team, destinations, "a data move has one destination team");
                Ok(())
            }
        }
    }

    async fn await_arrivals(
        &mut self,
        servers: Vec<M::Server>,
        awaited: &[Id],
        keys: &KeyRange,
        version: Version,
    ) -> Result<(), Fault> {
        let mover = self.mover.clone();
        let awaits_twins = self.twins != TwinWatch::Skipped;
        self.arrivals = Arrivals::expect(&mover, servers, keys, version, |_| awaits_twins);
        self.trace(c"FinishMoveShardsWaitingServers", |event| {
            event.detail(c"NewDestinations", describe(awaited))
        });
        self.arrivals.settle(&mover).await?;
        self.watch_twins(awaited);
        self.trace(c"FinishMoveShardsWaitedServers", |event| {
            self.describe_arrivals(event, awaited)
        });
        Ok(())
    }

    fn describe_arrivals(&self, event: Event, awaited: &[Id]) -> Event {
        event
            .detail(
                c"ReadyServers",
                describe(&Arrivals::ready(&self.arrivals.servers)),
            )
            .detail(c"NewDestinations", describe(awaited))
            .detail(c"ReadyTSS", Arrivals::ready(&self.arrivals.twins).len())
    }

    fn watch_twins(&mut self, awaited: &[Id]) {
        let now = self.mover.now();
        let ready = Arrivals::ready(&self.arrivals.servers).len() == awaited.len();
        let late = self.arrivals.twins.iter().any(|twin| !twin.is_ready());
        self.twins = match self.twins {
            TwinWatch::Unready if ready => TwinWatch::Overdue { since: now },
            watch => watch,
        };
        let patience = self.mover.rules().twin_patience;
        let is_due = |since: f64| now - since >= patience;
        let lacks_twins = ready && late;
        match self.twins {
            TwinWatch::Overdue { since } if lacks_twins && is_due(since) => {
                self.twins = TwinWatch::Skipped;
                let event = self.event(Severity::Alarm, c"FinishMoveShardsSkipTSS");
                let twins = Arrivals::everyone(&self.arrivals.twins);
                self.mover.report(
                    self.describe_arrivals(event.unnamed(), awaited)
                        .detail(c"TSSInfo", describe(&twins))
                        .detail(c"SSReadyTime", since),
                );
            }
            _ => {}
        }
    }

    async fn record(
        &self,
        transaction: &TransactionOf<M>,
        record: MoveRecord,
        servers: &[Id],
        keys: &KeyRange,
    ) -> Result<Step, Fault> {
        let (mover, id) = (&self.mover, self.order.id);
        let team: Vec<Id> = record.destinations.iter().copied().collect();
        let delivered = Placement::settled(team, id);
        let placed = RegionMap::key_servers().assign(
            transaction.clone(),
            keys.clone(),
            whole(),
            uniform(keys, delivered.encode_located()),
        );
        let placed = Eventual::launch(placed.map_ok(drop));
        let holdings = servers.iter().map(|server| {
            let held = match delivered.sources.contains(server) {
                true => Holding::for_move(id),
                false => Holding::Nothing,
            };
            let assigned = Eventual::launch(holding(transaction, *server, keys, held).map_ok(drop));
            mention_move(mover, c"FinishMoveShardsSetServerKeyRange", |event| {
                event
                    .about(id)
                    .detail(c"StorageServerID", *server)
                    .detail(c"KeyRange", keys)
                    .detail(c"ShardID", held.mover())
            });
            assigned
        });
        let assignments: Vec<_> = std::iter::once(placed).chain(holdings).collect();
        Eventual::all(assignments).await?;
        let whole_range = record.range().clone();
        let key = owned_by(DATA_MOVES, id);
        let step = match keys.end() == whole_range.end() {
            true => {
                delete_checkpoints(mover, transaction, &record).await?;
                transaction.clear(&KeyRange::single(key));
                mention_move(mover, c"FinishMoveShardsDeleteMetaData", |event| {
                    event.about(id).detail(c"DataMove", record.to_string())
                });
                Step::Delivered
            }
            false => {
                mover.report(
                    self.event(Severity::Info, c"FinishMoveShardsPartialComplete")
                        .about(id)
                        .detail(c"CurrentRange", keys)
                        .detail(c"NewDataMoveMetaData", record.to_string()),
                );
                let rest = MoveRecord {
                    ranges: vec![span(keys.end(), whole_range.end())],
                    ..record
                };
                transaction.set(&key, &mover.encode_move(&rest));
                Step::Waiting
            }
        };
        transaction.commit().await?;
        match step {
            Step::Delivered if mover.rules().audits_after.is_on() => {
                let auditor = Auditor {
                    record: mover.trace(),
                    ..self.auditor("finishMoveShards_postcheck")
                };
                auditor.after(&whole_range).await?;
            }
            _ => {}
        }
        Ok(step)
    }

    async fn check_delivered(&self) -> Result<(), Fault> {
        let failure = |fault| {
            let event = Event::new(Severity::Debug, c"CheckDataMoveCompleteError");
            Some(event.because(fault))
        };
        narrated(&self.mover, failure, self.look_through()).await
    }

    async fn look_through(&self) -> Result<(), Fault> {
        let transaction = self.mover.database().begin(Dialect::ReadsItsWrites);
        let mut rest = self.order.shipment.keys.clone();
        while !rest.is_empty() {
            let seen = self.look_at(&transaction, &rest);
            match Retrying::on(&transaction).settle(seen).await {
                Ok(seen) => rest = rest.since(seen.end()),
                Err(fault) => transaction.recover(fault).await?,
            }
        }
        Ok(())
    }

    async fn look_at(
        &self,
        transaction: &TransactionOf<M>,
        keys: &KeyRange,
    ) -> Result<KeyRange, Fault> {
        let mover = &self.mover;
        start_attempt(transaction);
        let regions = RegionMap::key_servers()
            .read(transaction, keys, mover.rules().shard_portion())
            .await?;
        let book = tag_book(mover, transaction).await?;
        let placements = regions.iter().map(|region| book.decode(&region.value));
        let placements: Vec<Placement> = placements.collect::<Result<_, _>>()?;
        let is_delivered = |(region, placement): (&Region, &Placement)| {
            let kind = c"CheckDataMoveCompleteShard";
            mover.mention(Event::new(Severity::Verbose, kind), |event| {
                describe_shard(event, region, placement)
            });
            placement.destinations.is_empty() && placement.source_move == self.order.id
        };
        match regions.iter().zip(&placements).all(is_delivered) {
            true => Ok(covered(&regions)),
            false => Err(Fault::genuine(MOVE_CANCELLED)),
        }
    }

    async fn advance(&mut self) -> Result<Step, Fault> {
        let mover = self.mover.clone();
        let failed = self.event(Severity::Warning, c"TryFinishMoveShardsError");
        let failure = move |fault| Some(failed.clone().because(fault));
        let transaction = mover.database().begin_untraced(Dialect::Native);
        self.latest = Some(transaction.clone());
        let outcome = narrated(&mover, failure, self.attempt(&transaction)).await;
        match outcome {
            Ok(step) => Ok(step),
            Err(fault) => {
                match fault.code {
                    METADATA_CORRUPTED => Err(fault)?,
                    RETRY => {
                        self.audits = Switch::Off;
                        self.retries += 1;
                        mover.pause(PAUSE, Priority::DEFAULT_DELAY).await?;
                    }
                    _ => {
                        self.audits = Switch::Off;
                        transaction.recover(fault).await?;
                        self.retries += 1;
                        self.complain(fault);
                    }
                }
                Ok(Step::Waiting)
            }
        }
    }

    fn complain(&self, fault: Fault) {
        let severity = match self.retries {
            20 => Some(Severity::Alarm),
            retries if retries % 10 == 0 => Some(Severity::Warning),
            _ => None,
        };
        severity.into_iter().for_each(|severity| {
            let kind = c"RelocateShard_FinishMoveShardsRetrying";
            self.mover.report(self.event(severity, kind).because(fault));
        });
    }

    async fn run(&mut self) -> Result<Step, Fault> {
        let mut step = self.advance().await?;
        while let Step::Waiting = step {
            step = self.advance().await?;
        }
        Ok(step)
    }
}

pub async fn deliver<M: Mover>(mover: M, order: Booking) -> Result<(), Fault> {
    mover.database().spend(Blank::Transaction);
    let team = &order.shipment.team;
    let _warning = warn_when_slow(&mover, c"FinishMoveShardsTooLong", team);
    let permit = mover.permit(Stage::Finishing).await?;
    assert!(!team.is_empty(), "a move has destinations");
    let mut courier = Courier {
        latest: None,
        permit: Some(permit),
        course: Course::Delivering,
        audits: mover.rules().audits_before,
        twins: TwinWatch::Unready,
        arrivals: Arrivals::default(),
        retries: 0,
        mover: mover.clone(),
        order,
    };
    courier.trace(c"FinishMoveShardsBegin", |event| {
        event.detail(c"TargetRange", &courier.order.shipment.keys)
    });
    let ended = courier.event(Severity::Info, c"FinishMoveShardsEnd");
    let failed = Event::new(Severity::Warning, c"FinishMoveShardsError");
    let failure = |fault| Some(failed.clone().because(fault));
    if let Step::Delivered = narrated(&mover, failure, courier.run()).await? {
        mover.report(ended);
    }
    Ok(())
}
