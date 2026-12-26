use std::{cell::RefCell, collections::HashMap, convert::Infallible, ffi::CStr, rc::Rc};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::assertion::asserting;
use crustacean_runtime::{event::Event, fault::Fault, priority::Priority};
use futures::future::join;

use crate::{
    census::Part,
    identity::Id,
    metrics::Metrics,
    queue::RelocationQueue,
    team::{Side, Team},
    tuning::Switch,
    urgency::{Cause, Motive},
    world::{
        HotQuery, HotShards, InFlight, Note, Party, Proposal, Search, Selection, TeamRequest, World,
    },
};

const QUIET: f64 = 5.0;
const UNSUPPRESSED: f64 = 0.0;
const PATIENCE: u32 = 30;
const UNKNOWN_CPU: f64 = 100.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Direction {
    MountainChopper,
    ValleyFiller,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Load {
    Disk,
    Reads,
}

impl Load {
    fn is_suspended(self, setting: Option<Bytes>) -> Switch {
        let flag = match self {
            Self::Disk => 1,
            Self::Reads => 2,
        };
        match setting.as_deref() {
            Some([] | b"on") => Switch::On,
            Some([kinds, ..]) if kinds & flag != 0 => Switch::On,
            Some(_) | None => Switch::Off,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Attempt {
    Skipped,
    Moved,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Obstruction {
    Disabled,
    LimitReached,
}

#[derive(Clone)]
struct Pair<P> {
    source: P,
    destination: P,
}

struct Interruption<W: World> {
    world: W,
    direction: Direction,
    fault: Option<Fault>,
}

impl<W: World> Interruption<W> {
    fn outcome<T>(mut self, outcome: Result<T, Fault>) -> Result<T, Fault> {
        self.fault = outcome.as_ref().err().copied();
        outcome
    }
}

impl<W: World> Drop for Interruption<W> {
    fn drop(&mut self) {
        self.fault.into_iter().for_each(|fault| {
            self.world.report(
                Event::info(c"RebalanceMoveError")
                    .detail(c"MoveType", self.direction.name())
                    .then_because(fault),
            );
        });
    }
}

impl Direction {
    fn name(self) -> &'static str {
        match self {
            Self::MountainChopper => "BgDDMountainChopper",
            Self::ValleyFiller => "BgDDValleyFiller",
        }
    }

    fn sample(self) -> &'static CStr {
        match self {
            Self::MountainChopper => c"MountainChopperSample",
            Self::ValleyFiller => c"ValleyFillerSample",
        }
    }

    fn result(self, attempt: Attempt) -> &'static CStr {
        match (self, attempt) {
            (Self::MountainChopper, Attempt::Moved) => c"MountainChopperMoved",
            (Self::MountainChopper, Attempt::Skipped) => c"MountainChopperSkipped",
            (Self::ValleyFiller, Attempt::Moved) => c"ValleyFillerMoved",
            (Self::ValleyFiller, Attempt::Skipped) => c"ValleyFillerSkipped",
        }
    }
}

pub struct Balancer<W: World> {
    queue: Rc<RelocationQueue<W>>,
    collection: usize,
    motive: Motive,
    direction: Direction,
    load: Load,
    interval: f64,
    skips: u32,
    checked: f64,
    suspended: Switch,
    latest: RefCell<Option<Pair<W::Party>>>,
}

impl<W: World> Balancer<W> {
    pub fn new(queue: Rc<RelocationQueue<W>>, collection: usize, motive: Motive) -> Self {
        let (direction, load) = match motive {
            Motive::RebalanceOverutilizedTeam => (Direction::MountainChopper, Load::Disk),
            Motive::RebalanceReadOverutilizedTeam => (Direction::MountainChopper, Load::Reads),
            Motive::RebalanceReadUnderutilizedTeam => (Direction::ValleyFiller, Load::Reads),
            _ => (Direction::ValleyFiller, Load::Disk),
        };
        Self {
            queue,
            collection,
            motive,
            direction,
            load,
            interval: 0.0,
            skips: 0,
            checked: 0.0,
            suspended: Switch::Off,
            latest: RefCell::default(),
        }
    }

    pub async fn balance(mut self) -> Result<(), Fault> {
        self.balance_forever().await.map(|never| match never {})
    }

    async fn balance_forever(&mut self) -> Result<Infallible, Fault> {
        loop {
            self.queue
                .world
                .pause(self.interval, Priority::DATA_DISTRIBUTION_LAUNCH)
                .await?;
            self.take_turn().await?;
        }
    }

    fn interruption(&self) -> Interruption<W> {
        Interruption {
            world: self.queue.world.clone(),
            direction: self.direction,
            fault: Some(Fault::CANCELLED),
        }
    }

    async fn take_turn(&mut self) -> Result<(), Fault> {
        let queue = self.queue.clone();
        let tuning = queue.world.tuning();
        if queue.world.now() - self.checked > tuning.switch_interval {
            let interruption = self.interruption();
            let setting = asserting(queue.world.suspended_balancing()).await;
            self.suspended = self.load.is_suspended(interruption.outcome(setting)?);
            self.checked = queue.world.now();
        }
        let moving = queue.tally.with_motive(self.motive);
        match (self.suspended, moving >= i64::from(tuning.balancing_moves)) {
            (Switch::On, _) => {
                self.interval = self.interval.max(tuning.switch_interval);
                self.report_pause(Obstruction::Disabled);
                Ok(())
            }
            (Switch::Off, true) => {
                self.interval = (self.interval * 2.0).min(tuning.longest_balancing_interval);
                self.report_pause(Obstruction::LimitReached);
                Ok(())
            }
            (Switch::Off, false) => {
                self.interval = (self.interval / 2.0).max(tuning.shortest_balancing_interval);
                self.try_move().await
            }
        }
    }

    async fn try_move(&mut self) -> Result<(), Fault> {
        let world = self.queue.world.clone();
        let mut note = world.note(self.direction.sample(), UNSUPPRESSED);
        let interruption = self.interruption();
        let outcome = asserting(self.attempt(&mut note)).await;
        let attempt = interruption.outcome(outcome)?;
        note.add(c"Moved", (attempt as i64).into());
        drop(note);
        match attempt {
            Attempt::Moved => self.skips = 0,
            Attempt::Skipped => {
                self.skips += 1;
                if self.skips > PATIENCE {
                    self.interval = world.tuning().longest_balancing_interval;
                }
            }
        }
        let mut result = world.note(self.direction.result(attempt), QUIET);
        let queued = self.queue.tally.with_motive(self.motive);
        result.add(c"QueuedRelocations", queued.into());
        if attempt == Attempt::Skipped {
            result.add(c"ResetCount", i64::from(self.skips).into());
        }
        result.add(c"PollingInterval", self.interval.into());
        Ok(())
    }

    async fn attempt(&self, note: &mut W::Note) -> Result<Attempt, Fault> {
        match (self.find_pair(note).await?, self.load) {
            (None, _) => Ok(Attempt::Skipped),
            (Some(pair), Load::Disk) => self.move_data(&pair, note).await,
            (Some(pair), Load::Reads) => self.move_reads(&pair, note).await,
        }
    }

    fn report_pause(&self, obstruction: Obstruction) {
        let mut note = self.queue.world.note(c"DDRebalancePaused", QUIET);
        note.add(c"MoveType", self.direction.name().into());
        match obstruction {
            Obstruction::Disabled => note.add(c"Reason", "Disabled".into()),
            Obstruction::LimitReached => {
                let queued = self.queue.tally.with_motive(self.motive);
                note.add(c"Reason", "DataMoveLimitReached".into());
                note.add(c"QueuedRelocations", queued.into());
                note.add(c"PollingInterval", self.interval.into());
            }
        }
    }

    async fn find_pair(&self, note: &mut W::Note) -> Result<Option<Pair<W::Party>>, Fault> {
        let (source_selection, destination_selection) = match self.direction {
            Direction::MountainChopper => (Selection::TrueBest, Selection::Any),
            Direction::ValleyFiller => (Selection::Any, Selection::TrueBest),
        };
        let balancing_reads = match self.load {
            Load::Reads => Switch::On,
            Load::Disk => Switch::Off,
        };
        let source = Search {
            selection: source_selection,
            least_filled: Switch::Off,
            least_read: Switch::Off,
            holding_shards: Switch::On,
            within_shard_limit: Switch::Off,
            balancing_reads,
            storage_queue_aware: Switch::Off,
            best_if_moved_out: Switch::Off,
            penalty: 1.0,
            keys: None,
            sources: Rc::from([]),
            complete_sources: Rc::from([]),
        };
        let destination = Search {
            selection: destination_selection,
            least_filled: Switch::On,
            least_read: self
                .queue
                .world
                .tuning()
                .prefer_idle_readers
                .or(balancing_reads),
            holding_shards: Switch::Off,
            ..source.clone()
        };
        let search = self.find(destination, c"DestTeam", note);
        let (destination, _) = join(search, async { self.latest.take() }).await;
        let destination = destination?;
        let source = match destination {
            None => None,
            Some(_) => self.find(source, c"SourceTeam", note).await?,
        };
        let pair = source.zip(destination).map(|(source, destination)| Pair {
            source,
            destination,
        });
        self.latest.replace(pair.clone());
        Ok(pair)
    }

    async fn find(
        &self,
        search: Search,
        name: &'static CStr,
        note: &mut W::Note,
    ) -> Result<Option<W::Party>, Fault> {
        let found = self
            .queue
            .world
            .find_team(self.collection, &TeamRequest::Search(search))
            .await?
            .map(|candidate| candidate.party);
        let description = found
            .as_ref()
            .map_or_else(|| "[not set]".to_owned(), Party::description);
        note.add(name, description.into());
        Ok(found)
    }

    async fn move_data(&self, pair: &Pair<W::Party>, note: &mut W::Note) -> Result<Attempt, Fault> {
        match self.queue.world.is_hurried() {
            true => {
                note.add(c"CancelingDueToSimulationSpeedup", 1_i64.into());
                Ok(Attempt::Skipped)
            }
            false => {
                let average = self.queue.world.average_shard_bytes().await?;
                let shards = self.shards_of(&pair.source);
                note.add(c"AverageShardBytes", average.into());
                note.add(c"ShardsInSource", shards.len().into());
                match shards.is_empty() {
                    true => Ok(skipped(note, "NoShardOnSource")),
                    false => {
                        let largest = self.sample(&shards, average).await?;
                        Ok(self.offer_data(pair, largest, note))
                    }
                }
            }
        }
    }

    async fn sample(
        &self,
        shards: &[KeyRange],
        average: i64,
    ) -> Result<Option<(KeyRange, Metrics)>, Fault> {
        let world = &self.queue.world;
        let mut largest: Option<(KeyRange, Metrics)> = None;
        let mut attempts = 0;
        while attempts < world.tuning().balancing_attempts
            && largest
                .as_ref()
                .is_none_or(|(_, metrics)| metrics.bytes <= average)
        {
            let shard = &shards[world.between(0..shards.len() as i64) as usize];
            let metrics = world.metrics(shard).await?;
            let bytes = largest.as_ref().map_or(0, |(_, metrics)| metrics.bytes);
            if metrics.bytes > bytes {
                largest = Some((shard.clone(), metrics));
            }
            attempts += 1;
        }
        Ok(largest)
    }

    fn offer_data(
        &self,
        pair: &Pair<W::Party>,
        largest: Option<(KeyRange, Metrics)>,
        note: &mut W::Note,
    ) -> Attempt {
        let bytes = largest.as_ref().map_or(0, |(_, metrics)| metrics.bytes);
        let source = pair.source.load_bytes(InFlight::Ignored);
        let destination = pair.destination.load_bytes(InFlight::Counted);
        let least = self.queue.world.tuning().minimum_shard_bytes.max(bytes);
        let similar = source - destination <= 3 * least;
        note.add(c"SourceBytes", source.into());
        note.add(c"DestBytes", destination.into());
        note.add(c"ShardBytes", bytes.into());
        note.add(c"SourceAndDestTooSimilar", i64::from(similar).into());
        match (similar, largest) {
            (true, _) => skipped(note, "TeamTooSimilar"),
            (false, None) => skipped(note, "ShardZeroSize"),
            (false, Some((shard, _))) => {
                self.propose(&pair.source, &shard, Cause::RebalanceDisk, note)
            }
        }
    }

    async fn move_reads(
        &self,
        pair: &Pair<W::Party>,
        note: &mut W::Note,
    ) -> Result<Attempt, Fault> {
        let world = &self.queue.world;
        match world.is_hurried() {
            true => {
                note.add(c"CancelingDueToSimulationSpeedup", 1_i64.into());
                Ok(Attempt::Skipped)
            }
            false => {
                let shards = self.shards_of(&pair.source);
                note.add(c"ShardsInSource", shards.len().into());
                match self.query(pair, shards, note) {
                    Err(reason) => Ok(skipped(note, reason)),
                    Ok(query) => {
                        let processors = world.processors();
                        let hottest = world.hottest(&query).await?;
                        let usage: HashMap<Id, f64> = processors
                            .await?
                            .into_iter()
                            .map(|cpu| (cpu.server, cpu.usage))
                            .collect();
                        Ok(self.offer_reads(pair, hottest, &usage, note))
                    }
                }
            }
        }
    }

    fn query(
        &self,
        pair: &Pair<W::Party>,
        shards: Vec<KeyRange>,
        note: &mut W::Note,
    ) -> Result<HotQuery, &'static str> {
        let tuning = self.queue.world.tuning();
        let count = shards.len();
        (count > 1).then_some(()).ok_or("NoShardOnSource")?;
        let throttled = self.queue.is_throttled(&pair.source.servers());
        (!throttled).then_some(()).ok_or("SourceTeamThrottle")?;
        let source = pair.source.read_load(InFlight::Ignored);
        let destination = pair.destination.read_load(InFlight::Counted);
        note.add(c"SrcReadBandwidth", source.into());
        note.add(c"DestReadBandwidth", destination.into());
        let imbalanced = (1.0 - tuning.read_difference) * source > destination;
        imbalanced.then_some(()).ok_or("TeamTooSimilar")?;
        Ok(HotQuery {
            count: ((0.1 * count as f64) as i32).min(tuning.hot_shards).max(1),
            most_reads: (source - destination) * tuning.read_shard_fraction,
            least_reads: (source / count as f64).min(tuning.least_shard_reads),
            shards,
        })
    }

    fn offer_reads(
        &self,
        pair: &Pair<W::Party>,
        hottest: HotShards,
        usage: &HashMap<Id, f64>,
        note: &mut W::Note,
    ) -> Attempt {
        let world = &self.queue.world;
        let worst = worst_cpu(&pair.source.servers(), usage);
        match worst < world.tuning().least_cpu {
            true => {
                let attempt = skipped(note, "LowReadLoad");
                note.add(c"WorstSrcCpu", worst.into());
                attempt
            }
            false => {
                let mut shards = hottest.shards;
                let count = shards.len();
                (0..count).for_each(|place| {
                    let other = world.between(place as i64..count as i64);
                    shards.swap(place, other as usize);
                });
                note.add(c"MinReadLoad", hottest.least_reads.into());
                note.add(c"MaxReadLoad", hottest.most_reads.into());
                match shards.first() {
                    None => skipped(note, "NoEligibleShards"),
                    Some(shard) => {
                        note.add(c"ShardReadBandwidth", shard.metrics.bytes_read.into());
                        note.add(c"ShardReadOps", shard.metrics.reads.into());
                        self.propose(&pair.source, &shard.keys, Cause::RebalanceRead, note)
                    }
                }
            }
        }
    }

    fn propose(
        &self,
        source: &W::Party,
        shard: &KeyRange,
        cause: Cause,
        note: &mut W::Note,
    ) -> Attempt {
        let world = &self.queue.world;
        match self.shards_of(source).contains(shard) {
            false => skipped(note, "ShardNotPresent"),
            true => {
                let trace = world.random_id();
                world.propose(Proposal {
                    keys: shard,
                    motive: self.motive,
                    cause,
                    trace,
                });
                note.add(c"TraceId", trace.into());
                let servers = source.servers();
                if cause == Cause::RebalanceRead {
                    self.queue.used_as_sources(&servers);
                }
                self.queue
                    .census
                    .borrow_mut()
                    .count(&servers, cause, Part::ProposedSource);
                Attempt::Moved
            }
        }
    }

    fn shards_of(&self, party: &W::Party) -> Vec<KeyRange> {
        let side = match self.collection {
            0 => Side::Primary,
            _ => Side::Remote,
        };
        self.queue
            .world
            .shards_of(&Team::assembled(&party.servers(), side))
    }
}

fn skipped(note: &mut impl Note, reason: &'static str) -> Attempt {
    note.add(c"SkipReason", reason.into());
    Attempt::Skipped
}

fn worst_cpu(servers: &[Id], usage: &HashMap<Id, f64>) -> f64 {
    servers
        .iter()
        .try_fold(0.0, |worst: f64, server| {
            usage
                .get(server)
                .map(|cpu| worst.max(*cpu))
                .ok_or(worst.max(UNKNOWN_CPU))
        })
        .unwrap_or_else(|busiest| busiest)
}
