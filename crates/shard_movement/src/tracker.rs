use std::{
    cell::{Cell, RefCell},
    future::Future,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Repetition, Value},
    fault::Fault,
    last_first::{LastFirst, gathered},
    priority::Priority,
    promise::Promise,
    tasks::TaskId,
    trigger::Watched,
};

use crate::{
    channel::Channel,
    cuts::{Cut, Knowledge, Piece},
    identity::Id,
    jobs::{Crew, Job},
    measurement::{Dial, Gauge, Measurement},
    merging::{Direction, Merger, Neighbour, Surroundings},
    partition::{Partition, span},
    queue::whole,
    reports::{NOTHING, printable, range_event},
    team::{Side, Team},
    territory::{Novelty, ShardTasks, Territory, Wish},
    tuning::Switch,
    urgency::{Cause, Motive},
    watcher::Watcher,
};

const SYSTEM: &[u8] = b"\xff";

pub struct Division {
    pub shard: KeyRange,
    pub points: Vec<Bytes>,
    pub bytes: i64,
    pub cause: Cause,
}

pub struct Relief {
    pub server: Id,
    pub teams: Vec<Team>,
    pub side: Side,
}

struct Newcomer {
    is_system: bool,
    size: Job<i64>,
}

pub struct ShardTracker<T: Territory> {
    pub territory: T,
    pub database_bytes: Watched<i64>,
    pub hot: Channel<KeyRange>,
    pub crew: Crew,
    pub failure: Promise<()>,
    system_bytes: Cell<i64>,
    shards: RefCell<Partition<Option<Gauge>>>,
    resizing: RefCell<Option<Job>>,
}

impl<T: Territory> ShardTracker<T> {
    pub fn new(territory: T) -> Rc<Self> {
        Rc::new(Self {
            territory,
            database_bytes: Watched::new(0),
            hot: Channel::default(),
            crew: Crew::default(),
            failure: Promise::default(),
            system_bytes: Cell::new(0),
            shards: RefCell::new(Partition::new(&whole(), None)),
            resizing: RefCell::default(),
        })
    }

    pub fn enlist(self: &Rc<Self>, work: impl Future<Output = Result<(), Fault>> + 'static) {
        let tracker = Rc::downgrade(self);
        self.crew.start(async move {
            let outcome = asserting(work).await;
            if outcome.is_err() {
                tracker
                    .upgrade()
                    .into_iter()
                    .for_each(|tracker| tracker.failure.settle(outcome));
            }
            Ok(())
        });
    }

    pub fn shard_count(&self) -> usize {
        self.shards.borrow().len()
    }

    pub fn system_bytes(&self) -> i64 {
        self.system_bytes.get()
    }

    pub fn grow(&self, bytes: i64) {
        self.database_bytes.set(self.database_bytes.get() + bytes);
    }

    pub fn grow_system(&self, keys: &KeyRange, bytes: i64) {
        if is_system(keys) {
            self.system_bytes.set(self.system_bytes.get() + bytes);
        }
    }

    pub fn has_partner(&self, shard: &KeyRange) -> bool {
        [Direction::Forward, Direction::Backward]
            .into_iter()
            .filter(|direction| !direction.is_edge(shard))
            .any(|direction| self.can_join(shard, &self.next(shard, direction).keys, direction))
    }

    pub fn dismiss(&self) {
        self.crew.dismiss();
        self.resizing.take();
    }

    pub fn average_shard_bytes(&self) -> i64 {
        let size = self.territory.shard_size();
        (size.expect("the shard size is known") as f64 / 2.0) as i64
    }

    pub fn gauges_within(&self, keys: &KeyRange) -> Vec<Neighbour> {
        self.shards
            .borrow()
            .intersecting(keys)
            .filter_map(|segment| {
                segment.value.as_ref().map(|gauge| Neighbour {
                    keys: segment.range(),
                    gauge: gauge.clone(),
                })
            })
            .collect()
    }

    pub fn gauges_from(&self, keys: &KeyRange) -> Vec<Neighbour> {
        self.gauges_within(keys)
            .into_iter()
            .filter(|shard| shard.keys.begin() >= keys.begin())
            .collect()
    }

    pub fn restart(self: &Rc<Self>, keys: &KeyRange, known: Option<Measurement>, novelty: Novelty) {
        let affected = self.shards.borrow().affected(keys);
        assert!(
            known.is_none() || affected.len() == 1,
            "a measured shard replaces whole shards"
        );
        affected
            .into_iter()
            .filter(|shard| shard.begin() == keys.begin() || self.is_tracked(shard.begin()))
            .for_each(|shard| self.track(shard, known, novelty));
    }

    pub fn divide(self: &Rc<Self>, division: Division) {
        let Division {
            shard,
            points,
            bytes,
            cause,
        } = division;
        let parts: Vec<KeyRange> = points
            .windows(2)
            .map(|ends| span(&ends[0], &ends[1]))
            .collect();
        assert!(parts.len() > 1, "a divided shard has several parts");
        let kept = self.territory.between(0..parts.len() as i64) as usize;
        self.territory.report(
            Event::info(c"ExecutingShardSplit")
                .unnamed()
                .repeated(Repetition::TwicePerSecond)
                .detail(c"Splitting", describe_split(&shard, &points))
                .detail(c"NumShards", parts.len()),
        );
        let (left, right) = (&parts[..kept], &parts[kept + 1..]);
        left.iter()
            .chain([&parts[kept]])
            .chain(right.iter().rev())
            .for_each(|part| self.restart(part, None, Novelty::Known));
        left.iter().chain(right.iter().rev()).for_each(|part| {
            self.territory.define(part);
            self.territory.relocate(Wish {
                keys: part,
                motive: Motive::SplitShard,
                cause,
            });
        });
        self.enlist(self.clone().account_for(shard, bytes));
    }

    pub fn isolate(self: &Rc<Self>, tenant: &KeyRange) {
        let shards = self.gauges_within(tenant);
        let cuts = shards
            .first()
            .zip(shards.last())
            .map_or_else(Vec::new, |(first, last)| {
                Cut::isolating(tenant, &piece(first), &piece(last))
            });
        cuts.into_iter().for_each(|cut| {
            let bytes = self
                .gauges_within(&cut.shard)
                .first()
                .and_then(|shard| shard.gauge.get())
                .map_or(0, |known| known.metrics.bytes);
            self.territory.report(report_cut(&cut));
            self.divide(Division {
                shard: cut.shard,
                points: cut.lines,
                bytes,
                cause: Cause::TenantSplit,
            });
        });
    }

    pub fn merge(self: &Rc<Self>, shard: &KeyRange, merger: Merger) {
        let Merger {
            keys,
            total,
            shards,
            system_bytes,
        } = merger;
        let event = Event::info(c"RelocateShardMergeMetrics")
            .detail(c"OldKeys", shard)
            .detail(c"NewKeys", &keys)
            .detail(c"EndingSize", total.metrics.bytes)
            .detail(c"BatchedMerges", i64::from(shards))
            .detail(c"LastLowBandwidthStartTime", total.quiet_since)
            .detail(c"ShardCount", i64::from(total.pieces));
        self.territory.report(event);
        if !is_system(&keys) {
            self.system_bytes
                .set(self.system_bytes.get() - system_bytes);
        }
        self.restart(&keys, Some(total), Novelty::Known);
        self.territory.define(&keys);
        self.territory.relocate(Wish {
            keys: &keys,
            motive: Motive::MergeShard,
            cause: Cause::MergeShard,
        });
    }

    pub async fn account_for(
        self: Rc<Self>,
        keys: KeyRange,
        replaced_bytes: i64,
    ) -> Result<(), Fault> {
        let newcomers: LastFirst<_> = self
            .gauges_within(&keys)
            .into_iter()
            .map(|shard| Newcomer {
                is_system: is_system(&shard.keys),
                size: Job::start(shard.gauge.first_size()),
            })
            .collect();
        let sizes = gathered(newcomers.iter().map(|shard| shard.size.outcome())).await?;
        let everything: i64 = sizes.iter().sum();
        let system: i64 = newcomers
            .iter()
            .zip(&sizes)
            .filter(|(shard, _)| shard.is_system)
            .map(|(_, size)| size)
            .sum();
        if let Some(turn) = self.territory.give_way(Priority::DATA_DISTRIBUTION) {
            turn.await?;
        }
        self.grow(everything - replaced_bytes);
        self.system_bytes.set(self.system_bytes.get() + system);
        self.grow_system(&keys, -replaced_bytes);
        Ok(())
    }

    pub fn begin_resizing(self: &Rc<Self>) {
        let resizing = Job::start(self.clone().follow_size());
        self.resizing.replace(Some(resizing));
    }

    async fn follow_size(self: Rc<Self>) -> Result<(), Fault> {
        let tuning = self.territory.tuning();
        let mut settled = 0;
        loop {
            let bytes = self.database_bytes.get();
            let drift = (bytes - settled).abs();
            if drift > tuning.size_granularity || self.territory.shard_size().is_none() {
                self.territory.resize(shard_size(&self.territory, bytes));
                settled = bytes;
            }
            self.database_bytes.next_change().await?;
        }
    }

    pub fn relieve(
        &self,
        Relief {
            server,
            teams,
            side,
        }: &Relief,
    ) {
        let tuning = self.territory.tuning();
        let least = match tuning.light_shards_move {
            Switch::On => 0,
            Switch::Off => tuning.light_shard_writes.max(0),
        };
        let busiest = teams
            .iter()
            .flat_map(|team| self.territory.shards_of(team))
            .flat_map(|shard| self.gauges_within(&shard))
            .filter_map(|shard| {
                let known = shard.gauge.get();
                known.map(|known| (known.metrics.bytes_written, shard.keys))
            })
            .filter(|(written, _)| *written > least)
            .reduce(|busiest, other| match other.0 > busiest.0 {
                true => other,
                false => busiest,
            });
        let event = Event::info(c"TriggerDataMoveStorageQueueRebalance")
            .detail(c"Server", *server)
            .detail(c"Teams", teams.len());
        let event = busiest.into_iter().fold(event, |event, (written, keys)| {
            self.territory.relocate(Wish {
                keys: &keys,
                motive: Motive::RebalanceStorageQueue,
                cause: Cause::RebalanceWrite,
            });
            let sent = Event::info(c"SendRelocateToDDQueue")
                .detail(c"ServerPrimary", i64::from(*side == Side::Primary))
                .detail(c"ServerTeam", NOTHING);
            let urgency = i64::from(tuning.relief_urgency);
            self.territory
                .report(range_event(sent, &keys).detail(c"Priority", urgency));
            event
                .detail(c"TeamSelected", NOTHING)
                .detail(c"ShardSelected", &keys)
                .detail(c"ShardWriteBytesPerKSec", written)
        });
        self.territory.report(event);
    }

    fn is_tracked(&self, key: &Bytes) -> bool {
        let tracked = self.shards.borrow().containing(key).value.is_some();
        assert!(
            tracked || !self.territory.is_open(),
            "an open tracker tracks every shard"
        );
        tracked
    }

    fn track(self: &Rc<Self>, shard: KeyRange, known: Option<Measurement>, novelty: Novelty) {
        let tuning = self.territory.tuning();
        let gauge = Dial::showing(known);
        let watcher = Watcher::new(self, &shard, &gauge);
        let checks = tuning.encoded_locations.is_on()
            && tuning.region_check_rate > 0
            && tuning.regions != -1;
        let tasks = ShardTasks {
            watching: spawn(watcher.clone().watch()),
            measuring: spawn(watcher.clone().measure(novelty)),
            checking: checks.then(|| spawn(watcher.check_regions())),
        };
        let replaced = self.shards.borrow_mut().assign(&shard, Some(gauge));
        drop(replaced);
        self.territory.adopt(&shard, tasks);
    }
}

impl<T: Territory> Surroundings for ShardTracker<T> {
    fn next(&self, keys: &KeyRange, direction: Direction) -> Neighbour {
        let shards = self.shards.borrow();
        let segment = match direction {
            Direction::Forward => shards.containing(keys.end()),
            Direction::Backward => shards.preceding(keys.begin()),
        };
        Neighbour {
            keys: segment.range(),
            gauge: segment
                .value
                .clone()
                .expect("an open tracker tracks every shard"),
        }
    }

    fn can_join(&self, shard: &KeyRange, neighbour: &KeyRange, direction: Direction) -> bool {
        let configured = self.territory.configured(shard.begin());
        let together = match direction {
            Direction::Forward => configured.end() >= neighbour.end(),
            Direction::Backward => configured.begin() <= neighbour.begin(),
        };
        together && self.territory.share_tenant(shard, neighbour)
    }
}

pub fn shard_size<T: Territory>(territory: &T, database_bytes: i64) -> i64 {
    let limits = &territory.tuning().limits;
    let size = limits.shard_size(database_bytes as f64);
    territory.report(
        Event::info(c"MaxShardSize")
            .unnamed()
            .repeated(Repetition::OncePerMinute)
            .detail(c"Bytes", size)
            .detail(c"EstimatedDbSize", database_bytes as f64)
            .detail(c"SqrtBytes", limits.bytes_per_root)
            .detail(c"AllowLargeShard", limits.big_shards),
    );
    size
}

pub fn report_cut(cut: &Cut) -> Event {
    Event::info(c"ExecutingShardSplit")
        .unnamed()
        .detail(c"AtKeys", describe_split(&cut.shard, &cut.lines))
}

fn spawn(work: impl Future<Output = Result<(), Fault>> + 'static) -> TaskId {
    TaskId::spawn(work, |_| ())
}

fn piece(shard: &Neighbour) -> Piece {
    Piece {
        keys: shard.keys.clone(),
        knowledge: match shard.gauge.get() {
            Some(_) => Knowledge::Measured,
            None => Knowledge::Unmeasured,
        },
    }
}

fn is_system(keys: &KeyRange) -> bool {
    keys.begin().as_ref() >= SYSTEM
}

fn describe_split(shard: &KeyRange, points: &[Bytes]) -> Value {
    let points: String = points.iter().map(|point| printable(point) + " ").collect();
    let text: [&[u8]; 6] = [
        b"[",
        shard.begin(),
        b", ",
        shard.end(),
        b") -> ",
        points.as_bytes(),
    ];
    Value::Text(text.concat().into())
}
