use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
    promise::Promise,
    tasks::TaskId,
    trigger::{Trigger, Watched},
};
use crustacean_shard_movement::{
    identity::Id,
    limits::{Bounds, Limits},
    metrics::Metrics,
    ownership::Tenure,
    partition::{Partition, span},
    queue::whole,
    survey::Reading,
    team::{Side, Team},
    territory::{Change, HotRange, Merging, Residence, ShardTasks, Territory, TrackerTuning, Wish},
    tuning::Switch,
    urgency::Motive,
};

use crate::clock::Clock;

pub const BOUNDARY: &[u8] = &[0x50];
const SYSTEM: u8 = 0xff;

#[derive(Clone, Copy, Debug, Default)]
pub struct Contents {
    pub bytes: i64,
    pub writes: i64,
}

struct Residents(Vec<TaskId>);

impl Drop for Residents {
    fn drop(&mut self) {
        self.0.drain(..).for_each(TaskId::cancel);
    }
}

#[derive(Clone, Debug)]
pub struct Request {
    pub keys: KeyRange,
    pub motive: Motive,
}

struct State {
    contents: RefCell<BTreeMap<Bytes, Contents>>,
    changed: Trigger,
    opened: Promise<()>,
    admitted: Promise<()>,
    size: Watched<Option<i64>>,
    unhealthy: Watched<i64>,
    residents: RefCell<Partition<Option<Rc<Residents>>>>,
    requests: RefCell<Vec<Request>>,
    failures: Cell<usize>,
    tuning: TrackerTuning,
}

#[derive(Clone)]
pub struct Land {
    pub clock: Clock,
    state: Rc<State>,
}

pub fn limits() -> Limits {
    Limits {
        busy_writes: 1000,
        quiet_writes: 100,
        hot_reads: 1 << 40,
        hot_read_count: 1 << 40,
        read_count_step: 1 << 40,
        key_server_bytes: 5000,
        size_ratio: 4,
        smallest_shard: 100,
        bytes_per_root: 2,
        largest_shard: 2000,
        largest_big_shard: 0,
        big_shards: Switch::Off,
        read_density: 8.0,
        average_interval: 0.1,
        read_jitter: 0.1,
    }
}

fn tuning() -> TrackerTuning {
    TrackerTuning {
        limits: limits(),
        merging: Merging {
            most_pieces: 100,
            most_shards: 8,
            severity: 1,
            quiet_time: 3.0,
            patience: 5.0,
            earliest: 4.5,
        },
        split_writes: 500,
        size_granularity: 50,
        empty_read_penalty: 20,
        light_shard_writes: 0,
        relief_urgency: 124,
        light_shards_move: Switch::On,
        compared_shards: 10,
        region_check_rate: 0,
        regions: 1,
        encoded_locations: Switch::Off,
        physical_shards: Switch::Off,
        answer_time: 60.0,
        logging_interval: 5.0,
    }
}

impl Land {
    pub fn is_admitting(&self) -> bool {
        self.state.admitted.promised().outcome().is_some()
    }

    pub fn new(clock: Clock) -> Self {
        let user = (0..0xa0_u8).map(|place| Bytes::copy_from_slice(&[place]));
        let system = (0..0x20_u8).map(|place| Bytes::copy_from_slice(&[SYSTEM, place]));
        let contents = user
            .chain(system)
            .map(|key| {
                let bytes = clock.dice.below(60) as i64;
                (key, Contents { bytes, writes: 0 })
            })
            .collect();
        Self {
            clock,
            state: Rc::new(State {
                contents: RefCell::new(contents),
                changed: Trigger::default(),
                opened: Promise::default(),
                admitted: Promise::default(),
                size: Watched::new(None),
                unhealthy: Watched::new(0),
                residents: RefCell::new(Partition::new(&whole(), None)),
                requests: RefCell::default(),
                failures: Cell::new(0),
                tuning: tuning(),
            }),
        }
    }

    pub fn rewrite(&self, contents: Contents) {
        let count = self.state.contents.borrow().len() as u64;
        let first = self.clock.dice.below(count) as usize;
        let length = 1 + self.clock.dice.below(30) as usize;
        self.state
            .contents
            .borrow_mut()
            .values_mut()
            .skip(first)
            .take(length)
            .for_each(|held| *held = contents);
        self.state.changed.fire();
    }

    pub fn change_health(&self, unhealthy: i64) {
        self.state.unhealthy.set(unhealthy);
    }

    pub fn measure(&self, keys: &KeyRange) -> Metrics {
        let contents = self.state.contents.borrow();
        let held = contents.range::<Bytes, _>(keys.begin()..keys.end());
        held.fold(Metrics::default(), |total, (_, held)| Metrics {
            bytes: total.bytes + held.bytes,
            bytes_written: total.bytes_written + held.writes,
            ..total
        })
    }

    pub fn shards(&self) -> Vec<KeyRange> {
        let residents = self.state.residents.borrow();
        residents
            .segments()
            .inspect(|segment| assert!(segment.value.is_some(), "every range has a tracker"))
            .map(|segment| segment.range())
            .collect()
    }

    pub fn requests(&self) -> Vec<Request> {
        self.state.requests.take()
    }

    pub fn failures(&self) -> usize {
        self.state.failures.get()
    }

    pub fn abandon(&self) {
        let vacant = Partition::new(&whole(), None);
        let residents = self.state.residents.replace(vacant);
        drop(residents);
    }
}

impl Hosted for Land {
    type Host = Clock;

    fn host(&self) -> &Clock {
        &self.clock
    }
}

impl Territory for Land {
    fn tuning(&self) -> &TrackerTuning {
        &self.state.tuning
    }

    fn random_id(&self) -> Id {
        Id([self.clock.dice.roll(), self.clock.dice.roll()])
    }

    fn is_withdrawn(&self) -> bool {
        false
    }

    fn is_open(&self) -> bool {
        self.state.opened.promised().outcome().is_some()
    }

    fn open(&self) {
        self.state.opened.settle(Ok(()));
    }

    fn admit_requests(&self) {
        assert!(
            self.state.size.get().is_some(),
            "requests wait until the shards are measured"
        );
        self.state.admitted.settle(Ok(()));
    }

    fn opening(&self) -> Operation<()> {
        Box::pin(self.state.opened.promised())
    }

    fn shard_size(&self) -> Option<i64> {
        self.state.size.get()
    }

    fn resize(&self, bytes: i64) {
        self.state.size.set(Some(bytes));
    }

    fn resizing(&self) -> Operation<()> {
        Box::pin(self.state.size.next_change())
    }

    fn lacks_healthy_teams(&self) -> bool {
        self.state.unhealthy.get() > 0
    }

    fn healthy_teams_change(&self) -> Operation<()> {
        Box::pin(self.state.unhealthy.next_change())
    }

    fn read_metrics(&self, keys: &KeyRange, bounds: &Bounds, _pieces: i32) -> Operation<Reading> {
        let (land, keys, bounds) = (self.clone(), keys.clone(), *bounds);
        Box::pin(async move {
            let settled = |metrics: &Metrics| {
                (bounds.min.bytes..=bounds.max.bytes).contains(&metrics.bytes)
                    && (bounds.min.bytes_written..=bounds.max.bytes_written)
                        .contains(&metrics.bytes_written)
            };
            land.clock.soon(()).await?;
            let mut metrics = land.measure(&keys);
            while settled(&metrics) {
                land.state.changed.next().await?;
                metrics = land.measure(&keys);
            }
            Ok(Reading::Measured(metrics))
        })
    }

    fn split_points(
        &self,
        keys: &KeyRange,
        limit: &Metrics,
        _estimate: &Metrics,
    ) -> Operation<Vec<Bytes>> {
        let contents = self.state.contents.borrow();
        let mut points = vec![keys.begin().clone()];
        let mut piece = Contents::default();
        contents
            .range::<Bytes, _>(keys.begin()..keys.end())
            .for_each(|(key, held)| {
                let full = piece.bytes + held.bytes > limit.bytes
                    || piece.writes + held.writes > limit.bytes_written;
                if full && points.last() != Some(key) {
                    points.push(key.clone());
                    piece = Contents::default();
                }
                piece.bytes += held.bytes;
                piece.writes += held.writes;
            });
        points.push(keys.end().clone());
        self.clock.soon(points)
    }

    fn hot_ranges(&self, _keys: &KeyRange) -> Operation<Vec<HotRange>> {
        self.clock.soon(Vec::new())
    }

    fn relocate(&self, wish: Wish) {
        self.state.requests.borrow_mut().push(Request {
            keys: wish.keys.clone(),
            motive: wish.motive,
        });
    }

    fn fail(&self, _fault: Fault) {
        self.state.failures.set(self.state.failures.get() + 1);
    }

    fn define(&self, _shard: &KeyRange) {}

    fn shards_of(&self, _team: &Team) -> Vec<KeyRange> {
        self.shards()
    }

    fn tenure(&self, _keys: &KeyRange) -> Tenure {
        Tenure {
            owners: vec![Team::new(&[], Side::Primary)],
            previous: Vec::new(),
        }
    }

    fn residence(&self, _change: Change) -> Residence {
        Residence::Stays
    }

    fn configured(&self, key: &Bytes) -> KeyRange {
        let boundary = Bytes::from_static(BOUNDARY);
        match *key < boundary {
            true => span(whole().begin(), &boundary),
            false => span(&boundary, whole().end()),
        }
    }

    fn configured_starts(&self) -> Vec<Bytes> {
        vec![Bytes::new(), Bytes::from_static(BOUNDARY)]
    }

    fn share_tenant(&self, _shard: &KeyRange, _neighbour: &KeyRange) -> bool {
        true
    }

    fn adopt(&self, shard: &KeyRange, tasks: ShardTasks) {
        let tasks = [Some(tasks.watching), Some(tasks.measuring), tasks.checking];
        let residents = Rc::new(Residents(tasks.into_iter().flatten().collect()));
        let replaced = self
            .state
            .residents
            .borrow_mut()
            .assign(shard, Some(residents));
        drop(replaced);
    }
}
