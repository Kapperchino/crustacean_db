use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    future::pending,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, metrics::Metrics};
use crustacean_knobs::{book::Knobs, table};
use crustacean_native_database::database::NativeDatabase;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
    promise::Promise,
    trigger::Watched,
};
use crustacean_shard_movement::{
    identity::Id,
    limits::{Bounds, Limits},
    ownership::{Ownership, Tenure},
    partition::{Partition, span},
    patrol::{Average, Desk, Patrol},
    queue::whole,
    relocation::Order,
    survey::Reading,
    surveys::{ListQuery, MetricsQuery, ShardSummary},
    team::Team,
    territory::{Change, HotRange, Merging, Residence, ShardTasks, Territory, TrackerTuning, Wish},
    tracker::ShardTracker,
    tuning::Switch,
};
use crustacean_shard_teams::tracker::Answer;
use crustacean_wire::uid::Uid;
use futures::{FutureExt, future::try_join};

use super::{
    settings::{Settings, switch},
    store::id,
    surveying::Surveys,
};
use crate::{tray::Tray, voice::Voice};

pub fn tuning(knobs: &Knobs, regions: i32) -> TrackerTuning {
    let number = |knob| knobs.get(knob) as i32;
    let patience = knobs.get(&table::DD_MERGE_COALESCE_DELAY);
    TrackerTuning {
        limits: Limits {
            busy_writes: knobs.get(&table::SHARD_MAX_BYTES_PER_KSEC),
            quiet_writes: knobs.get(&table::SHARD_MIN_BYTES_PER_KSEC),
            hot_reads: knobs.get(&table::SHARD_READ_HOT_BANDWIDTH_MIN_PER_KSECONDS),
            hot_read_count: knobs.get(&table::SHARD_MAX_READ_OPS_PER_KSEC),
            read_count_step: knobs.get(&table::SHARD_READ_OPS_CHANGE_THRESHOLD),
            key_server_bytes: knobs.get(&table::KEY_SERVER_SHARD_BYTES),
            size_ratio: knobs.get(&table::SHARD_BYTES_RATIO),
            smallest_shard: knobs.get(&table::MIN_SHARD_BYTES),
            bytes_per_root: knobs.get(&table::SHARD_BYTES_PER_SQRT_BYTES),
            largest_shard: knobs.get(&table::MAX_SHARD_BYTES),
            largest_big_shard: knobs.get(&table::MAX_LARGE_SHARD_BYTES),
            big_shards: switch(knobs.get(&table::ALLOW_LARGE_SHARD)),
            read_density: knobs.get(&table::SHARD_MAX_READ_DENSITY_RATIO),
            average_interval: knobs.get(&table::STORAGE_METRICS_AVERAGE_INTERVAL_PER_KSECONDS),
            read_jitter: knobs.get(&table::SHARD_MAX_BYTES_READ_PER_KSEC_JITTER),
        },
        merging: Merging {
            most_pieces: number(&table::SHARD_COUNT_LIMIT),
            most_shards: number(&table::DD_MERGE_LIMIT),
            severity: number(&table::DD_SHARD_TRACKING_LOG_SEVERITY),
            quiet_time: knobs.get(&table::DD_LOW_BANDWIDTH_DELAY),
            patience,
            earliest: knobs.get(&table::DELAY_JITTER_OFFSET) * patience,
        },
        split_writes: knobs.get(&table::SHARD_SPLIT_BYTES_PER_KSEC),
        size_granularity: knobs.get(&table::DD_SHARD_SIZE_GRANULARITY),
        empty_read_penalty: knobs.get(&table::EMPTY_READ_PENALTY),
        light_shard_writes: knobs.get(&table::REBALANCE_STORAGE_QUEUE_SHARD_PER_KSEC_MIN),
        light_shards_move: switch(
            knobs.get(&table::DD_ENABLE_REBALANCE_STORAGE_QUEUE_WITH_LIGHT_WRITE_SHARD),
        ),
        compared_shards: number(&table::DD_SHARD_COMPARE_LIMIT),
        region_check_rate: number(&table::DD_SHARD_USABLE_REGION_CHECK_RATE),
        regions,
        relief_urgency: number(&table::PRIORITY_REBALANCE_STORAGE_QUEUE),
        encoded_locations: Switch::Off,
        physical_shards: Switch::Off,
        answer_time: knobs.get(&table::DD_SHARD_METRICS_TIMEOUT),
        logging_interval: knobs.get(&table::DATA_DISTRIBUTION_LOGGING_INTERVAL),
    }
}

struct Watches(ShardTasks);

impl Drop for Watches {
    fn drop(&mut self) {
        let ShardTasks {
            watching,
            measuring,
            checking,
        } = &self.0;
        [Some(*watching), Some(*measuring), *checking]
            .into_iter()
            .flatten()
            .for_each(|task| task.cancel());
    }
}

pub struct Grounds {
    pub voice: Voice,
    pub database: NativeDatabase,
    pub ownership: Rc<RefCell<Ownership>>,
    pub orders: Rc<Tray<Order>>,
    pub ready: Promise<()>,
    pub none_healthy: Rc<Watched<Answer>>,
    pub withdrawn: Rc<Cell<Answer>>,
    pub tuning: TrackerTuning,
    pub custom_starts: BTreeSet<Bytes>,
    pub desk: Rc<Desk>,
    pub settings: Rc<Settings>,
}

struct Survey {
    grounds: Grounds,
    shard_size: Watched<Option<i64>>,
    shards: RefCell<Partition<Option<Rc<Watches>>>>,
    failed: Promise<()>,
}

#[derive(Clone)]
pub struct NativeTerritory(Rc<Survey>);

impl Hosted for NativeTerritory {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.0.grounds.voice
    }
}

impl NativeTerritory {
    fn surveys(&self) -> Surveys {
        Surveys(self.0.grounds.database.clone())
    }
}

impl Territory for NativeTerritory {
    fn tuning(&self) -> &TrackerTuning {
        &self.0.grounds.tuning
    }

    fn random_id(&self) -> Id {
        id(Uid::random())
    }

    fn is_withdrawn(&self) -> bool {
        self.0.grounds.withdrawn.get() == Answer::Yes
    }

    fn is_open(&self) -> bool {
        self.0.grounds.ready.is_settled()
    }

    fn open(&self) {
        self.0.grounds.ready.settle(Ok(()));
    }

    fn opening(&self) -> Operation<()> {
        self.0.grounds.ready.promised().boxed_local()
    }

    fn admit_requests(&self) {}

    fn shard_size(&self) -> Option<i64> {
        self.0.shard_size.get()
    }

    fn resize(&self, bytes: i64) {
        self.0.shard_size.set(Some(bytes));
    }

    fn resizing(&self) -> Operation<()> {
        self.0.shard_size.next_change().boxed_local()
    }

    fn lacks_healthy_teams(&self) -> bool {
        self.0.grounds.none_healthy.get() == Answer::Yes
    }

    fn healthy_teams_change(&self) -> Operation<()> {
        self.0.grounds.none_healthy.next_change().boxed_local()
    }

    fn read_metrics(&self, keys: &KeyRange, bounds: &Bounds, pieces: i32) -> Operation<Reading> {
        let reading = self.surveys().read(keys.clone(), *bounds, pieces);
        reading.boxed_local()
    }

    fn split_points(
        &self,
        keys: &KeyRange,
        limit: &Metrics,
        estimate: &Metrics,
    ) -> Operation<Vec<Bytes>> {
        let smallest = self.tuning().limits.smallest_shard as i32;
        let surveys = self.surveys();
        let points = surveys.split_points(keys.clone(), *limit, *estimate, smallest);
        points.boxed_local()
    }

    fn hot_ranges(&self, keys: &KeyRange) -> Operation<Vec<HotRange>> {
        self.surveys().hot_ranges(keys.clone()).boxed_local()
    }

    fn relocate(&self, wish: Wish) {
        let Grounds {
            orders, settings, ..
        } = &self.0.grounds;
        orders.put(settings.ranking.granted(&wish));
    }

    fn fail(&self, fault: Fault) {
        self.0.failed.settle(Err(fault));
    }

    fn define(&self, shard: &KeyRange) {
        self.0.grounds.ownership.borrow_mut().define(shard);
    }

    fn shards_of(&self, team: &Team) -> Vec<KeyRange> {
        let ownership = self.0.grounds.ownership.borrow();
        ownership.shards_of(team).collect()
    }

    fn tenure(&self, keys: &KeyRange) -> Tenure {
        let ownership = self.0.grounds.ownership.borrow();
        ownership.tenure(keys.begin()).clone()
    }

    fn residence(&self, _: Change) -> Residence {
        Residence::Stays
    }

    fn configured(&self, key: &Bytes) -> KeyRange {
        let starts = &self.0.grounds.custom_starts;
        let begin = starts.range::<Bytes, _>(..=key).next_back().cloned();
        let later = starts.range::<Bytes, _>(key..).find(|start| *start != key);
        span(&begin.unwrap_or_default(), later.unwrap_or(whole().end()))
    }

    fn configured_starts(&self) -> Vec<Bytes> {
        self.0.grounds.custom_starts.iter().cloned().collect()
    }

    fn share_tenant(&self, _: &KeyRange, _: &KeyRange) -> bool {
        true
    }

    fn adopt(&self, shard: &KeyRange, tasks: ShardTasks) {
        let watches = Some(Rc::new(Watches(tasks)));
        let replaced = self.0.shards.borrow_mut().assign(shard, watches);
        drop(replaced);
    }
}

pub struct Observatory {
    pub tracker: Rc<ShardTracker<NativeTerritory>>,
    pub desk: Rc<Desk>,
    survey: Rc<Survey>,
}

impl Observatory {
    pub fn open(grounds: Grounds) -> Rc<Self> {
        let desk = grounds.desk.clone();
        let survey = Rc::new(Survey {
            grounds,
            shard_size: Watched::new(None),
            shards: RefCell::new(Partition::new(&whole(), None)),
            failed: Promise::default(),
        });
        Rc::new(Self {
            tracker: ShardTracker::new(NativeTerritory(survey.clone())),
            desk,
            survey,
        })
    }

    pub async fn watch(self: Rc<Self>, starts: Vec<Bytes>) -> Result<(), Fault> {
        let patrol = Patrol::new(
            self.tracker.clone(),
            self.desk.clone(),
            pending().boxed_local(),
        );
        let failed = self.survey.failed.promised();
        try_join(patrol.run(starts), failed).await.map(drop)
    }

    pub fn bytes(&self, keys: KeyRange) -> Operation<i64> {
        let answer = Promise::default();
        let promised = answer.promised();
        self.desk.metrics.send(MetricsQuery {
            keys,
            answer: Box::new(move |total| answer.settle(total.map(|total| total.bytes))),
        });
        promised.boxed_local()
    }

    pub fn average(&self) -> Operation<i64> {
        let answer = Promise::default();
        let promised = answer.promised();
        match self.survey.shard_size.get() {
            Some(_) => answer.settle(Ok(self.tracker.average_shard_bytes())),
            None => self.desk.averages.send(Average {
                answer: Box::new(move |bytes| answer.settle(Ok(bytes))),
            }),
        }
        promised.boxed_local()
    }

    pub fn list(&self, keys: KeyRange, limit: usize) -> Operation<Vec<ShardSummary>> {
        let answer = Promise::default();
        let promised = answer.promised();
        self.desk.lists.send(ListQuery {
            keys,
            limit,
            answer: Box::new(move |found| answer.settle(found)),
        });
        promised.boxed_local()
    }

    pub fn clear(&self) {
        self.tracker.dismiss();
        let shards = self.survey.shards.replace(Partition::new(&whole(), None));
        drop(shards);
    }
}
