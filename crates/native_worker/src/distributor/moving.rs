use std::{ffi::CStr, rc::Rc, time::Duration};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, metrics::Metrics};
use crustacean_knobs::{book::Knobs, table};
use crustacean_native_database::health::health_of;
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Repetition, Value},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Hosted, Operation},
    promise::Promise,
    trigger::Watched,
};
use crustacean_shard_movement::{
    booking::{Booking, Rivals},
    dispatch::Dispatcher,
    enquiries::{rebalance_ignored, sources},
    identity::Id,
    lease::Lease,
    mover::{Mover, Shipment, Stage},
    protocol::transfer,
    queue::RelocationQueue,
    relocation::{Order, Task},
    salvage::{Janitor, Salvage, clean_up},
    surveys::{HottestQuery, MetricsQuery},
    team::Team,
    tuning::{Switch, Tuning},
    urgency::Condition,
    world::{
        Candidate, Counterpart, HotQuery, HotShard, HotShards, Note, Proposal, ServerCpu, Sources,
        TeamRequest, Transfer, Transferring, World,
    },
};
use crustacean_shard_teams::tracker::Answer;
use crustacean_special_keys::health::Extent;
use futures::{
    FutureExt, TryFutureExt,
    future::{LocalBoxFuture, try_join},
};

use super::{
    collection::Collection,
    desk::Inquiry,
    mover::{Depot, NativeMover},
    orders::Urgencies,
    party::NativeParty,
    settings::switch,
    store::id,
    tracking::Observatory,
};
use crate::{tray::Tray, voice::Voice};

const SAMPLE_BYTES: i64 = 16;

pub fn tuning(
    knobs: &Knobs,
    urgencies: Urgencies,
    region_team_size: usize,
    regions: usize,
) -> Tuning {
    let region_team_size = region_team_size as i32;
    let number = |knob| knobs.get(knob) as i32;
    let real = |knob| knobs.get(knob);
    let flag = |knob| switch(knobs.get(knob));
    Tuning {
        urgencies,
        team_size: region_team_size * regions as i32,
        region_team_size,
        moves_per_source: real(&table::RELOCATION_PARALLELISM_PER_SOURCE_SERVER),
        moves_per_destination: real(&table::RELOCATION_PARALLELISM_PER_DEST_SERVER),
        wiggles_per_source: real(&table::WIGGLING_RELOCATION_PARALLELISM_PER_SOURCE_SERVER),
        merges_per_team: real(&table::MERGE_RELOCATION_PARALLELISM_PER_TEAM),
        source_fetches: number(&table::DD_FETCH_SOURCE_PARALLELISM),
        balancing_moves: number(&table::DD_REBALANCE_PARALLELISM),
        balancing_attempts: number(&table::REBALANCE_MAX_RETRIES),
        hot_shards: number(&table::READ_REBALANCE_SHARD_TOPK),
        read_moves_per_source: number(&table::READ_REBALANCE_SRC_PARALLELISM),
        counted_servers: real(&table::DD_QUEUE_COUNTER_MAX_LOG),
        total_needed_servers: flag(&table::USE_OLD_NEEDED_SERVERS),
        encoded_locations: Switch::Off,
        physical_shards: Switch::Off,
        physical_experiment: Switch::Off,
        storage_queue_aware: flag(&table::ENABLE_STORAGE_QUEUE_AWARE_TEAM_SELECTION),
        prefer_idle_readers: flag(&table::DD_PREFER_LOW_READ_UTIL_TEAM),
        read_sampling: flag(&table::READ_SAMPLING_ENABLED),
        verbose: flag(&table::DD_ENABLE_VERBOSE_TRACING),
        counters_summarized: flag(&table::DD_QUEUE_COUNTER_SUMMARIZE),
        minimum_shard_bytes: knobs.get(&table::MIN_SHARD_BYTES),
        window_samples: knobs.get(&table::MOVING_WINDOW_SAMPLE_SIZE) / SAMPLE_BYTES,
        empty_read_penalty: knobs.get(&table::EMPTY_READ_PENALTY),
        physical_move_odds: 0.0,
        unhealthy_best_odds: real(
            &table::PROBABILITY_TEAM_UNHEALTHY_DATAMOVE_CHOOSE_TRUE_BEST_DEST,
        ),
        redundant_best_odds: real(
            &table::PROBABILITY_TEAM_REDUNDANT_DATAMOVE_CHOOSE_TRUE_BEST_DEST,
        ),
        healthy_penalty: real(&table::INFLIGHT_PENALTY_HEALTHY),
        unhealthy_penalty: real(&table::INFLIGHT_PENALTY_UNHEALTHY),
        critical_penalty: real(&table::INFLIGHT_PENALTY_ONE_LEFT),
        least_space_ratio: real(&table::TARGET_AVAILABLE_SPACE_RATIO),
        overload_pause: real(&table::DEST_OVERLOADED_DELAY),
        stuck_pause: real(&table::BEST_TEAM_STUCK_DELAY),
        retry_pause: real(&table::RETRY_RELOCATESHARD_DELAY),
        checkup_interval: real(&table::HEALTH_POLL_TIME),
        metrics_interval: real(&table::STORAGE_METRICS_AVERAGE_INTERVAL),
        logging_interval: real(&table::DD_QUEUE_LOGGING_INTERVAL),
        counting_interval: real(&table::DD_QUEUE_COUNTER_REFRESH_INTERVAL),
        rate_interval: real(&table::DD_TRACE_MOVE_BYTES_AVERAGE_INTERVAL),
        shortest_balancing_interval: real(&table::BG_REBALANCE_POLLING_INTERVAL),
        longest_balancing_interval: real(&table::BG_REBALANCE_MAX_POLLING_INTERVAL),
        switch_interval: real(&table::BG_REBALANCE_SWITCH_CHECK_INTERVAL),
        read_difference: real(&table::READ_REBALANCE_DIFF_FRAC),
        read_shard_fraction: real(&table::READ_REBALANCE_MAX_SHARD_FRAC),
        least_shard_reads: real(&table::READ_REBALANCE_MIN_READ_BYTES_KS),
        least_cpu: real(&table::READ_REBALANCE_CPU_THRESHOLD),
    }
}

pub struct NativeNote {
    voice: Voice,
    event: Option<Event>,
}

impl Note for NativeNote {
    fn add(&mut self, name: &'static CStr, value: Value) {
        self.event = self.event.take().map(|event| event.detail(name, value));
    }
}

impl Drop for NativeNote {
    fn drop(&mut self) {
        let event = self.event.take();
        event.into_iter().for_each(|event| self.voice.report(event));
    }
}

pub struct Fleet {
    pub depot: Rc<Depot>,
    pub lease: Lease,
    pub tuning: Tuning,
    pub collections: Vec<Rc<Collection>>,
    pub observatory: Rc<Observatory>,
    pub orders: Rc<Tray<Order>>,
    pub counts: Rc<Tray<Promise<i32>>>,
    pub busy_repairing: Rc<Watched<Answer>>,
    pub busy_wiggling: Rc<Watched<Answer>>,
    pub sweepers: Rc<Crew>,
}

struct Sweepers(Rc<Crew>);

impl Janitor for Sweepers {
    fn enlist(&self, work: LocalBoxFuture<'static, Result<(), Fault>>) {
        self.0.add(work);
    }
}

#[derive(Clone)]
pub struct NativeWorld(Rc<Fleet>);

impl Hosted for NativeWorld {
    type Host = Voice;

    fn host(&self) -> &Voice {
        self.0.depot.voice()
    }
}

impl NativeWorld {
    fn mover(&self) -> NativeMover {
        NativeMover::new(&self.0.depot, Rc::default())
    }
}

fn density(shard: &HotShard, empty_read_penalty: i64) -> f64 {
    let load = shard.metrics.read_load(empty_read_penalty);
    load as f64 / (shard.metrics.bytes as f64).max(1.0)
}

fn answered(switch: Switch) -> Answer {
    Answer::from(switch.is_on())
}

impl World for NativeWorld {
    type Party = NativeParty;
    type Note = NativeNote;

    fn tuning(&self) -> &Tuning {
        &self.0.tuning
    }

    fn collections(&self) -> usize {
        self.0.collections.len()
    }

    fn is_suspicious(&self) -> bool {
        false
    }

    fn is_hurried(&self) -> bool {
        false
    }

    fn random_bits(&self) -> u64 {
        self.mover().random_bits()
    }

    fn random_id(&self) -> Id {
        self.mover().random_id()
    }

    fn note(&self, kind: &'static CStr, quiet: f64) -> NativeNote {
        let repetition = match quiet > 0.0 {
            true => Repetition::OncePer(Duration::from_secs_f64(quiet)),
            false => Repetition::Every,
        };
        NativeNote {
            voice: self.host().clone(),
            event: Some(Event::info(kind).repeated(repetition)),
        }
    }

    fn publish(&self, condition: Condition, state: Switch) {
        let watched = match condition {
            Condition::Wiggling => &self.0.busy_wiggling,
            Condition::Unhealthy | Condition::Steady => &self.0.busy_repairing,
        };
        watched.set(answered(state));
    }

    fn propose(&self, proposal: Proposal) {
        self.0.orders.put(Order {
            keys: proposal.keys.clone(),
            urgency: self.0.depot.settings().ranking.urgency(proposal.motive),
            task: Task::Relocate,
            mover: Id::ANONYMOUS_MOVE,
            cause: proposal.cause,
            motive: proposal.motive,
            trace: proposal.trace,
        });
    }

    fn watch_duration(&self, _: f64) {}

    fn sources(&self, keys: &KeyRange) -> Operation<Sources> {
        let found = sources(self.mover(), keys.clone()).map_ok(|found| Sources {
            holding: found.servers.into_iter().collect(),
            complete: found.complete.into(),
        });
        found.boxed_local()
    }

    fn find_team(
        &self,
        collection: usize,
        request: &TeamRequest,
    ) -> Operation<Option<Candidate<NativeParty>>> {
        let answer = Promise::default();
        let answered = answer.promised();
        self.0.collections[collection].inquiries.put(Inquiry {
            request: request.clone(),
            answer,
        });
        answered.boxed_local()
    }

    fn metrics(&self, keys: &KeyRange) -> Operation<Metrics> {
        let answer = Promise::default();
        let answered = answer.promised();
        self.0.observatory.desk.metrics.send(MetricsQuery {
            keys: keys.clone(),
            answer: Box::new(move |metrics| answer.settle(metrics)),
        });
        answered.boxed_local()
    }

    fn average_shard_bytes(&self) -> Operation<i64> {
        self.0.observatory.average()
    }

    fn hottest(&self, query: &HotQuery) -> Operation<HotShards> {
        let answer = Promise::default();
        let answered = answer.promised();
        self.0.observatory.desk.hottest.send(HottestQuery {
            shards: query.shards.clone(),
            least_reads: query.least_reads,
            most_reads: query.most_reads,
            answer: Box::new(move |found| answer.settle(found)),
        });
        let count = query.count.max(1) as usize;
        let empty_read_penalty = self.0.tuning.empty_read_penalty;
        let hottest = answered.map_ok(move |mut found| {
            let shards = &mut found.shards;
            let density = |shard: &HotShard| density(shard, empty_read_penalty);
            shards.sort_by(|left, right| density(right).total_cmp(&density(left)));
            shards.truncate(count);
            found
        });
        hottest.boxed_local()
    }

    fn processors(&self) -> Operation<Vec<ServerCpu>> {
        let database = self.0.depot.database().0.clone();
        let health = health_of(database, Extent::EveryProcess);
        let usages = health.map_ok(|health| {
            let storages = health.storages.iter();
            let usages = storages.map(|storage| ServerCpu {
                server: id(storage.id),
                usage: storage.processor_usage,
            });
            usages.collect()
        });
        usages.boxed_local()
    }

    fn suspended_balancing(&self) -> Operation<Option<Bytes>> {
        rebalance_ignored(self.mover()).boxed_local()
    }

    fn move_keys(&self, order: Transfer) -> Transferring {
        let mover = self.mover();
        let copied = mover.copied();
        let booking = Booking {
            id: order.mover,
            shipment: Shipment {
                keys: order.keys.clone(),
                team: order.destinations.into(),
                healthy: order.healthy.into(),
                lease: self.0.lease,
                remote: match self.collections() {
                    1 => Switch::Off,
                    _ => Switch::On,
                },
            },
            rivals: Rivals::Respected,
        };
        let moved = Eventual::launch(transfer(mover, booking));
        Transferring {
            moved: moved.into_future().boxed_local(),
            copied: copied.boxed_local(),
        }
    }

    fn clean_up(&self, mover: Id, keys: &KeyRange) -> Operation<()> {
        let order = Salvage {
            id: mover,
            keys: keys.clone(),
            lease: self.0.lease,
            stage: Stage::Clearing,
        };
        let janitor = Rc::new(Sweepers(self.0.sweepers.clone()));
        let cleaning = clean_up(self.mover(), order, Some(janitor));
        Eventual::launch(cleaning).into_future().boxed_local()
    }

    fn cleaning(&self) -> Operation<()> {
        self.0.sweepers.failure().boxed_local()
    }

    fn shards_of(&self, team: &Team) -> Vec<KeyRange> {
        let ownership = self.0.collections[0].ownership.borrow();
        ownership.shards_of(team).collect()
    }

    fn reassign(&self, keys: &KeyRange, teams: &[Team]) {
        let ownership = &self.0.collections[0].ownership;
        ownership.borrow_mut().reassign(keys, teams);
    }

    fn settle(&self, keys: &KeyRange) {
        let ownership = &self.0.collections[0].ownership;
        ownership.borrow_mut().settle(keys);
    }

    fn new_physical_shard(&self, _: u64) -> u64 {
        0
    }

    fn has_physical_shard(&self, _: u64) -> bool {
        false
    }

    fn reusable_physical_shard(&self, _: &Team, _: &Metrics, _: &[u64], _: u64) -> Option<u64> {
        None
    }

    fn counterpart(&self, _: u64, _: &Metrics, _: u64) -> Counterpart {
        Counterpart::Unavailable
    }

    fn place_in_physical_shard(
        &self,
        _: &KeyRange,
        _: Switch,
        _: &[Team],
        _: u64,
        _: &Metrics,
        _: u64,
    ) {
    }
}

struct Yard(Rc<RelocationQueue<NativeWorld>>);

impl Drop for Yard {
    fn drop(&mut self) {
        self.0.dismiss();
    }
}

pub async fn relocate(fleet: Fleet) -> Result<(), Fault> {
    let (orders, counts) = (fleet.orders.clone(), fleet.counts.clone());
    let queue = RelocationQueue::new(NativeWorld(Rc::new(fleet)));
    let yard = Yard(queue.clone());
    let inquired = queue.clone();
    let supply = async move {
        loop {
            let order = orders.next().await?;
            queue.mailbox.orders.send(order);
        }
    };
    let inquiries = async move {
        loop {
            let count = counts.next().await?;
            let answer = Box::new(move |unhealthy: i64| count.settle(Ok(unhealthy as i32)));
            inquired.mailbox.inquiries.send(answer);
        }
    };
    let supply = try_join(supply, inquiries).map_ok(|((), ())| ());
    let dispatcher = Dispatcher::new(yard.0.clone(), supply.boxed_local());
    dispatcher.run().await
}
