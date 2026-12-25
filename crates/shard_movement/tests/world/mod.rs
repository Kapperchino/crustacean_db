use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ffi::CStr,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::Value,
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use crustacean_shard_movement::{
    identity::Id,
    metrics::Metrics,
    ownership::Ownership,
    queue::whole,
    reasons::SERVER_REMOVED,
    relocation::{Order, Task},
    team::Team,
    tuning::{Switch, Tuning},
    urgency::{Cause, Condition, Motive, Urgency},
    world::{
        Candidate, Counterpart, Hosting, HotQuery, HotShard, HotShards, InFlight, Note, Party,
        Proposal, Search, ServerCpu, Sources, TeamRequest, Transfer, Transferring, World,
    },
};
use futures::future::ready;

use crate::{
    clock::{Clock, Weather},
    dice::Dice,
};

pub const SERVERS: u64 = 8;
const REGION: usize = 3;

#[derive(Default)]
struct Load {
    bytes: Cell<i64>,
    reads: Cell<i64>,
}

struct State {
    ownership: RefCell<Ownership>,
    loads: BTreeMap<Id, Load>,
    proposals: RefCell<Vec<Order>>,
    moves: Cell<usize>,
    tuning: Tuning,
}

#[derive(Clone)]
pub struct Bench {
    pub clock: Clock,
    state: Rc<State>,
}

#[derive(Clone)]
pub struct Crowd {
    servers: Rc<[Id]>,
    bench: Bench,
}

pub struct Silent;

impl Note for Silent {
    fn add(&mut self, _name: &'static CStr, _value: Value) {}
}

pub fn server(number: u64) -> Id {
    Id([number + 1, 77])
}

fn coin(dice: &Dice) -> Switch {
    match dice.one_in(2) {
        true => Switch::On,
        false => Switch::Off,
    }
}

pub fn tuning(dice: &Dice) -> Tuning {
    let mut urgencies = [Urgency::NONE; Motive::ALL.len()];
    [
        (Motive::RecoverMove, 110),
        (Motive::RebalanceUnderutilizedTeam, 120),
        (Motive::RebalanceReadUnderutilizedTeam, 121),
        (Motive::RebalanceOverutilizedTeam, 122),
        (Motive::RebalanceReadOverutilizedTeam, 123),
        (Motive::RebalanceStorageQueue, 124),
        (Motive::TeamHealthy, 140),
        (Motive::PerpetualWiggle, 141),
        (Motive::TeamContainsUndesiredServer, 150),
        (Motive::TeamRedundant, 200),
        (Motive::MergeShard, 340),
        (Motive::PopulateRegion, 600),
        (Motive::TeamUnhealthy, 700),
        (Motive::TeamTwoLeft, 709),
        (Motive::TeamOneLeft, 800),
        (Motive::TeamFailed, 805),
        (Motive::TeamNoneLeft, 809),
        (Motive::SplitShard, 950),
        (Motive::EnforceMoveOutOfPhysicalShard, 960),
    ]
    .into_iter()
    .for_each(|(motive, urgency)| urgencies[motive as usize] = Urgency(urgency));
    Tuning {
        urgencies,
        team_size: REGION as i32,
        region_team_size: REGION as i32,
        moves_per_source: 2.0,
        moves_per_destination: 10.0,
        wiggles_per_source: 2.0,
        merges_per_team: 6.0,
        source_fetches: 4,
        balancing_moves: 5,
        balancing_attempts: 10,
        hot_shards: 5,
        read_moves_per_source: 20,
        counted_servers: 4.0,
        total_needed_servers: coin(dice),
        encoded_locations: coin(dice),
        physical_shards: Switch::Off,
        physical_experiment: Switch::Off,
        storage_queue_aware: Switch::Off,
        prefer_idle_readers: Switch::On,
        read_sampling: coin(dice),
        verbose: coin(dice),
        counters_summarized: Switch::On,
        minimum_shard_bytes: 1,
        window_samples: 16,
        empty_read_penalty: 20,
        physical_move_odds: 0.0,
        unhealthy_best_odds: 0.5,
        redundant_best_odds: 0.5,
        healthy_penalty: 1.0,
        unhealthy_penalty: 500.0,
        critical_penalty: 1000.0,
        least_space_ratio: 0.05,
        overload_pause: 0.2,
        stuck_pause: 1.0,
        retry_pause: 0.1,
        checkup_interval: 0.5,
        metrics_interval: 12.0,
        logging_interval: 5.0,
        counting_interval: 60.0,
        rate_interval: 120.0,
        shortest_balancing_interval: 1.0,
        longest_balancing_interval: 10.0,
        switch_interval: 5.0,
        read_difference: 0.3,
        read_shard_fraction: 0.2,
        least_shard_reads: 100.0,
        least_cpu: 15.0,
    }
}

impl Bench {
    pub fn new(dice: Dice) -> Self {
        let state = State {
            ownership: RefCell::new(Ownership::new(&whole())),
            loads: (0..SERVERS)
                .map(|number| (server(number), Load::default()))
                .collect(),
            proposals: RefCell::default(),
            moves: Cell::new(0),
            tuning: tuning(&dice),
        };
        Self {
            clock: Clock::new(dice),
            state: Rc::new(state),
        }
    }

    pub fn moves(&self) -> usize {
        self.state.moves.get()
    }

    pub fn define(&self, shard: &KeyRange) {
        self.state.ownership.borrow_mut().define(shard);
    }

    pub fn proposals(&self) -> Vec<Order> {
        self.state.proposals.take()
    }

    pub fn burden(&self) -> Vec<[i64; 2]> {
        self.state
            .loads
            .values()
            .map(|load| [load.bytes.get(), load.reads.get()])
            .collect()
    }

    pub fn unsettled(&self) -> usize {
        self.state
            .ownership
            .borrow()
            .segments()
            .filter(|segment| !segment.value.previous.is_empty())
            .count()
    }

    fn crowd(&self) -> Rc<[Id]> {
        let first = self.clock.dice.below(SERVERS);
        (0..REGION as u64)
            .map(|step| server((first + step) % SERVERS))
            .collect()
    }

    fn measure(&self, keys: &KeyRange) -> Metrics {
        let weight = keys
            .begin()
            .iter()
            .chain(keys.end())
            .fold(7_i64, |weight, byte| (weight * 31 + i64::from(*byte)) % 997);
        Metrics {
            bytes: weight * 1000,
            bytes_written: weight,
            ios: weight,
            bytes_read: weight * 50,
            reads: weight,
        }
    }
}

impl Party for Crowd {
    fn servers(&self) -> Rc<[Id]> {
        self.servers.clone()
    }

    fn is_healthy(&self) -> bool {
        !self.bench.clock.storms(6)
    }

    fn space_ratio(&self) -> f64 {
        0.5
    }

    fn add_data_in_flight(&self, bytes: i64) {
        self.servers.iter().for_each(|server| {
            let load = &self.bench.state.loads[server].bytes;
            load.set(load.get() + bytes);
        });
    }

    fn add_reads_in_flight(&self, reads: i64) {
        self.servers.iter().for_each(|server| {
            let load = &self.bench.state.loads[server].reads;
            load.set(load.get() + reads);
        });
    }

    fn load_bytes(&self, _in_flight: InFlight) -> i64 {
        self.bench.clock.dice.below(5_000_000) as i64
    }

    fn read_load(&self, _in_flight: InFlight) -> f64 {
        self.bench.clock.dice.below(5_000_000) as f64
    }

    fn refresh(&self) -> Operation<()> {
        self.bench.clock.soon(())
    }

    fn description(&self) -> String {
        format!("{:?}", self.servers)
    }
}

impl Hosted for Bench {
    type Host = Clock;

    fn host(&self) -> &Clock {
        &self.clock
    }
}

impl World for Bench {
    type Party = Crowd;
    type Note = Silent;

    fn tuning(&self) -> &Tuning {
        &self.state.tuning
    }

    fn collections(&self) -> usize {
        1
    }

    fn is_suspicious(&self) -> bool {
        true
    }

    fn is_hurried(&self) -> bool {
        false
    }

    fn random_bits(&self) -> u64 {
        self.clock.dice.roll()
    }

    fn random_id(&self) -> Id {
        Id([self.clock.dice.roll(), self.clock.dice.roll()])
    }

    fn note(&self, _kind: &'static CStr, _quiet: f64) -> Silent {
        Silent
    }

    fn publish(&self, _condition: Condition, _state: Switch) {}

    fn propose(&self, proposal: Proposal) {
        self.state.proposals.borrow_mut().push(Order {
            keys: proposal.keys.clone(),
            urgency: self.state.tuning.urgencies[proposal.motive as usize],
            task: Task::Relocate,
            mover: Id::NONE,
            cause: proposal.cause,
            motive: proposal.motive,
            trace: proposal.trace,
        });
    }

    fn watch_duration(&self, _seconds: f64) {}

    fn sources(&self, _keys: &KeyRange) -> Operation<Sources> {
        let holding = self.crowd();
        self.clock.soon(Sources {
            complete: holding.clone(),
            holding,
        })
    }

    fn find_team(
        &self,
        _collection: usize,
        request: &TeamRequest,
    ) -> Operation<Option<Candidate<Crowd>>> {
        let servers = match request {
            TeamRequest::Search(Search { .. }) => self.crowd(),
            TeamRequest::Named { servers, .. } => servers.clone(),
        };
        let candidate = (!self.clock.storms(8)).then(|| Candidate {
            party: Crowd {
                servers,
                bench: self.clone(),
            },
            hosting: Hosting::Lacks,
        });
        self.clock.after(self.uniform() * 0.1, || Ok(candidate))
    }

    fn metrics(&self, keys: &KeyRange) -> Operation<Metrics> {
        self.clock.soon(self.measure(keys))
    }

    fn average_shard_bytes(&self) -> Operation<i64> {
        Box::pin(ready(Ok(1)))
    }

    fn hottest(&self, query: &HotQuery) -> Operation<HotShards> {
        self.clock.soon(HotShards {
            shards: query
                .shards
                .iter()
                .take(query.count as usize)
                .map(|keys| HotShard {
                    keys: keys.clone(),
                    metrics: self.measure(keys),
                })
                .collect(),
            least_reads: 0.0,
            most_reads: 0.0,
        })
    }

    fn processors(&self) -> Operation<Vec<ServerCpu>> {
        self.clock.soon(
            (0..SERVERS)
                .map(|number| ServerCpu {
                    server: server(number),
                    usage: 50.0,
                })
                .collect(),
        )
    }

    fn suspended_balancing(&self) -> Operation<Option<Bytes>> {
        let setting = match self.clock.weather() {
            Weather::Stormy => None,
            Weather::Calm => Some(Bytes::from_static(b"on")),
        };
        self.clock.soon(setting)
    }

    fn move_keys(&self, _transfer: Transfer) -> Transferring {
        self.state.moves.set(self.state.moves.get() + 1);
        let copying = self.uniform() * 3.0;
        let checkup = self.state.tuning.checkup_interval;
        match self.clock.storms(6) {
            true => Transferring {
                copied: self.clock.after(copying + checkup, || Ok(())),
                moved: self
                    .clock
                    .after(checkup * 0.9, || Err(Fault::genuine(SERVER_REMOVED))),
            },
            false => Transferring {
                copied: self.clock.after(copying, || Ok(())),
                moved: self.clock.after(copying + self.uniform(), || Ok(())),
            },
        }
    }

    fn clean_up(&self, _mover: Id, _keys: &KeyRange) -> Operation<()> {
        self.clock.soon(())
    }

    fn cleaning(&self) -> Operation<()> {
        Box::pin(futures::future::pending())
    }

    fn shards_of(&self, team: &Team) -> Vec<KeyRange> {
        self.state.ownership.borrow().shards_of(team).collect()
    }

    fn reassign(&self, keys: &KeyRange, teams: &[Team]) {
        self.state.ownership.borrow_mut().reassign(keys, teams);
    }

    fn settle(&self, keys: &KeyRange) {
        self.state.ownership.borrow_mut().settle(keys);
    }

    fn new_physical_shard(&self, _debug: u64) -> u64 {
        self.clock.dice.roll()
    }

    fn has_physical_shard(&self, _shard: u64) -> bool {
        false
    }

    fn reusable_physical_shard(
        &self,
        _team: &Team,
        _metrics: &Metrics,
        _excluded: &[u64],
        _debug: u64,
    ) -> Option<u64> {
        None
    }

    fn counterpart(&self, _shard: u64, _metrics: &Metrics, _debug: u64) -> Counterpart {
        Counterpart::Unpaired
    }

    fn place_in_physical_shard(
        &self,
        _keys: &KeyRange,
        _restored: Switch,
        _teams: &[Team],
        _shard: u64,
        _metrics: &Metrics,
        _debug: u64,
    ) {
    }
}

pub fn order(bench: &Bench, keys: KeyRange, motive: Motive) -> Order {
    Order {
        keys,
        urgency: bench.tuning().urgencies[motive as usize],
        task: Task::Relocate,
        mover: Id::NONE,
        cause: Cause::Other,
        motive,
        trace: bench.random_id(),
    }
}
