mod bench;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bench::Bench;
use crustacean_runtime::event::{Event, Value};
use crustacean_shard_teams::{
    builder::Side,
    chooser::{
        Breadth, Choice, Chooser, Ledger, Occupancy, Pivots, Preference, Queues, Ranking, Request,
        Rules, ShardLimit, Skipped, Sources, Stuck, Verdict, ZeroHealthy,
    },
    condition::Condition,
    figures::{Crew, Figures, InFlight, Metrics, SpaceRules},
    locality::Locality,
    roster::{Roster, ServerId, Standing},
};

const MEGABYTE: i64 = 1024 * 1024;
const PIVOTS: Pivots = Pivots {
    space: 0.0,
    cpu: 100.0,
    least_cpu: f64::MAX,
};

struct Books {
    roster: Rc<RefCell<Roster>>,
    shards: RefCell<Vec<ServerId>>,
    tight: Cell<usize>,
}

impl Ledger for Books {
    fn has_shards(&self, servers: &[ServerId]) -> bool {
        self.shards(servers) > 0
    }

    fn shards(&self, servers: &[ServerId]) -> usize {
        assert!(self.roster.try_borrow_mut().is_ok());
        let shards = self.shards.borrow();
        shards.iter().filter(|id| servers.contains(id)).count()
    }

    fn short_of_space(&self, _pivot: f64) {
        assert!(self.roster.try_borrow_mut().is_ok());
        self.tight.set(self.tight.get() + 1);
    }
}

struct Market {
    roster: Rc<RefCell<Roster>>,
    conditions: Vec<Rc<Condition>>,
    rules: Rules,
    bench: Bench,
    books: Books,
}

fn id(number: u64) -> ServerId {
    ServerId {
        high: number,
        low: 0,
    }
}

fn space() -> SpaceRules {
    SpaceRules {
        cutoff: 0.2,
        target: 0.3,
        least_ratio: 0.05,
        buffer: 0.01,
        least_space: 100 * MEGABYTE,
    }
}

fn metrics(available: i64, load: i64) -> Metrics {
    Metrics {
        load: load * MEGABYTE,
        available: available * MEGABYTE,
        capacity: 1000 * MEGABYTE,
        ..Metrics::default()
    }
}

fn request(breadth: Breadth, disk: Preference) -> Request {
    Request {
        sources: Sources::Ignored,
        breadth,
        disk,
        read: Preference::Higher,
        ranking: Ranking::ByLoad,
        occupancy: Occupancy::Any,
        shard_limit: ShardLimit::Ignored,
        queues: Queues::Ignored,
        inflight_penalty: 1.0,
        complete_sources: Vec::new(),
        paused: None,
        zero_healthy: ZeroHealthy::No,
    }
}

impl Market {
    fn with(teams: &[&[u64]], servers: &[Metrics]) -> Self {
        let mut roster = Roster::default();
        for (index, metrics) in servers.iter().enumerate() {
            let id = id(index as u64 + 1);
            roster.admit(id, Locality::default());
            roster.measure(
                id,
                Figures {
                    metrics: Some(*metrics),
                    ..Figures::default()
                },
            );
        }
        let healthy = |_: &&[u64]| Rc::new(Condition::healthy(0));
        let conditions: Vec<_> = teams.iter().map(healthy).collect();
        for (index, team) in teams.iter().enumerate() {
            let servers = team.iter().copied().map(id).collect();
            roster.raise_team((index as u64).into(), servers, conditions[index].clone());
        }
        let roster = Rc::new(RefCell::new(roster));
        Self {
            roster: roster.clone(),
            conditions,
            rules: Rules {
                space: space(),
                space_pivot: 0.5,
                cpu_pivot: 0.9,
                most_cpu: 100.0,
                queue_percentile: 0.5,
                options: 4,
                tries: 10,
                most_shards: 2,
            },
            bench: Bench::seeded(7),
            books: Books {
                roster,
                shards: RefCell::default(),
                tight: Cell::default(),
            },
        }
    }

    fn chooser(&self) -> Chooser<'_, Bench, Books> {
        Chooser {
            roster: &self.roster,
            rules: self.rules,
            side: Side::Primary,
            host: &self.bench,
            ledger: &self.books,
        }
    }

    fn choose(&self, request: &Request) -> Choice {
        self.chooser().update_pivots(PIVOTS);
        self.chooser().choose(request)
    }

    fn picked(&self, request: &Request) -> Option<u64> {
        match self.choose(request).verdict {
            Verdict::Settled(team) | Verdict::Best(team) => Some(team.into()),
            Verdict::Nothing => None,
        }
    }
}

const TRIOS: [&[u64]; 2] = [&[1, 2, 3], &[2, 3, 4]];

fn four(first: Metrics, rest: Metrics) -> [Metrics; 4] {
    [first, rest, rest, rest]
}

fn from_sources(sources: &[u64]) -> Request {
    Request {
        sources: Sources::Preferred,
        complete_sources: sources.iter().copied().map(id).collect(),
        ..request(Breadth::Sample, Preference::Lower)
    }
}

#[test]
fn stays_on_healthy_complete_sources() {
    let market = Market::with(&TRIOS, &four(metrics(400, 100), metrics(800, 90)));
    assert_eq!(market.picked(&from_sources(&[1, 2, 3])), Some(0));
}

#[test]
fn skips_an_unhealthy_source_team() {
    let market = Market::with(&TRIOS, &four(metrics(400, 100), metrics(800, 90)));
    market.conditions[0].assess(Standing::Unhealthy);
    assert_eq!(market.picked(&from_sources(&[1, 2, 3, 4])), Some(1));
}

#[test]
fn the_true_best_follows_the_preferred_load() {
    let market = Market::with(&TRIOS, &four(metrics(400, 100), metrics(800, 90)));
    let lowest = request(Breadth::Everything, Preference::Lower);
    let highest = request(Breadth::Everything, Preference::Higher);
    assert_eq!(market.picked(&lowest), Some(1));
    assert_eq!(market.picked(&highest), Some(0));
}

#[test]
fn teams_without_room_are_never_offered() {
    let low = metrics(50, 90);
    let high = metrics(800, 90);
    let market = Market::with(&TRIOS, &[high, low, high, low]);
    let lowest = request(Breadth::Everything, Preference::Lower);
    assert_eq!(market.picked(&lowest), None);
    assert_eq!(market.books.tight.get(), 1);
}

#[test]
fn read_load_ranks_before_stored_bytes() {
    let reads = [300, 100, 500, 100, 900];
    let loads = [50, 600, 800, 200, 100];
    let servers: Vec<_> = reads
        .iter()
        .zip(loads)
        .map(|(read_load, load)| Metrics {
            read_load: *read_load,
            ..metrics(800, load)
        })
        .collect();
    let market = Market::with(&[&[1], &[2], &[3], &[4], &[5]], &servers);
    let coolest = Request {
        read: Preference::Lower,
        ranking: Ranking::ByReadLoad,
        ..request(Breadth::Everything, Preference::Lower)
    };
    let hottest = Request {
        ranking: Ranking::ByReadLoad,
        ..request(Breadth::Everything, Preference::Higher)
    };
    assert_eq!(market.picked(&coolest), Some(3));
    assert_eq!(market.picked(&hottest), Some(4));
    let busier = Figures {
        metrics: Some(servers[3]),
        read_in_flight: 50,
        ..Figures::default()
    };
    market.roster.borrow_mut().measure(id(4), busier);
    assert_eq!(market.picked(&coolest), Some(1));
}

#[test]
fn a_paused_wiggling_server_is_the_last_resort() {
    let market = Market::with(&TRIOS, &four(metrics(400, 100), metrics(800, 90)));
    let wiggling = Request {
        paused: Some(id(4)),
        ..request(Breadth::Everything, Preference::Lower)
    };
    assert_eq!(market.picked(&wiggling), Some(0));
}

#[test]
fn full_teams_are_used_only_when_all_are_full() {
    let even = [metrics(800, 100), metrics(800, 90), metrics(800, 90)];
    let market = Market::with(&[&[1], &[2]], &even);
    let limited = Request {
        shard_limit: ShardLimit::Preferred,
        ..request(Breadth::Everything, Preference::Lower)
    };
    market.books.shards.replace(vec![id(2); 3]);
    assert_eq!(market.picked(&limited), Some(0));
    market.books.shards.borrow_mut().extend([id(1); 3]);
    assert_eq!(market.picked(&limited), Some(1));
}

#[test]
fn long_queues_and_unmeasured_teams_are_avoided() {
    let queue = |queue| Metrics {
        queue,
        ..metrics(800, 100 - queue)
    };
    let market = Market::with(&[&[1], &[2], &[3]], &[queue(1), queue(2), queue(3)]);
    let careful = Request {
        queues: Queues::Avoided,
        ..request(Breadth::Everything, Preference::Lower)
    };
    assert_eq!(market.picked(&careful), Some(1));
    let mut roster = market.roster.borrow_mut();
    roster.measure(id(2), Figures::default());
    drop(roster);
    assert_eq!(market.chooser().queue_threshold(), 3);
}

#[test]
fn teams_passed_over_for_their_queues_are_counted_in_every_round() {
    let unmeasured = [metrics(800, 90); 2];
    let market = Market::with(&[&[1], &[2]], &unmeasured);
    let mut roster = market.roster.borrow_mut();
    [1, 2]
        .into_iter()
        .for_each(|server| roster.measure(id(server), Figures::default()));
    drop(roster);
    let careful = Request {
        queues: Queues::Avoided,
        shard_limit: ShardLimit::Preferred,
        ..request(Breadth::Everything, Preference::Higher)
    };
    let sampled = Request {
        breadth: Breadth::Sample,
        ..careful.clone()
    };
    let skipped = |unmeasured| Skipped {
        unmeasured,
        overlong: 0,
    };
    let choice = market.choose(&careful);
    assert!(choice.verdict == Verdict::Nothing);
    assert_eq!(choice.skipped, skipped(4));
    assert_eq!(market.choose(&sampled).skipped, skipped(10));
}

#[test]
fn a_nearly_full_disk_is_reported_even_for_teams_with_long_queues() {
    let unmeasured = Market::with(&[&[1, 2]], &[metrics(250, 10), metrics(250, 10)]);
    let careful = Request {
        queues: Queues::Avoided,
        shard_limit: ShardLimit::Preferred,
        ..request(Breadth::Everything, Preference::Higher)
    };
    unmeasured
        .roster
        .borrow_mut()
        .measure(id(2), Figures::default());
    assert_eq!(unmeasured.picked(&careful), None);
    let events = unmeasured.bench.events.borrow();
    let kinds: Vec<_> = events.iter().map(|event| event.kind).collect();
    assert_eq!(
        kinds,
        [
            c"TeamEligibilityCount",
            c"StorageQueueAwareGotThreshold",
            c"DiskNearCapacity",
            c"GetBestTeamPreferWithinShardLimitFailed",
            c"DiskNearCapacity",
        ]
    );
}

#[test]
fn an_unhealthy_source_team_is_kept_when_nothing_is_healthy() {
    let market = Market::with(&TRIOS, &four(metrics(400, 100), metrics(800, 90)));
    let teams = market.conditions.iter();
    teams.for_each(|team| team.assess(Standing::Unhealthy));
    let choice = market.choose(&Request {
        zero_healthy: ZeroHealthy::Yes,
        ..from_sources(&[2, 3, 4])
    });
    assert!(choice.verdict == Verdict::Settled(1.into()));
    assert_eq!(choice.stuck, Stuck::Cleared);
    let choice = market.choose(&from_sources(&[2, 3, 4]));
    assert!(choice.verdict == Verdict::Nothing);
    assert_eq!(choice.stuck, Stuck::Longer);
}

#[test]
fn a_partial_team_for_a_dropped_shard_is_reported_with_short_names() {
    let market = Market::with(&[&[1, 2, 3]], &[metrics(800, 90); 3]);
    market.conditions[0].assess(Standing::Unhealthy);
    let roster = market.roster.borrow();
    let members = roster.random_team_without(id(1), &market.bench);
    assert_eq!(members, [id(2), id(3)]);
    let events = market.bench.events.borrow();
    let names = "0000000000000002,0000000000000003";
    let told =
        |event: &Event| matches!(&event.details[0].value, Value::Text(text) if text == names);
    assert!(events.iter().any(told));
}

#[test]
fn the_true_best_matches_an_exhaustive_search() {
    (0..200).for_each(|seed| {
        let bench = Bench::seeded(seed);
        let measured = |_| metrics(300 + bench.below(600) as i64, bench.below(900) as i64);
        let servers: Vec<_> = (0..12).map(measured).collect();
        let pairs: Vec<[u64; 2]> = (1..12).map(|first| [first, first + 1]).collect();
        let teams: Vec<&[u64]> = pairs.iter().map(|pair| pair.as_slice()).collect();
        let market = Market::with(&teams, &servers);
        let load = |team: u64| {
            let members = [team as usize, team as usize + 1];
            let figures = members.map(|member| Figures {
                metrics: Some(servers[member]),
                ..Figures::default()
            });
            let crew: Crew<'_> = figures.iter().collect();
            crew.load(InFlight::Counted(1.0), &space(), &bench)
        };
        let picked = market.picked(&request(Breadth::Everything, Preference::Higher));
        let most = (0..11).map(load).max();
        assert_eq!(picked.map(load), most, "seed {seed}");
    });
}
