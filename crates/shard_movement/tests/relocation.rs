mod clock;
mod dice;
mod world;

use std::{cell::Cell, collections::BTreeSet, rc::Rc};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{fault::Fault, tasks::TaskId};
use crustacean_shard_movement::{
    backlog::Backlog,
    census::{Census, Overflow, Part},
    dispatch::Dispatcher,
    identity::Id,
    queue::RelocationQueue,
    relocation::{Agenda, Moment, Order, Relocation, Task},
    tally::Tally,
    tuning::Tuning,
    urgency::{Cause, Motive, Priorities, Urgency},
    workload::{Busyness, Effort},
    world::World,
};
use dice::Dice;
use world::{Bench, SERVERS, order, server, tuning};

const MOTIVES: [Motive; 10] = [
    Motive::RebalanceUnderutilizedTeam,
    Motive::RebalanceOverutilizedTeam,
    Motive::TeamHealthy,
    Motive::PerpetualWiggle,
    Motive::TeamRedundant,
    Motive::MergeShard,
    Motive::TeamUnhealthy,
    Motive::TeamTwoLeft,
    Motive::TeamOneLeft,
    Motive::SplitShard,
];

fn range(dice: &Dice) -> KeyRange {
    let begin = dice.below(23) as u8;
    let end = begin + 1 + dice.below(u64::from(24 - begin).min(5)) as u8;
    KeyRange::new(Bytes::from(vec![begin]), Bytes::from(vec![end])).expect("the ends are ordered")
}

fn wish(bench: &Bench) -> Order {
    let motive = MOTIVES[bench.clock.dice.below(MOTIVES.len() as u64) as usize];
    order(bench, range(&bench.clock.dice), motive)
}

fn abandonment(bench: &Bench) -> Order {
    Order {
        task: Task::Abandon,
        mover: bench.random_id(),
        ..wish(bench)
    }
}

struct Trial {
    bench: Bench,
    queue: Rc<RelocationQueue<Bench>>,
    dispatcher: TaskId,
    outcome: Rc<Cell<Option<Fault>>>,
}

impl Trial {
    fn begin(seed: u64) -> Self {
        let bench = Bench::new(Dice::seeded(seed));
        let queue = RelocationQueue::new(bench.clone());
        let dispatcher = Dispatcher::new(queue.clone(), Box::pin(futures::future::pending()));
        let outcome = Rc::new(Cell::new(None));
        let ending = outcome.clone();
        let dispatcher = TaskId::spawn(dispatcher.run(), move |ended| ending.set(ended.err()));
        queue.mailbox.orders.send(abandonment(&bench));
        Self {
            bench,
            queue,
            dispatcher,
            outcome,
        }
    }

    fn trouble(&self, rounds: usize) {
        (0..rounds).for_each(|_| {
            let wishes = (0..self.bench.clock.dice.below(4)).map(|_| wish(&self.bench));
            self.bench
                .proposals()
                .into_iter()
                .chain(wishes)
                .for_each(|order| {
                    self.bench.define(&order.keys);
                    self.queue.mailbox.orders.send(order);
                });
            self.bench
                .clock
                .run_for(self.bench.clock.dice.below(20) as f64 / 10.0);
        });
    }

    fn check(&self, seed: u64) {
        assert_eq!(
            self.bench.clock.faults(),
            Vec::<String>::new(),
            "seed {seed}"
        );
        assert_eq!(self.outcome.get(), None, "seed {seed}");
    }

    fn end(self) {
        self.dispatcher.cancel();
        self.queue.dismiss();
    }
}

#[test]
fn fractional_parallelism_divides_work_as_upstream_does() {
    let effort = |moves: f64| {
        Effort::new(&Tuning {
            moves_per_source: moves,
            moves_per_destination: moves,
            wiggles_per_source: moves,
            merges_per_team: moves,
            ..tuning(&Dice::seeded(1))
        })
    };
    let shares = |moves| {
        let effort = effort(moves);
        (
            effort.cramped_source,
            effort.pair_source,
            effort.wiggling_source,
            effort.merging_source,
            effort.full_source,
            effort.destination,
        )
    };
    let full = 10_000 / tuning(&Dice::seeded(1)).region_team_size;
    let halved = (f64::from(full) / 2.5) as i32;
    assert_eq!(
        shares(0.5),
        (20_000, 10_000, 20_000, 20_000, 2 * full, Some(20_000))
    );
    assert_eq!(
        shares(1.0),
        (10_000, 5_000, 10_000, 10_000, full, Some(10_000))
    );
    assert_eq!(
        shares(2.5),
        (4_000, 2_000, 4_000, 4_000, halved, Some(4_000))
    );
    assert_eq!(
        shares(0.0),
        (i32::MAX, i32::MAX, i32::MAX, i32::MAX, i32::MAX, None)
    );
    let has_room = |work| Busyness::default().has_room(Urgency(800), work);
    assert!(has_room(effort(0.5).pair_source));
    assert!(!has_room(effort(0.5).cramped_source));
    assert!(!has_room(effort(0.0).full_source));
}

#[test]
fn accounts_return_to_zero_when_relocations_end() {
    let moves: usize = (1..=60)
        .map(|seed| {
            let trial = Trial::begin(seed);
            trial.trouble(60);
            trial.check(seed);
            trial.bench.clock.calm();
            trial.bench.proposals();
            trial.bench.clock.run_for(400.0);
            trial.check(seed);
            let queue = trial.queue.clone();
            assert_eq!(queue.tally.total(), 0, "seed {seed}");
            assert_eq!(queue.tally.unhealthy(), 0, "seed {seed}");
            assert_eq!(queue.backlog.borrow().len(), 0, "seed {seed}");
            assert_eq!(queue.flights.borrow().active, 0, "seed {seed}");
            assert!(queue.flights.borrow().copied.is_empty(), "seed {seed}");
            let labour = queue.labour.borrow();
            [&labour.sources, &labour.destinations]
                .into_iter()
                .flat_map(|workload| workload.ledgers())
                .for_each(|busyness| assert!(busyness.is_idle(), "seed {seed}: {labour:?}"));
            assert_eq!(
                trial.bench.burden(),
                vec![[0, 0]; SERVERS as usize],
                "seed {seed}"
            );
            assert_eq!(trial.bench.unsettled(), 0, "seed {seed}");
            let moves = trial.bench.moves();
            trial.end();
            moves
        })
        .sum();
    assert!(moves > 1000, "relocations move data");
}

#[test]
fn a_dismissed_queue_gives_back_its_data_in_flight() {
    (1..=50).for_each(|seed| {
        let trial = Trial::begin(seed);
        trial.trouble(30);
        let bench = trial.bench.clone();
        trial.end();
        assert!(
            bench.burden().iter().all(|[bytes, _]| *bytes == 0),
            "seed {seed}"
        );
        bench.clock.run_for(100.0);
        assert_eq!(bench.clock.faults(), Vec::<String>::new(), "seed {seed}");
    });
}

fn relocation(bench: &Bench, priorities: &Priorities, motive: Motive, start: f64) -> Relocation {
    let order = order(bench, range(&bench.clock.dice), motive);
    Relocation::new(&order, priorities, Moment(start))
}

#[test]
fn urgent_and_then_older_relocations_launch_first() {
    let bench = Bench::new(Dice::seeded(5));
    let priorities =
        Priorities::new(bench.tuning().urgencies).expect("every motive has its own urgency");
    let launched: Vec<(Urgency, Moment)> = [
        (Motive::MergeShard, 3.0),
        (Motive::SplitShard, 9.0),
        (Motive::MergeShard, 1.0),
        (Motive::TeamOneLeft, 5.0),
        (Motive::SplitShard, 7.0),
    ]
    .into_iter()
    .map(|(motive, start)| relocation(&bench, &priorities, motive, start))
    .collect::<Agenda>()
    .into_iter()
    .map(|relocation| (relocation.urgency, relocation.start))
    .collect();
    assert_eq!(
        launched,
        [(950, 7.0), (950, 9.0), (800, 5.0), (340, 1.0), (340, 3.0)]
            .map(|(urgency, start)| (Urgency(urgency), Moment(start)))
    );
}

#[test]
fn a_replaced_relocation_passes_on_its_health_urgency() {
    let bench = Bench::new(Dice::seeded(9));
    let priorities =
        Priorities::new(bench.tuning().urgencies).expect("every motive has its own urgency");
    let tally = Tally::new(priorities.clone());
    let whole = crustacean_shard_movement::queue::whole();
    let mut backlog = Backlog::new(&whole);
    let keys = range(&bench.clock.dice);
    let [first, second] = [Motive::TeamOneLeft, Motive::SplitShard].map(|motive| {
        let order = order(&bench, keys.clone(), motive);
        Relocation::new(&order, &priorities, Moment(1.0))
    });
    backlog.request(first, &priorities, &tally, &bench.clock);
    let revision = backlog.request(second, &priorities, &tally, &bench.clock);
    let [merged] = &revision.seeking[..] else {
        panic!("one relocation covers the range")
    };
    assert_eq!(merged.urgency, Urgency(950));
    assert_eq!(merged.claims.health, Urgency(800));
    assert_eq!((backlog.len(), tally.total()), (1, 1));
}

#[test]
fn census_lists_servers_up_to_its_limit() {
    let mut census = Census::default();
    let servers: Vec<Id> = (0..6).map(server).collect();
    census.count(&servers, Cause::RebalanceDisk, Part::LaunchedSource);
    census.count(&servers[..2], Cause::RebalanceDisk, Part::LaunchedSource);
    assert_eq!(
        census.of(servers[0], Cause::RebalanceDisk, Part::LaunchedSource),
        2
    );
    assert_eq!(
        census.of(servers[3], Cause::RebalanceDisk, Part::LaunchedSource),
        1
    );
    let events = census.report(4, Overflow::Summarized);
    let kinds: BTreeSet<_> = events.iter().map(|event| event.kind).collect();
    assert_eq!(events.len(), 5);
    assert_eq!(
        kinds,
        BTreeSet::from([c"DDQueueServerCounter", c"DDQueueServerCounterTooMany"])
    );
}
