mod clock;
mod dice;
mod land;

use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use clock::Clock;
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;
use crustacean_shard_movement::{
    jobs::Job,
    limits::{Limits, Traffic},
    metrics::Metrics,
    partition::{covers, span},
    patrol::{Desk, Patrol, Tenant},
    queue::whole,
    surveys::{HottestQuery, ListQuery, MetricsQuery},
    territory::Territory,
    tracker::ShardTracker,
    urgency::Motive,
    world::HotShards,
};
use dice::Dice;
use land::{BOUNDARY, Contents, Land, limits};

struct Trial {
    land: Land,
    tracker: Rc<ShardTracker<Land>>,
    desk: Rc<Desk>,
    patrol: Option<Job>,
}

impl Trial {
    fn begin(seed: u64) -> Self {
        let land = Land::new(Clock::new(Dice::seeded(seed)));
        let tracker = ShardTracker::new(land.clone());
        let desk = Rc::<Desk>::default();
        let starts = [&[][..], &[0x20], &[0x70], &[0xff], &[0xff, 0x10]]
            .into_iter()
            .map(Bytes::copy_from_slice)
            .chain([whole().end().clone()])
            .collect();
        let supply = Box::pin(futures::future::pending());
        let patrol = Patrol::new(tracker.clone(), desk.clone(), supply).run(starts);
        Self {
            land,
            tracker,
            desk,
            patrol: Some(Job::start(patrol)),
        }
    }

    fn disturb(&self) {
        let dice = &self.land.clock.dice;
        let writes = match dice.below(4) {
            0 => 200,
            1 => 40,
            _ => 0,
        };
        self.land.rewrite(Contents {
            bytes: dice.below(120) as i64,
            writes,
        });
        self.land.change_health(dice.below(2) as i64);
        self.land.clock.run_for(dice.below(30) as f64 / 5.0);
    }

    fn settle(&self) {
        self.land.clock.calm();
        self.land.change_health(0);
        self.land.clock.run_for(300.0);
    }

    fn known(&self) -> Vec<(KeyRange, Metrics)> {
        self.tracker
            .gauges_within(&whole())
            .into_iter()
            .map(|shard| {
                let known = shard.gauge.get().expect("a quiet shard is measured");
                (shard.keys, known.metrics)
            })
            .collect()
    }
}

impl Drop for Trial {
    fn drop(&mut self) {
        self.patrol.take();
        self.tracker.dismiss();
        self.land.abandon();
    }
}

fn bytes(shards: &[(KeyRange, Metrics)]) -> i64 {
    shards.iter().map(|(_, metrics)| metrics.bytes).sum()
}

#[test]
fn estimates_equal_the_sum_of_the_measured_shards() {
    (1..=60).for_each(|seed| {
        let trial = Trial::begin(seed);
        (0..25).for_each(|_| trial.disturb());
        trial.settle();
        let known = trial.known();
        assert_eq!(trial.tracker.database_bytes.get(), bytes(&known), "{seed}");
        assert_eq!(trial.land.failures(), 0);
        assert!(trial.land.clock.faults().is_empty());
    });
}

#[test]
fn requests_wait_until_every_shard_is_measured() {
    (1..=20).for_each(|seed| {
        let trial = Trial::begin(seed);
        assert!(!trial.land.is_admitting(), "{seed}");
        while !trial.land.is_admitting() {
            assert_eq!(trial.tracker.database_bytes.get(), 0, "{seed}");
            trial.land.clock.run_for(0.01);
        }
        assert!(trial.tracker.database_bytes.get() > 0, "{seed}");
    });
}

#[test]
fn shards_partition_the_keys_and_follow_their_bounds() {
    (1..=60).for_each(|seed| {
        let trial = Trial::begin(seed);
        (0..25).for_each(|_| trial.disturb());
        trial.settle();
        let shards = trial.land.shards();
        let boundary = Bytes::from_static(BOUNDARY);
        assert_eq!(shards.first().map(KeyRange::begin), Some(whole().begin()));
        assert_eq!(shards.last().map(KeyRange::end), Some(whole().end()));
        assert!(
            shards
                .windows(2)
                .all(|pair| pair[0].end() == pair[1].begin())
        );
        assert!(shards.iter().any(|shard| *shard.begin() == boundary));
        let tracked: Vec<KeyRange> = trial.known().into_iter().map(|(keys, _)| keys).collect();
        assert_eq!(tracked, shards);
        let size = trial.land.shard_size().expect("the shard size is known");
        shards.iter().for_each(|shard| {
            let most = limits().shard_bounds(shard, size).max.bytes;
            let slack = most / 10 + limits().smallest_shard;
            assert!(
                trial.land.measure(shard).bytes <= most + slack,
                "{seed} {shard:?}"
            );
        });
    });
}

#[test]
fn every_split_and_merge_asks_for_a_relocation() {
    let motives = RefCell::new((0, 0));
    (1..=20).for_each(|seed| {
        let trial = Trial::begin(seed);
        trial.land.clock.run_for(20.0);
        trial.land.requests();
        let mut shards = trial.land.shards();
        (0..40).for_each(|_| {
            trial.disturb();
            let next = trial.land.shards();
            let requests = trial.land.requests();
            let merged = next.iter().filter(|shard| !shards.contains(shard));
            merged
                .filter(|shard| shards.iter().any(|old| covers(shard, old)))
                .for_each(|shard| {
                    let asked = requests.iter().any(|request| {
                        covers(shard, &request.keys) || covers(&request.keys, shard)
                    });
                    assert!(asked, "{seed} {shard:?}");
                });
            requests.iter().for_each(|request| {
                let mut seen = motives.borrow_mut();
                match request.motive {
                    Motive::SplitShard => seen.0 += 1,
                    Motive::MergeShard => seen.1 += 1,
                    _ => panic!("unexpected {request:?}"),
                }
            });
            shards = next;
        });
    });
    let (splits, merges) = motives.into_inner();
    assert!(splits > 50 && merges > 50, "{splits} {merges}");
}

#[test]
fn a_new_tenant_gets_its_own_shards() {
    (1..=30).for_each(|seed| {
        let trial = Trial::begin(seed);
        trial.land.clock.run_for(20.0);
        let tenant = span(&Bytes::from_static(&[0x33]), &Bytes::from_static(&[0x34]));
        let answered = Rc::new(RefCell::new(0));
        let count = answered.clone();
        trial.desk.tenants.send(Tenant {
            keys: tenant.clone(),
            answer: Box::new(move || *count.borrow_mut() += 1),
        });
        assert_eq!(*answered.borrow(), 1);
        let shards = trial.land.shards();
        assert!(shards.contains(&tenant), "{seed}");
    });
}

#[test]
fn surveys_answer_from_the_measured_shards() {
    (1..=30).for_each(|seed| {
        let trial = Trial::begin(seed);
        trial.settle();
        let known = trial.known();
        let totals = Rc::new(RefCell::new(Vec::new()));
        let kept = totals.clone();
        trial.desk.metrics.send(MetricsQuery {
            keys: whole(),
            answer: Box::new(move |total: Result<Metrics, Fault>| {
                kept.borrow_mut().push(total.expect("shards are measured"));
            }),
        });
        assert_eq!(totals.borrow()[0].bytes, bytes(&known));
        let lists = Rc::new(RefCell::new(Vec::new()));
        let kept = lists.clone();
        trial.desk.lists.send(ListQuery {
            keys: whole(),
            limit: 3,
            answer: Box::new(move |list| {
                *kept.borrow_mut() = list.expect("shards are measured");
            }),
        });
        let listed: Vec<KeyRange> = lists
            .borrow()
            .iter()
            .map(|shard| shard.keys.clone())
            .collect();
        let expected: Vec<KeyRange> = known.iter().take(3).map(|(keys, _)| keys.clone()).collect();
        assert_eq!(listed, expected);
        let ranks: Rc<RefCell<Vec<HotShards>>> = Rc::default();
        let kept = ranks.clone();
        trial.desk.hottest.send(HottestQuery {
            shards: Vec::new(),
            least_reads: 0.0,
            most_reads: 1000.0,
            answer: Box::new(move |found| kept.borrow_mut().push(found.expect("nothing fails"))),
        });
        let ranks = ranks.borrow();
        assert!(ranks[0].shards.is_empty());
        assert_eq!((ranks[0].least_reads, ranks[0].most_reads), (-1.0, -1.0));
    });
}

#[test]
fn the_hottest_search_gives_way_after_every_shard() {
    let trial = Trial::begin(1);
    trial.settle();
    let shards: Vec<KeyRange> = trial.known().into_iter().map(|(keys, _)| keys).collect();
    let compared = shards.len().min(10);
    let before = trial.land.clock.turns();
    trial.desk.hottest.send(HottestQuery {
        shards,
        least_reads: 0.0,
        most_reads: 1000.0,
        answer: Box::new(|found| assert!(found.is_ok())),
    });
    assert_eq!(trial.land.clock.turns() - before, compared);
}

#[test]
fn the_lower_bound_is_rounded_once() {
    let limits = Limits {
        smallest_shard: 200_000,
        ..limits()
    };
    let least = |bytes| {
        let watch = limits.watch(Some(Metrics::of_bytes(bytes)), Traffic::Low);
        watch.bounds.min.bytes
    };
    assert_eq!(least(21_500), 1_499);
    assert_eq!(least(36_384), 16_383);
    assert_eq!(least(36_385), 16_385);
    assert_eq!(least(20_000), 0);
}

#[test]
fn a_failed_check_in_a_watcher_fails_the_tracker() {
    let trial = Trial::begin(1);
    let failure = trial.tracker.failure.promised();
    trial.tracker.enlist(async { panic!("broken") });
    assert_eq!(failure.outcome(), Some(Err(Fault::INTERNAL)));
}
