mod clock;
mod dice;

use std::collections::BTreeSet;

use bytes::Bytes;
use clock::Clock;
use crustacean_core::key::KeyRange;
use crustacean_runtime::host::{Host, Hosted, Operation};
use crustacean_shard_movement::{
    identity::Id,
    limits::{Bounds, Limits},
    metrics::Metrics,
    partition::span,
    physical::{Ground, PhysicalShards, PhysicalTuning},
    survey::{Meter, Reading},
    team::{Side, Team},
    territory::{Change, Novelty, Residence},
    tuning::Switch,
    world::Counterpart,
};
use dice::Dice;

const PLACES: usize = 24;
const SHARDS: u64 = 6;
const LARGEST: i64 = 1000;

#[derive(Clone)]
struct Field {
    clock: Clock,
    limits: Limits,
    tuning: PhysicalTuning,
}

impl Field {
    fn new(seed: u64) -> Self {
        let clock = Clock::new(Dice::seeded(seed));
        clock.calm();
        Self {
            clock,
            limits: Limits {
                busy_writes: 1000,
                quiet_writes: 100,
                hot_reads: 1,
                hot_read_count: 1,
                read_count_step: 1,
                key_server_bytes: 1,
                size_ratio: 4,
                smallest_shard: 100,
                bytes_per_root: 2,
                largest_shard: 2000,
                largest_big_shard: 0,
                big_shards: Switch::Off,
                read_density: 8.0,
                average_interval: 0.1,
                read_jitter: 0.1,
            },
            tuning: PhysicalTuning {
                largest_shard: LARGEST,
                transition_time: 10.0,
            },
        }
    }
}

impl Hosted for Field {
    type Host = Clock;

    fn host(&self) -> &Clock {
        &self.clock
    }
}

impl Meter for Field {
    fn limits(&self) -> &Limits {
        &self.limits
    }

    fn read(&self, _keys: &KeyRange, _bounds: &Bounds, _pieces: i32) -> Operation<Reading> {
        self.clock.soon(Reading::Measured(weight(1)))
    }
}

impl Ground for Field {
    fn physical_tuning(&self) -> &PhysicalTuning {
        &self.tuning
    }

    fn random_bits(&self) -> u64 {
        self.clock.dice.roll()
    }
}

fn place(number: usize) -> Bytes {
    match number {
        0 => Bytes::new(),
        PLACES => Bytes::from_static(b"\xff\xff"),
        _ => Bytes::copy_from_slice(&[number as u8]),
    }
}

fn places(begin: usize, end: usize) -> KeyRange {
    span(&place(begin), &place(end))
}

fn teams(shard: u64) -> Vec<Team> {
    let team = |side, offset| Team::new(&[Id([shard % 3 + offset, 1])], side);
    match shard % 2 {
        0 => vec![team(Side::Primary, 0), team(Side::Remote, 10)],
        _ => vec![team(Side::Primary, 0)],
    }
}

fn weight(bytes: i64) -> Metrics {
    Metrics::of_bytes(bytes)
}

#[test]
fn ranges_live_where_they_were_last_moved() {
    (1..=80).for_each(|seed| {
        let field = Field::new(seed);
        let dice = field.clock.dice.clone();
        let mut shards = PhysicalShards::new(field.clone(), field.now());
        let mut homes = [1; PLACES];
        shards.restore(&places(0, PLACES), &teams(1), 1);
        (0..60).for_each(|_| {
            let begin = dice.below(PLACES as u64) as usize;
            let end = begin + 1 + dice.below((PLACES - begin) as u64) as usize;
            let shard = 1 + dice.below(SHARDS);
            shards.move_in(&places(begin, end), &teams(shard), shard, weight(0));
            homes[begin..end].fill(shard);
            field.clock.run_for(1.0);
        });
        shards.clean_up();
        let used: BTreeSet<u64> = homes.into_iter().collect();
        (1..=SHARDS).for_each(|shard| {
            assert_eq!(shards.contains(shard), used.contains(&shard), "{seed}");
            let primary = &teams(shard)[0];
            let owned = shards.reusable(primary, &weight(0), &[]);
            let expected = used.iter().any(|used| teams(*used)[0] == *primary);
            assert_eq!(owned.is_some(), expected, "{seed}");
        });
        shards.log();
        assert!(field.clock.faults().is_empty());
    });
}

#[test]
fn full_shards_take_nothing_more() {
    let field = Field::new(1);
    let mut shards = PhysicalShards::new(field.clone(), field.now());
    shards.restore(&places(0, PLACES), &teams(1), 1);
    shards.move_in(&places(0, 5), &teams(2), 2, weight(LARGEST));
    assert_eq!(shards.reusable(&teams(2)[0], &weight(0), &[]), Some(2));
    assert_eq!(shards.reusable(&teams(2)[0], &weight(0), &[2]), None);
    assert_eq!(shards.reusable(&teams(2)[0], &weight(1), &[]), None);
    assert!(matches!(
        shards.counterpart(2, &weight(1)),
        Counterpart::Unavailable
    ));
    assert!(matches!(
        shards.counterpart(2, &weight(0)),
        Counterpart::Paired(_)
    ));
    assert!(matches!(
        shards.counterpart(3, &weight(1)),
        Counterpart::Unpaired
    ));
}

#[test]
fn a_range_leaves_a_shared_shard_that_grows_too_large() {
    let field = Field::new(1);
    let mut shards = PhysicalShards::new(field.clone(), field.now());
    shards.restore(&places(0, 5), &teams(2), 2);
    let first = places(0, 5);
    let grow = |shards: &mut PhysicalShards<Field>, keys: &KeyRange, bytes| {
        shards.register(&Change {
            keys,
            new: weight(bytes),
            old: weight(0),
            novelty: Novelty::Known,
        })
    };
    assert_eq!(grow(&mut shards, &first, LARGEST + 1), Residence::Stays);
    shards.restore(&places(5, 9), &teams(2), 2);
    assert_eq!(grow(&mut shards, &first, 0), Residence::MustLeave);
}

#[test]
fn fresh_ids_are_valid() {
    let field = Field::new(9);
    let shards = PhysicalShards::new(field.clone(), field.now());
    let fresh: BTreeSet<u64> = (0..100).map(|_| shards.fresh_id()).collect();
    assert_eq!(fresh.len(), 100);
    assert!(!fresh.contains(&0));
}
