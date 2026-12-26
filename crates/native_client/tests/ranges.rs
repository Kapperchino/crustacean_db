use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_bench::dice::Dice;
use crustacean_core::key::successor;
use crustacean_native_client::{
    chart::{Direction, END, Side},
    journey::{Ask, Course, Departure, Ending, Journey, Opening, Reply, Rest, Shard, Stage, Trip},
    limits::{Amount, Limits},
    selector::Selector,
    survey::{Leg, Survey},
};

const ROW_BYTES: i32 = 10;

struct World {
    keys: Vec<Bytes>,
    borders: Vec<Bytes>,
}

fn key(number: u64) -> Bytes {
    Bytes::from(format!("k{number:02}"))
}

impl World {
    fn new(dice: &Dice) -> Self {
        let some = |odds| {
            let kept = (0..40).filter(|_| dice.one_in(odds)).map(key);
            kept.collect::<BTreeSet<_>>()
        };
        let borders = [Bytes::new()].into_iter().chain(some(8)).chain([END]);
        Self {
            keys: some(2).into_iter().collect(),
            borders: borders.collect(),
        }
    }

    fn position(&self, selector: &Selector) -> i64 {
        let below = self.keys.iter().filter(|key| match selector.past_key {
            true => **key <= selector.key,
            false => **key < selector.key,
        });
        below.count() as i64 + i64::from(selector.offset) - 1
    }

    fn read(&self, begin: i64, end: i64, direction: Direction) -> Vec<Bytes> {
        let count = self.keys.len() as i64;
        let from = begin.clamp(0, count) as usize;
        let to = end.clamp(from as i64, count) as usize;
        let mut rows = self.keys[from..to].to_vec();
        if direction == Direction::Backward {
            rows.reverse();
        }
        rows
    }

    fn select(&self, begin: &Selector, end: &Selector, direction: Direction) -> Vec<Bytes> {
        self.read(self.position(begin), self.position(end), direction)
    }

    fn shard(&self, key: &Bytes, side: Side) -> Shard {
        let index = match side {
            Side::Containing => self.borders.partition_point(|border| border <= key),
            Side::Before => self.borders.partition_point(|border| border < key).max(1),
        };
        Shard {
            begin: self.borders[index - 1].clone(),
            end: self.borders[index].clone(),
        }
    }

    fn within(&self, shard: &Shard) -> BTreeSet<Bytes> {
        let inside = |key: &&Bytes| shard.begin <= **key && **key < shard.end;
        self.keys.iter().filter(inside).cloned().collect()
    }

    fn reply(&self, shard: &Shard, ask: &Ask, dice: &Dice) -> (Vec<Bytes>, Reply) {
        let direction = match ask.quota.rows > 0 {
            true => Direction::Forward,
            false => Direction::Backward,
        };
        let held = self.within(shard);
        let all: Vec<Bytes> = self
            .select(&ask.begin, &ask.end, direction)
            .into_iter()
            .filter(|key| held.contains(key))
            .collect();
        let most = (ask.quota.rows.unsigned_abs() as usize)
            .min((ask.quota.bytes.max(1) as usize).div_ceil(ROW_BYTES as usize))
            .min(1 + dice.below(6) as usize);
        let rows: Vec<Bytes> = all.iter().take(most).cloned().collect();
        let reply = Reply {
            amount: Amount {
                rows: rows.len() as i32,
                bytes: rows.len() as i32 * ROW_BYTES,
            },
            first: rows.first().cloned().unwrap_or_default(),
            last: rows.last().cloned().unwrap_or_default(),
            more: rows.len() < all.len(),
        };
        (rows, reply)
    }
}

fn direction(dice: &Dice) -> Direction {
    match dice.one_in(2) {
        true => Direction::Forward,
        false => Direction::Backward,
    }
}

fn limits(dice: &Dice) -> Limits {
    Limits {
        rows: match dice.one_in(3) {
            true => -1,
            false => 1 + dice.below(20) as i32,
        },
        least_rows: dice.below(2) as i32,
        bytes: match dice.one_in(2) {
            true => -1,
            false => 1 + dice.below(120) as i32,
        },
    }
}

struct Travelled {
    rows: Vec<Bytes>,
    ending: Option<Ending>,
}

fn travel(world: &World, mut journey: Journey, dice: &Dice) -> Travelled {
    let mut rows = Vec::new();
    let mut stage = Stage::Continue;
    while stage == Stage::Continue {
        stage = match journey.course() {
            Course::Arrived => Stage::Finish(Ending {
                delivery: crustacean_native_client::journey::Delivery::InParts,
                rest: Rest::Nothing,
                through: None,
            }),
            Course::Locate(sought) => {
                let shard = world.shard(&sought.key, sought.side);
                let ask = journey.ask(shard.clone(), 80);
                let (read, reply) = world.reply(&shard, &ask, dice);
                rows.extend(read);
                journey.digest(&reply).unwrap()
            }
        };
    }
    Travelled {
        rows,
        ending: match stage {
            Stage::Finish(ending) => Some(ending),
            _ => None,
        },
    }
}

#[test]
fn journeys_read_a_leading_part_of_the_wanted_rows() {
    let dice = Dice::seeded(11);
    let mut finished = 0;
    (0..20_000).for_each(|_| {
        let world = World::new(&dice);
        let bounds = (key(dice.below(40)), key(dice.below(40)));
        let trip = Trip {
            begin: Selector::first_at_or_after(bounds.0.clone().min(bounds.1.clone())),
            end: Selector::first_at_or_after(bounds.0.max(bounds.1)),
            limits: limits(&dice),
            direction: direction(&dice),
        };
        let wanted = world.select(&trip.begin, &trip.end, trip.direction);
        let Departure { journey, opening } = Journey::depart(trip.clone()).unwrap();
        assert_eq!(opening, Opening::Inside);
        let travelled = travel(&world, journey, &dice);
        assert!(wanted.starts_with(&travelled.rows));
        if let Some(ending) = travelled.ending {
            finished += 1;
            if ending.rest == Rest::Nothing {
                assert_eq!(travelled.rows, wanted);
            }
        }
    });
    assert!(finished > 10_000);
}

#[test]
fn surveys_read_every_shard_of_an_exact_range() {
    let dice = Dice::seeded(13);
    (0..20_000).for_each(|_| {
        let world = World::new(&dice);
        let bounds = (key(dice.below(40)), key(dice.below(40)));
        let begin = bounds.0.clone().min(bounds.1.clone());
        let keys = Shard {
            end: bounds.0.max(bounds.1).max(successor(&begin)),
            begin,
        };
        let direction = direction(&dice);
        let limits = limits(&dice);
        let mut wanted: Vec<Bytes> = world.within(&keys).into_iter().collect();
        if direction == Direction::Backward {
            wanted.reverse();
        }
        let mut survey = Survey::new(keys, limits, direction);
        let mut rows = Vec::new();
        let mut leg = Leg::Locate;
        while !matches!(leg, Leg::Finish(_)) {
            if leg == Leg::Locate {
                let Shard { begin, end } = survey.keys().clone();
                let pairs = world.borders.windows(2);
                let mut shards: Vec<Shard> = pairs
                    .map(|pair| Shard {
                        begin: pair[0].clone().max(begin.clone()),
                        end: pair[1].clone().min(end.clone()),
                    })
                    .filter(|shard| shard.begin < shard.end)
                    .collect();
                if direction == Direction::Backward {
                    shards.reverse();
                }
                shards.truncate(2);
                survey.enter(shards);
            }
            let ask = survey.ask(80);
            let (read, reply) = world.reply(survey.shard(), &ask, &dice);
            rows.extend(read);
            leg = survey.digest(&reply).unwrap();
        }
        assert!(wanted.starts_with(&rows));
        if leg == Leg::Finish(Rest::Nothing) {
            assert_eq!(rows, wanted);
        }
    });
}
