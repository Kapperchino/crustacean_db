use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_bench::dice::Dice;
use crustacean_core::{key::KeyRange, range_map::Segment};
use crustacean_resolver::split::Edge;
use crustacean_sequencer::layout::{Candidate, Layout, Move, ResolverId, Route};

const END: &[u8] = b"\xff";

fn key(dice: &Dice) -> Bytes {
    Bytes::from(vec![dice.below(24) as u8])
}

fn range(dice: &Dice) -> KeyRange {
    KeyRange::covering(key(dice), [key(dice)])
}

fn front(shard: &Segment<ResolverId>) -> Option<Candidate> {
    Some(Candidate {
        range: shard.range.clone(),
        edge: Edge::Front,
    })
}

fn back(shard: &Segment<ResolverId>) -> Option<Candidate> {
    Some(Candidate {
        range: shard.range.clone(),
        edge: Edge::Back,
    })
}

fn expected(shards: &[Segment<ResolverId>], route: Route, moved: &[Move]) -> Option<Candidate> {
    let fresh = |shard: &Segment<ResolverId>| {
        !moved.contains(&Move {
            range: shard.range.clone(),
            to: route.to,
        })
    };
    let mut found = None;
    let mut borders = BTreeSet::new();
    for index in 1..shards.len() {
        let (before, after) = (&shards[index - 1], &shards[index]);
        if found.is_none() {
            if after.value == route.from && before.value == route.to && fresh(after) {
                found = front(after);
            } else if after.value == route.to && before.value == route.from && fresh(before) {
                found = back(before);
            }
        }
        if after.value == route.to {
            borders.insert(before.value);
        }
        if before.value == route.to {
            borders.insert(after.value);
        }
    }
    for index in 1..shards.len() {
        let (before, after) = (&shards[index - 1], &shards[index]);
        if found.is_none() {
            if after.value == route.from && !borders.contains(&before.value) && fresh(after) {
                found = front(after);
            } else if before.value == route.from && !borders.contains(&after.value) && fresh(before)
            {
                found = back(before);
            }
        }
    }
    for shard in shards {
        if found.is_none() && shard.value == route.from && fresh(shard) {
            found = front(shard);
        }
    }
    found
}

#[test]
fn a_single_shard_is_offered_once() {
    let keys = KeyRange::until_key(Bytes::from_static(END));
    let layout = Layout::new(keys.clone());
    let route = Route {
        from: ResolverId(0),
        to: ResolverId(1),
    };
    let offered = layout.candidate(route, &[]);
    assert_eq!(
        offered,
        Some(Candidate {
            range: keys.clone(),
            edge: Edge::Front
        })
    );
    let moved = [Move {
        range: keys,
        to: ResolverId(1),
    }];
    assert_eq!(layout.candidate(route, &moved), None);
}

#[test]
fn candidates_match_the_original_search() {
    for seed in 1..=400 {
        let dice = Dice::seeded(seed);
        let resolvers = 2 + dice.below(4);
        let mut layout = Layout::new(KeyRange::until_key(Bytes::from_static(END)));
        for _ in 0..40 {
            let from = dice.below(resolvers) as usize;
            let to = (from + 1 + dice.below(resolvers - 1) as usize) % resolvers as usize;
            let route = Route {
                from: ResolverId(from),
                to: ResolverId(to),
            };
            let shards: Vec<_> = layout.shards().collect();
            let mut moved: Vec<Move> = shards
                .iter()
                .filter(|_| dice.one_in(4))
                .map(|shard| Move {
                    range: shard.range.clone(),
                    to: ResolverId(dice.below(resolvers) as usize),
                })
                .collect();
            moved.push(Move {
                range: range(&dice),
                to: route.to,
            });
            assert_eq!(
                layout.candidate(route, &moved),
                expected(&shards, route, &moved)
            );
            layout.apply(&Move {
                range: range(&dice),
                to: route.to,
            });
        }
    }
}
