mod dice;

use crustacean_core::{tag::Locality, version::Version};
use crustacean_log_system::{
    history::Reach,
    takeover::{Assessment, Kept, Origin, Region, Site},
};
use dice::Dice;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Logs {
    origin: Origin,
    locality: i8,
    reach: Reach,
    start: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Epoch {
    sets: Vec<Logs>,
    begin: i64,
    end: i64,
}

#[derive(Debug, PartialEq, Eq)]
struct Outcome {
    current: Vec<Logs>,
    old: Vec<Epoch>,
    modified: usize,
    removed: usize,
}

const UNCHANGED: i64 = -7;

fn epochs(generations: &[Vec<Region>]) -> Vec<Epoch> {
    let numbered = generations.iter().enumerate();
    numbered
        .map(|(generation, regions)| Epoch {
            sets: regions
                .iter()
                .enumerate()
                .map(|(set, region)| Logs {
                    origin: Origin { generation, set },
                    locality: region.locality.0,
                    reach: region.reach,
                    start: region.start.0,
                })
                .collect(),
            begin: UNCHANGED,
            end: UNCHANGED,
        })
        .collect()
}

fn promoted(logs: Logs) -> Vec<Logs> {
    vec![Logs {
        reach: Reach::Local,
        ..logs
    }]
}

fn as_foundationdb_does(generations: &[Vec<Region>]) -> Option<Outcome> {
    let primary = generations[0].iter().find(|region| {
        region.reach == Reach::Local && region.locality.0 >= 0 && region.site == Site::Elsewhere
    })?;
    let lost = primary.locality.0;
    let mut old = epochs(generations);
    let current = old.remove(0);
    let mut survivor = current
        .sets
        .into_iter()
        .find(|logs| logs.locality != lost && logs.locality >= 0);
    let (mut modified, mut removed) = (1, 0);
    while survivor.is_none() && !old.is_empty() {
        let epoch = old.remove(0);
        survivor = epoch
            .sets
            .into_iter()
            .find(|logs| logs.locality != lost && logs.locality >= -1);
        removed += 1;
    }
    let survivor = survivor?;
    let current = promoted(survivor);
    let mut index = 0;
    while index < old.len() {
        let found = old[index]
            .sets
            .iter()
            .copied()
            .find(|logs| logs.locality == survivor.locality || logs.locality == -1);
        match found {
            Some(logs) if logs.reach == Reach::Local && old[index].sets.len() == 1 => index += 1,
            Some(logs) => {
                let newer = index.checked_sub(1).map(|newer| &old[newer].sets);
                old[index] = Epoch {
                    begin: logs.start,
                    end: newer.unwrap_or(&current)[0].start,
                    sets: promoted(logs),
                };
                modified += 1;
                index += 1;
            }
            None => {
                old.remove(index);
                removed += 1;
            }
        }
    }
    Some(Outcome {
        current,
        old,
        modified,
        removed,
    })
}

fn as_assessed(generations: &[Vec<Region>]) -> Option<Outcome> {
    let assessment = Assessment::of(generations);
    let takeover = assessment.takeover?;
    let all = epochs(generations);
    let at = |origin: Origin| all[origin.generation].sets[origin.set];
    let reduced = takeover.old.iter();
    Some(Outcome {
        current: promoted(at(takeover.latest)),
        modified: 1 + reduced
            .filter(|kept| matches!(kept, Kept::Reduced(_)))
            .count(),
        removed: assessment.removed,
        old: takeover
            .old
            .iter()
            .map(|kept| match kept {
                Kept::Whole(generation) => all[*generation].clone(),
                Kept::Reduced(reduced) => Epoch {
                    sets: promoted(at(reduced.origin)),
                    begin: reduced.begin.0,
                    end: reduced.end.0,
                },
            })
            .collect(),
    })
}

#[test]
fn a_takeover_keeps_what_foundationdb_would_keep() {
    let reached = (0..50_000)
        .filter(|seed| {
            let mut dice = Dice::seeded(*seed);
            let generations: Vec<Vec<Region>> = (0..1 + dice.below(5))
                .map(|_| {
                    (0..1 + dice.below(3))
                        .map(|_| Region {
                            locality: Locality([-5, -1, 0, 1, 2][dice.below(5)]),
                            reach: [Reach::Local, Reach::Remote][dice.below(2)],
                            start: Version(dice.below(1_000) as i64),
                            site: [Site::Here, Site::Elsewhere][dice.below(2)],
                        })
                        .collect()
                })
                .collect();
            let expected = as_foundationdb_does(&generations);
            assert_eq!(as_assessed(&generations), expected, "seed {seed}");
            expected.is_some_and(|outcome| outcome.old.len() > 1)
        })
        .count();
    assert!(reached > 1_000, "only {reached} takeovers kept old epochs");
}
