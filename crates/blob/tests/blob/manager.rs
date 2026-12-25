use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_blob::{
    evaluation::{Activity, Stamp, Verdict},
    lineage::{Ancestor, GranuleId, Record},
    manager::{Assignment, Dispatch, Manager, Report, Request},
    merging::{Candidate, Identity, Limits, Weight, Window},
    purge::{Batch, Excavation, Expired, Intent, Purge, Reach},
    recovery::Reconciliation,
    splitting::{Heat, Occasion, thin_out, threshold},
    territory::{Change, Listing, Standing, Territory},
    tiling::Tiling,
    workforce::{Coin, Failure, Refusal, WorkerId, Workforce},
};
use crustacean_core::{key::KeyRange, version::Version};

use crate::granule::Dice;

const KEYS: usize = 12;

fn key(index: usize) -> Bytes {
    match index {
        0 => Bytes::new(),
        index => Bytes::from(vec![b'a' + index as u8]),
    }
}

fn range(begin: usize, end: usize) -> KeyRange {
    KeyRange::new(key(begin), key(end)).unwrap()
}

fn some_range(dice: &Dice) -> (usize, usize) {
    let begin = dice.below(KEYS - 1);
    (begin, begin + 1 + dice.below(KEYS - 1 - begin))
}

fn index(key: &Bytes) -> usize {
    key.first().map_or(0, |byte| usize::from(byte - b'a'))
}

fn worker(number: usize) -> WorkerId {
    WorkerId([number as u64, 0])
}

fn granule(number: usize) -> GranuleId {
    GranuleId([number as u64, 7])
}

#[test]
fn tiles_keep_their_boundaries_and_values() {
    for seed in 0..500 {
        let dice = Dice::seeded(seed);
        let mut tiling = Tiling::new(0, key(KEYS));
        let mut values = [0; KEYS];
        let mut starts = BTreeSet::from([0]);
        for step in 1..30 {
            let (begin, end) = some_range(&dice);
            tiling.lay(&range(begin, end), step % 3);
            values[begin..end].fill(step % 3);
            starts.retain(|start| *start < begin || *start >= end);
            starts.extend([begin, end]);
            if dice.below(10) == 0 {
                tiling.unify();
                starts.retain(|start| *start == 0 || values[*start - 1] != values[*start]);
            }
            let expected: Vec<usize> = starts.iter().copied().collect();
            let tiles: Vec<_> = tiling.all().collect();
            assert_eq!(
                tiles
                    .iter()
                    .map(|tile| index(tile.range.begin()))
                    .collect::<Vec<_>>(),
                expected
            );
            assert!(
                tiles
                    .iter()
                    .all(|tile| *tile.value == values[index(tile.range.begin())])
            );
            assert!(
                tiles
                    .windows(2)
                    .all(|pair| pair[0].range.end() == pair[1].range.begin())
            );
            let (begin, end) = some_range(&dice);
            let touched: Vec<usize> = tiling
                .touching(&range(begin, end))
                .map(|tile| index(tile.range.begin()))
                .collect();
            let first = *starts.range(..=begin).next_back().unwrap();
            assert_eq!(
                touched,
                starts.range(first..end).copied().collect::<Vec<_>>()
            );
            assert_eq!(tiling.nth(0), tiles.first().cloned());
        }
    }
}

fn listed(blobbed: &[(&'static str, &'static str)]) -> Vec<Listing> {
    blobbed
        .iter()
        .flat_map(|(begin, end)| {
            [
                Listing {
                    begin: Bytes::from_static(begin.as_bytes()),
                    standing: Standing::Blobbed,
                },
                Listing {
                    begin: Bytes::from_static(end.as_bytes()),
                    standing: Standing::Outside,
                },
            ]
        })
        .collect()
}

fn spans(spans: &[(&'static str, &'static str)]) -> Vec<KeyRange> {
    spans
        .iter()
        .map(|(begin, end)| {
            KeyRange::new(
                Bytes::from_static(begin.as_bytes()),
                Bytes::from_static(end.as_bytes()),
            )
            .unwrap()
        })
        .collect()
}

#[test]
fn listings_become_differences() {
    type Spans = &'static [(&'static str, &'static str)];
    let steps: [(Spans, Spans, Spans); 10] = [
        (&[("A", "B")], &[("A", "B")], &[]),
        (&[], &[], &[("A", "B")]),
        (&[("A", "B"), ("C", "D")], &[("A", "B"), ("C", "D")], &[]),
        (&[("A", "D")], &[("B", "C")], &[]),
        (&[("A", "C")], &[], &[("C", "D")]),
        (&[("B", "C")], &[], &[("A", "B")]),
        (&[("B", "D")], &[("C", "D")], &[]),
        (&[("A", "D")], &[("A", "B")], &[]),
        (&[("A", "B"), ("C", "D")], &[], &[("B", "C")]),
        (&[("B", "C")], &[("B", "C")], &[("A", "B"), ("C", "D")]),
    ];
    let mut territory = Territory::default();
    for (now, added, removed) in steps {
        assert_eq!(
            territory.replace(&listed(now)),
            Change {
                added: spans(added),
                removed: spans(removed),
            }
        );
        let outside = Listing {
            begin: Bytes::new(),
            standing: Standing::Outside,
        };
        let expected: Vec<Listing> = std::iter::once(outside).chain(listed(now)).collect();
        assert_eq!(territory.segments(), expected);
    }
}

#[test]
fn listings_past_the_user_keys_change_nothing() {
    let everything = |end: &'static [u8]| {
        [(&b""[..], Standing::Blobbed), (end, Standing::Outside)].map(|(begin, standing)| Listing {
            begin: Bytes::from_static(begin),
            standing,
        })
    };
    let whole = Change {
        added: vec![KeyRange::until_key(Bytes::from_static(b"\xff"))],
        removed: Vec::new(),
    };
    for end in [&b"\xff"[..], b"\xff\x02"] {
        let mut territory = Territory::default();
        assert_eq!(territory.replace(&everything(end)), whole);
        assert_eq!(territory.replace(&everything(end)), Change::default());
    }
}

#[test]
fn seqnos_fence_and_loads_follow_assignments() {
    for seed in 0..500 {
        let dice = Dice::seeded(seed);
        let mut manager = Manager::default();
        (1..4).for_each(|number| manager.workforce.hire(worker(number)));
        let mut owners = vec![(range(0, KEYS), WorkerId::NOBODY)];
        let mut latest = 0;
        for _ in 0..40 {
            let slot = dice.below(owners.len());
            let (held, owner) = owners[slot].clone();
            let chosen = worker(1 + dice.below(3));
            let seqno = match dice.below(4) {
                0 => {
                    let order = manager.assign(&held, chosen, Assignment::Continue).unwrap();
                    let expected = match owner == chosen {
                        true => Dispatch::Alongside,
                        false => Dispatch::Outdated,
                    };
                    assert_eq!(order.dispatch, expected);
                    order.seqno
                }
                1 => {
                    let recall = manager.recall_from(&held, owner);
                    owners[slot].1 = WorkerId::NOBODY;
                    recall.seqno
                }
                _ => {
                    let recall = manager.recall(&held).unwrap();
                    assert_eq!(recall.owners, vec![owner]);
                    let order = manager.assign(&held, chosen, Assignment::Normal).unwrap();
                    assert!(order.seqno > recall.seqno);
                    assert_eq!(order.dispatch, Dispatch::Replacing);
                    owners[slot].1 = chosen;
                    let width = index(held.end()) - index(held.begin());
                    if width > 1 {
                        let middle = index(held.begin()) + 1 + dice.below(width - 1);
                        let halves = [
                            range(index(held.begin()), middle),
                            range(middle, index(held.end())),
                        ];
                        manager.recall(&held).unwrap();
                        halves.iter().for_each(|half| {
                            manager.owned(half);
                            manager.recall_from(half, WorkerId::NOBODY);
                            manager.appoint(half, chosen);
                        });
                        owners.splice(slot..=slot, halves.map(|half| (half, chosen)));
                    }
                    order.seqno
                }
            };
            assert!(seqno > latest);
            latest = seqno;
            let held: Vec<(KeyRange, WorkerId)> = manager
                .owned(&range(0, KEYS))
                .into_iter()
                .map(|tile| (tile.range, *tile.value))
                .collect();
            assert_eq!(held.len(), owners.len());
            assert!(
                held.iter()
                    .zip(&owners)
                    .all(|(one, other)| one.1 == other.1)
            );
            let order: Vec<WorkerId> = (1..4).map(worker).collect();
            let load = |id: &WorkerId| owners.iter().filter(|(_, owner)| owner == id).count();
            let least = order.iter().map(load).min().unwrap();
            let expected: Vec<WorkerId> = order
                .iter()
                .copied()
                .filter(|id| load(id) == least)
                .collect();
            assert_eq!(
                manager.workforce.candidates(&order, None, Coin::Tails),
                expected
            );
        }
    }
}

#[test]
fn failed_workers_are_avoided_while_others_exist() {
    let mut workforce = Workforce::default();
    workforce.hire(worker(1));
    let full = Failure {
        worker: worker(1),
        refusal: Refusal::Full,
    };
    assert!(!workforce.may_avoid(Some(full)));
    assert_eq!(
        workforce.candidates(&[worker(1)], Some(full), Coin::Heads),
        [worker(1)]
    );
    workforce.hire(worker(2));
    workforce.hire(worker(3));
    workforce.weigh(worker(3), 9);
    let order = [worker(3), worker(1), worker(2)];
    assert!(workforce.may_avoid(Some(full)));
    assert_eq!(
        workforce.candidates(&order, Some(full), Coin::Heads),
        [worker(3), worker(2)]
    );
    assert_eq!(
        workforce.candidates(&order, Some(full), Coin::Tails),
        [worker(2)]
    );
    let failed = Failure {
        refusal: Refusal::Failed,
        ..full
    };
    assert!(!workforce.may_avoid(Some(failed)));
}

fn split_report(range: KeyRange, current: Stamp, assigned: Stamp, blocked: i64) -> Report {
    Report {
        range,
        current,
        assigned,
        request: Request::Split {
            blocked: Version(blocked),
        },
    }
}

#[test]
fn evaluations_run_once_and_yield_to_merges() {
    let mut manager = Manager::default();
    manager.workforce.hire(worker(1));
    let whole = range(1, 5);
    manager.recall_from(&range(1, KEYS), WorkerId::NOBODY);
    manager.appoint(&whole, worker(1));
    let at = |seqno| Stamp { epoch: 1, seqno };
    let idle = [Activity::Idle; 3];
    let running = [Activity::Running; 3];
    let first = split_report(whole.clone(), at(5), at(3), 100);
    assert_eq!(manager.judge(&first, &idle), Ok(Verdict::Evaluate));
    assert_eq!(manager.judge(&first, &running), Ok(Verdict::Ignore));
    let later = split_report(whole.clone(), at(6), at(3), 100);
    assert_eq!(manager.judge(&later, &running), Ok(Verdict::Ignore));
    assert_eq!(manager.judge(&later, &idle), Ok(Verdict::Evaluate));
    let stale = split_report(whole.clone(), at(4), at(2), 100);
    assert_eq!(manager.judge(&stale, &idle), Ok(Verdict::Recall));
    let candidate = Identity {
        id: granule(1),
        since: Version(10),
    };
    let nomination = Report {
        request: Request::Merge(candidate),
        ..split_report(whole.clone(), at(7), at(3), 0)
    };
    assert_eq!(manager.judge(&nomination, &idle), Ok(Verdict::Nominate));
    manager.mergers.persist(&whole, Version(200));
    let blocked = split_report(whole.clone(), at(8), at(3), 199);
    assert_eq!(manager.judge(&blocked, &idle), Ok(Verdict::KeepFlushing));
    let reached = split_report(whole, at(8), at(3), 200);
    assert_eq!(manager.judge(&reached, &idle), Ok(Verdict::Ignore));
}

#[test]
fn merges_take_neighbours_nominated_a_pass_earlier() {
    for seed in 0..500 {
        let dice = Dice::seeded(seed);
        let mut manager = Manager::default();
        let hard: BTreeSet<usize> = (0..3).map(|_| dice.below(KEYS)).collect();
        manager.mergers.reset_hard(hard.iter().copied().map(key));
        let mut eligible: BTreeSet<usize> = BTreeSet::new();
        let mut merging: BTreeSet<usize> = BTreeSet::new();
        for _ in 0..6 {
            let nominated: BTreeSet<usize> = (0..dice.below(KEYS))
                .map(|_| dice.below(KEYS - 1))
                .filter(|slot| !eligible.contains(slot) && !merging.contains(slot))
                .collect();
            nominated.iter().for_each(|slot| {
                let named = Identity {
                    id: granule(*slot),
                    since: Version(*slot as i64),
                };
                manager
                    .mergers
                    .nominate(&range(*slot, slot + 1), named)
                    .unwrap();
            });
            let runs = manager.mergers.survey(4);
            let expected: BTreeSet<(usize, usize)> = eligible
                .iter()
                .filter(|slot| eligible.contains(&(*slot + 1)) && !hard.contains(&(*slot + 1)))
                .map(|slot| (*slot, slot + 1))
                .collect();
            let joined: BTreeSet<(usize, usize)> = runs
                .iter()
                .flat_map(|run| run.windows(2))
                .map(|pair| (index(pair[0].range.begin()), index(pair[1].range.begin())))
                .collect();
            assert!(joined.is_subset(&expected));
            assert!(runs.iter().all(|run| (2..=4).contains(&run.len())));
            assert_eq!(joined.is_empty(), expected.is_empty());
            eligible.extend(nominated);
            for run in runs.iter().take(1) {
                let merged = manager.start_merge(run).unwrap().unwrap();
                eligible.retain(|slot| !merged.contains(&key(*slot)));
                merging.extend(index(merged.begin())..index(merged.end()));
                assert!(manager.start_merge(run).is_err());
                let kept = split_report(
                    merged.clone(),
                    Stamp { epoch: 9, seqno: 9 },
                    Stamp::default(),
                    0,
                );
                assert_eq!(
                    manager.judge(&kept, &[Activity::Idle; KEYS]),
                    Ok(Verdict::Ignore)
                );
                manager.mergers.persist(&merged, Version(50));
                manager.mergers.forget(&merged);
            }
        }
    }
}

#[test]
fn windows_are_bounded_by_count_and_keys() {
    let limits = Limits {
        granules: 3,
        key_bytes: 100,
        granule_bytes: 10,
        written_per_ksec: 5,
    };
    let candidate = |slot: usize| Candidate {
        range: range(slot, slot + 1),
        granule: Identity {
            id: granule(slot),
            since: Version(1),
        },
    };
    let light = Weight {
        bytes: 9,
        written_per_ksec: 4,
    };
    let heavy = Weight { bytes: 10, ..light };
    let mut window = Window::new(limits);
    let ready: Vec<usize> = (1..5)
        .map(|slot| window.offer(candidate(slot), light).len())
        .collect();
    assert_eq!(ready, [0, 0, 0, 3]);
    assert_eq!(window.offer(candidate(5), heavy), vec![candidate(4)]);
    assert!(window.finish().is_empty());
}

#[test]
fn recovery_trusts_the_database_and_recalls_the_rest() {
    for seed in 0..2_000 {
        let dice = Dice::seeded(seed);
        let mut reconciliation = Reconciliation::default();
        let mut reports = Vec::new();
        for number in 1..4 {
            let mut next = 0;
            while next < KEYS - 1 {
                let end = (next + 1 + dice.below(4)).min(KEYS - 1);
                if dice.below(2) == 0 {
                    let stamp = Stamp {
                        epoch: 1 + dice.below(3) as i64,
                        seqno: 100 * reports.len() as i64 + number as i64,
                    };
                    reports.push((range(next, end), worker(number), stamp));
                }
                next = end;
            }
        }
        reports.iter().for_each(|(range, worker, stamp)| {
            reconciliation
                .report(range.clone(), *worker, *stamp)
                .unwrap();
        });
        let mut next = 0;
        let mut mapping = Vec::new();
        while next < KEYS - 1 {
            let end = (next + 1 + dice.below(4)).min(KEYS - 1);
            mapping.push((range(next, end), worker(dice.below(4))));
            next = end;
        }
        mapping.iter().for_each(|(range, worker)| {
            let stamp = Stamp {
                epoch: i64::MAX,
                seqno: 0,
            };
            reconciliation
                .report(range.clone(), *worker, stamp)
                .unwrap();
        });
        let settlements = reconciliation.settlements();
        assert_eq!(settlements.len(), mapping.len());
        for (settled, (range, owner)) in settlements.iter().zip(&mapping) {
            assert_eq!(settled.range, *range);
            assert_eq!(settled.claim.affinity, *owner);
            let confirmed = settled.claim.worker != WorkerId::NOBODY;
            let holds = reports
                .iter()
                .any(|(held, holder, _)| held == range && holder == owner);
            assert!(!confirmed || holds);
        }
        for (held, holder, _) in &reports {
            let confirmed = settlements
                .iter()
                .any(|settled| settled.range == *held && settled.claim.worker == *holder);
            let recalled = reconciliation
                .outdated()
                .iter()
                .any(|outdated| outdated.worker == *holder && outdated.range.intersects(held));
            assert!(confirmed || recalled);
        }
    }
}

struct Epoch {
    record: Record,
    until: i64,
}

fn grown(dice: &Dice) -> Vec<Epoch> {
    let born = |slot: (usize, usize), since: i64| Ancestor {
        range: range(slot.0, slot.1),
        since: Version(since),
    };
    let mut version = 10;
    let first = Record::new(granule(0), born((0, KEYS), version), &[], &[]).unwrap();
    let mut epochs = vec![Epoch {
        record: first,
        until: i64::MAX,
    }];
    for _ in 0..12 {
        version += 1 + dice.below(10) as i64;
        let mut active: Vec<usize> = (0..epochs.len())
            .filter(|slot| epochs[*slot].until == i64::MAX)
            .collect();
        active.sort_by_key(|slot| index(epochs[*slot].record.born.range.begin()));
        let chosen = dice.below(active.len());
        let run = match dice.below(3) {
            0 => &active[chosen..(chosen + 2 + dice.below(2)).min(active.len())],
            _ => &active[chosen..=chosen],
        };
        let ends = |slot: usize| {
            let range = &epochs[slot].record.born.range;
            (index(range.begin()), index(range.end()))
        };
        let (begin, end) = (ends(run[0]).0, ends(run[run.len() - 1]).1);
        let children: Vec<(usize, usize)> = match (run.len(), end - begin) {
            (1, 1) => Vec::new(),
            (1, width) => {
                let middle = begin + 1 + dice.below(width - 1);
                vec![(begin, middle), (middle, end)]
            }
            _ => vec![(begin, end)],
        };
        let boundaries: Vec<Bytes> = run
            .iter()
            .map(|slot| key(ends(*slot).0))
            .chain([key(end)])
            .collect();
        let versions: Vec<Version> = run
            .iter()
            .map(|slot| epochs[*slot].record.born.since)
            .collect();
        if !children.is_empty() {
            run.iter().for_each(|slot| epochs[*slot].until = version);
            for child in children {
                let id = granule(epochs.len());
                epochs.push(Epoch {
                    record: Record::new(id, born(child, version), &boundaries, &versions).unwrap(),
                    until: i64::MAX,
                });
            }
        }
    }
    epochs
}

#[test]
fn purges_remove_what_ended_oldest_first() {
    for seed in 0..1_000 {
        let dice = Dice::seeded(seed);
        let epochs = grown(&dice);
        let purge = Purge {
            until: Version(5 + dice.below(100) as i64),
            reach: [Reach::Expired, Reach::Everything][usize::from(dice.below(4) == 0)],
        };
        let mut excavation = Excavation::new(purge);
        epochs
            .iter()
            .filter(|epoch| epoch.until == i64::MAX)
            .for_each(|epoch| excavation.begin_at(epoch.record.born.clone()));
        while let Some(wanted) = excavation.wanted().cloned() {
            let record = epochs
                .iter()
                .find(|epoch| epoch.record.born == wanted)
                .map(|epoch| epoch.record.clone());
            excavation.supply(record).unwrap();
        }
        assert_eq!(excavation.visited(), epochs.len());
        let removals = excavation.removals().unwrap();
        let removed: BTreeSet<GranuleId> = removals.iter().map(|removal| removal.granule).collect();
        let trimmed: BTreeSet<GranuleId> = excavation.trims().map(|trim| trim.granule).collect();
        for epoch in &epochs {
            let ended = purge.reach == Reach::Everything || epoch.until <= purge.until.0;
            let partly = !ended && epoch.record.born.since < purge.until;
            assert_eq!(removed.contains(&epoch.record.id), ended);
            assert_eq!(trimmed.contains(&epoch.record.id), partly);
        }
        for (position, removal) in removals.iter().enumerate() {
            let record = epochs
                .iter()
                .map(|epoch| &epoch.record)
                .find(|record| record.id == removal.granule)
                .unwrap();
            assert!(removal.after.iter().all(|earlier| *earlier < position));
            assert!(record.parents().iter().all(|parent| {
                removal
                    .after
                    .iter()
                    .any(|earlier| removals[*earlier].place == *parent)
            }));
        }
    }
}

#[test]
fn a_trim_keeps_the_snapshot_that_serves_the_purge_version() {
    let at = |versions: &[i64]| versions.iter().copied().map(Version).collect::<Vec<_>>();
    let (snapshots, deltas) = (at(&[10, 30, 50]), at(&[15, 30, 40, 50, 60]));
    let expired = |until| Expired::among(&snapshots, &deltas, Version(until));
    assert_eq!(expired(9), None);
    let counts = |snapshots, deltas| Some(Expired { snapshots, deltas });
    assert_eq!(expired(29), counts(0, 0));
    assert_eq!(expired(30), counts(1, 2));
    assert_eq!(expired(99), counts(2, 4));
}

#[test]
fn conflicting_purges_wait_for_the_next_batch() {
    let intent = |ends: (usize, usize), until, reach| Intent {
        range: range(ends.0, ends.1),
        purge: Purge {
            until: Version(until),
            reach,
        },
    };
    let intents = [
        intent((1, 3), 10, Reach::Expired),
        intent((2, 4), 20, Reach::Everything),
        intent((3, 5), 30, Reach::Expired),
    ];
    let batch = Batch::gather(&intents);
    assert_eq!(batch.taken, 2);
    assert_eq!(
        batch.purges,
        [
            intent((1, 2), 10, Reach::Expired),
            intent((2, 4), 20, Reach::Everything)
        ]
    );
    assert_eq!(Batch::gather(&intents[2..]).taken, 1);
}

#[test]
fn split_points_are_thinned_evenly() {
    for points in 0..40 {
        for kept in 0..=points {
            let chosen = thin_out(points, kept).unwrap();
            assert_eq!(chosen.len(), kept);
            assert!(chosen.is_sorted_by(|one, next| one < next));
            assert!(chosen.iter().all(|point| *point < points));
        }
        assert!(thin_out(points, points + 1).is_err());
    }
    assert_eq!(thin_out(9, 2), Ok(vec![4, 7]));
    assert_eq!(threshold(300, Heat::Normal, Occasion::FirstSplit), 300);
    assert_eq!(threshold(300, Heat::WriteHot, Occasion::Growth), 133);
}
