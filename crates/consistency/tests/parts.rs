use bytes::Bytes;
use crustacean_consistency::{
    locate::Locations,
    measure::{Fit, Measured, Position, Sample, Scale, Selection, SizeBounds, SplitRules},
    pace::{Budget, Pace, Quota},
    page::{Extent, Finds, Page, Row},
    replicas::{Allotment, Headcount, LargeTeams, Replication, Staffing},
};

fn row(key: &'static str, value: &'static str) -> Row {
    Row {
        key: Bytes::from_static(key.as_bytes()),
        value: Bytes::from_static(value.as_bytes()),
    }
}

fn page(rows: Vec<Row>, extent: Extent) -> Page {
    Page {
        rows,
        extent,
        weight: 0,
    }
}

const QUOTA: Quota = Quota {
    ceiling: 1000,
    target_interval: 10,
    previous_bytes: 0,
};

#[test]
fn the_rate_spreads_the_previous_round_over_the_interval() {
    let after = |previous_bytes| Quota {
        previous_bytes,
        ..QUOTA
    };
    assert_eq!(after(0).rate(), Ok(1000));
    assert_eq!(after(101).rate(), Ok(11));
    assert_eq!(after(1_000_000).rate(), Ok(1000));
    let negative = Quota {
        ceiling: -1,
        ..QUOTA
    };
    assert!(negative.rate().is_err());
}

#[test]
fn an_overdrawn_budget_waits_until_it_is_repaid() {
    let mut budget = Budget::new(100, 0.0);
    assert_eq!(budget.spend(0, 0.0), None);
    assert_eq!(budget.spend(50, 0.0), Some(0.5));
    assert_eq!(budget.spend(50, 0.5), Some(0.5));
    assert_eq!(budget.spend(100, 60.0), None);
    assert_eq!(budget.spend(1, 60.0), Some(0.01));
}

#[test]
fn an_extreme_budget_saturates() {
    let mut budget = Budget::new(i64::MAX, 0.0);
    assert_eq!(budget.spend(0, 1e9), None);
    assert_eq!(budget.spend(0, 2e9), None);
    let mut drained = Budget::new(1, 0.0);
    drained.spend(i64::MAX, 0.0);
    assert_eq!(drained.spend(i64::MAX, 0.0), Some(-(i64::MIN as f64)));
}

#[test]
fn a_late_round_continues_at_the_ceiling() {
    let steady = Quota {
        previous_bytes: 100,
        ..QUOTA
    };
    let mut pace = Pace::new(steady, 0.0).unwrap();
    assert_eq!(pace.spend(10, 0.0), Some(1.0));
    assert_eq!(pace.hurry_when_late(11.0), None);
    assert_eq!(pace.hurry_when_late(11.1), Some(1000));
    assert_eq!(pace.spend(10, 11.1), Some(0.01));
    assert_eq!(pace.hurry_when_late(100.0), None);
}

#[test]
fn a_ceiling_of_zero_removes_the_limit() {
    let unlimited = Quota {
        ceiling: 0,
        ..QUOTA
    };
    let mut pace = Pace::new(unlimited, 0.0).unwrap();
    assert_eq!(pace.spend(1 << 40, 0.0), None);
    assert_eq!(pace.hurry_when_late(1e9), None);
}

#[test]
fn differing_pages_are_described_by_what_each_side_holds() {
    let ours = page(
        vec![row("a", "1"), row("b", "2"), row("d", "4"), row("z", "0")],
        Extent::Complete,
    );
    let theirs = page(
        vec![row("a", "1"), row("c", "3"), row("d", "5")],
        Extent::Complete,
    );
    let discrepancy = ours.compare(&theirs);
    let finds = |count, last: &'static str| Finds {
        count,
        last: Bytes::from_static(last.as_bytes()),
    };
    assert_eq!(discrepancy.extra, finds(2, "z"));
    assert_eq!(discrepancy.missing, finds(1, "c"));
    assert_eq!(discrepancy.conflicting, finds(1, "d"));
    assert_eq!(discrepancy.matching, 1);
    assert!(!ours.agrees_with(&theirs));
    assert!(!ours.agrees_with(&page(ours.rows.clone(), Extent::Partial)));
}

const SCALE: Scale = Scale {
    bounds: SizeBounds {
        min: 100,
        max: 400,
        tolerance: 10,
    },
    rules: SplitRules {
        longest_key: 3,
        unfairness: 1.0,
    },
};

fn measured(weights: &[i64], key: &[u8], probability: f64) -> Measured {
    let mut measured = Measured::default();
    for (index, weight) in weights.iter().enumerate() {
        let position = match index {
            0 => Position::PageStart,
            _ => Position::Later,
        };
        let sample = Sample {
            size: 1,
            probability,
            weight: *weight,
            selection: Selection::Chosen,
        };
        measured.add(position, key, sample, &SCALE);
    }
    measured
}

#[test]
fn a_shard_is_divisible_when_both_parts_would_be_large_enough() {
    let divisible = |weights: &[i64], key: &[u8]| {
        let measured = measured(weights, key, 1.0);
        measured.is_divisible(&SCALE.bounds)
    };
    assert!(divisible(&[40; 6], b"key"));
    assert!(!divisible(&[40; 5], b"key"));
    assert!(!divisible(&[40; 6], b"long key"));
    assert!(!divisible(&[250, 100, 100, 100, 100, 100], b"key"));
    assert!(!divisible(&[20; 6], b"key"));
}

#[test]
fn the_first_key_of_a_page_does_not_count_against_the_upper_bound() {
    let fit = |weights: &[i64]| measured(weights, b"key", 1.0).fit(&SCALE.bounds);
    assert_eq!(fit(&[69]), Fit::TooSmall);
    assert_eq!(fit(&[70]), Fit::Fine);
    assert_eq!(fit(&[1000, 430]), Fit::Fine);
    assert_eq!(fit(&[1000, 431]), Fit::TooLarge);
}

#[test]
fn an_estimate_surprises_only_with_enough_uncertain_samples() {
    assert_eq!(measured(&[100; 31], b"key", 1.0).surprise(), None);
    assert_eq!(measured(&[100; 30], b"key", 0.5).surprise(), None);
    assert!(measured(&[100; 31], b"key", 0.5).surprise().is_some());
}

const REPLICATION: Replication = Replication {
    team_size: 3,
    regions: 1,
};

fn staffing(present: i64, desired: i64) -> Staffing {
    Staffing {
        present,
        desired,
        available: 5,
    }
}

#[test]
fn teams_hold_the_configured_to_the_desired_number_of_servers() {
    let headcount = |present, desired| staffing(present, desired).headcount(REPLICATION);
    assert_eq!(headcount(2, 3), Headcount::Invalid);
    assert_eq!(headcount(3, 3), Headcount::Usual);
    assert_eq!(headcount(4, 3), Headcount::Invalid);
    assert_eq!(headcount(4, 5), Headcount::Usual);
    assert_eq!(headcount(6, 9), Headcount::Invalid);
    let regions = Replication {
        regions: 2,
        ..REPLICATION
    };
    assert_eq!(staffing(6, 3).headcount(regions), Headcount::Usual);
    assert_eq!(staffing(5, 3).headcount(regions), Headcount::Invalid);
}

#[test]
fn large_teams_are_counted_against_their_allotment() {
    let counted = [staffing(3, 5), staffing(4, 5), staffing(5, 5)]
        .map(|staffing| staffing.large_teams(REPLICATION))
        .into_iter()
        .fold(LargeTeams::default(), LargeTeams::plus);
    let expected = LargeTeams {
        custom: 2,
        lacking: 2,
    };
    assert_eq!(counted, expected);
    assert_eq!(counted.allotment(1), Allotment::Exceeded);
    assert_eq!(counted.allotment(2), Allotment::Fair);
    assert_eq!(counted.allotment(3), Allotment::Unused);
    assert_eq!(
        staffing(3, 3).large_teams(REPLICATION),
        LargeTeams::default()
    );
}

#[test]
fn locations_join_pages_without_repeating_their_borders() {
    let mut locations = Locations::default();
    let end = Bytes::from_static(b"\xff/keyServers/\xff\xff");
    let boundary = |key: &str, value| Row {
        key: format!("/keyServers/{key}")
            .bytes()
            .fold(Bytes::from_static(b"\xff"), |start, byte| {
                start.iter().copied().chain([byte]).collect()
            }),
        value: Bytes::from_static(value),
    };
    let first = page(
        vec![boundary("", b"1"), boundary("m", b"2")],
        Extent::Partial,
    );
    let second = page(
        vec![boundary("m", b"2"), boundary("t", b"3")],
        Extent::Complete,
    );
    locations.add(first, &end).unwrap();
    locations.add(second, &end).unwrap();
    let expected = vec![
        row("", "1"),
        row("m", "2"),
        row("t", "3"),
        Row {
            key: Bytes::from_static(b"\xff\xff"),
            value: Bytes::from_static(b"3"),
        },
    ];
    assert_eq!(locations.into_rows(), expected);
}

#[test]
fn a_page_that_makes_no_progress_is_an_error() {
    let mut locations = Locations::default();
    let end = Bytes::from_static(b"\xff/keyServers/\xff\xff");
    let stuck = Row {
        key: Bytes::from_static(b"\xff/keyServers/"),
        value: Bytes::new(),
    };
    assert!(
        locations
            .add(page(vec![stuck], Extent::Partial), &end)
            .is_err()
    );
    assert!(
        locations
            .add(page(Vec::new(), Extent::Partial), &end)
            .is_err()
    );
}
