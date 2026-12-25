mod bench;

use bench::{Bench, random_worker};
use crustacean_cluster_controller::{
    policy::{Policy, Shape},
    selection::{Candidates, Effort},
    worker::Worker,
};
use crustacean_runtime::host::Setting;

const TEXTS: [&str; 6] = [
    "1",
    "zoneid^3 x 1",
    "dcid^2 x zoneid^2 x 1",
    "data_hall^2 x zoneid^2 x 1",
    "((zoneid^3 x 1) & (dcid^2 x zoneid^1 x 1))",
    "((data_hall^2 x 1) & (dcid^2 x zoneid^2 x 1) & (machineid^4 x 1))",
];

fn policies() -> Vec<Policy> {
    let policies = TEXTS.iter().map(|text| Policy::parse(text));
    policies
        .collect::<Option<Vec<Policy>>>()
        .expect("the policies are well formed")
}

fn crowd(bench: &Bench) -> Vec<Worker<'static>> {
    let count = 2 + bench.below(14);
    (0..count)
        .map(|index| random_worker(bench, index, 3))
        .collect()
}

fn accepts(policy: &Policy, workers: &[&Worker<'static>]) -> bool {
    let localities: Vec<_> = workers.iter().map(|worker| &worker.locality).collect();
    policy.accepts(&localities)
}

#[test]
fn policy_text_is_parsed() {
    let zones = |count| Policy::across(count, b"zoneid", Policy::One);
    let policies = policies();
    assert_eq!(policies[1], zones(3));
    assert_eq!(policies[1].shape(), Shape::AcrossZones(3));
    assert_eq!(policies[2], Policy::across(2, b"dcid", zones(2)));
    assert_eq!(
        policies[4],
        Policy::every(vec![Policy::across(2, b"dcid", zones(1)), zones(3)])
    );
    assert_eq!(Policy::parse("zoneid^x x 1"), None);
    assert_eq!(Policy::parse(""), None);
}

#[test]
fn the_most_demanding_policy_is_satisfied_first() {
    let Policy::Every(members) = &policies()[5] else {
        panic!("the policy has members");
    };
    let first = Policy::parse("dcid^2 x zoneid^2 x 1");
    assert_eq!(members.first(), first.as_ref());
}

#[test]
fn a_selection_is_found_exactly_when_the_policy_can_be_met() {
    let policies = policies();
    let outcomes = (0..600).map(|seed| {
        let bench = Bench::seeded(seed, Setting::Simulated);
        let crowd = crowd(&bench);
        let everyone: Vec<&Worker> = crowd.iter().collect();
        let policy = &policies[seed as usize % policies.len()];
        let mut candidates = Candidates::default();
        crowd
            .iter()
            .for_each(|worker| candidates.add(worker, &worker.locality));
        let teams: Vec<_> = (0..5).map(|_| candidates.select(policy, &bench)).collect();
        let possible = accepts(policy, &everyone);
        teams.iter().for_each(|team| {
            let accepted = team.as_ref().map(|team| accepts(policy, team));
            assert_eq!(accepted, possible.then_some(true), "seed {seed}");
        });
        possible
    });
    let possible = outcomes.filter(|possible| *possible).count();
    assert!((100..500).contains(&possible), "{possible} were possible");
}

#[test]
fn a_diverse_selection_has_the_wanted_size() {
    let policies = policies();
    let effort = Effort {
        selections: 10,
        generations: 5,
    };
    (0..400).for_each(|seed| {
        let bench = Bench::seeded(seed, Setting::Simulated);
        let crowd = crowd(&bench);
        let everyone: Vec<&Worker> = crowd.iter().collect();
        let policy = &policies[seed as usize % policies.len()];
        let count = 8.min(crowd.len());
        let mut candidates = Candidates::default();
        crowd
            .iter()
            .for_each(|worker| candidates.add(worker, &worker.locality));
        let team = candidates.select_diverse(policy, count, effort, &bench);
        assert_eq!(team.is_ok(), accepts(policy, &everyone), "seed {seed}");
        team.into_iter().for_each(|team| {
            assert_eq!(team.len(), count, "seed {seed}");
            assert!(accepts(policy, &team), "seed {seed}");
        });
        assert_eq!(bench.errors(), 0);
    });
}
