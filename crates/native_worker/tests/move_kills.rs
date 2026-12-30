mod bench;
mod estate;
mod examiner;
mod load;
mod town;

use std::{
    collections::BTreeMap,
    env, thread,
    time::{Duration, Instant},
};

use crustacean_shard_movement::identity::Id;
use estate::{Cast, addresses, candidate_with, is_healthy, judged, shards, spread, successor_with};
use fastrand::Rng;
use load::{LIGHT, Load, progress, verified};
use town::{Program, Town, eventually};

const PATIENCE: Duration = Duration::from_secs(20);

#[derive(Clone, Copy, Debug)]
enum Victims {
    Distributor,
    Sources,
    Destinations,
    Logs,
    Everyone,
}

const CYCLE: [Victims; 4] = [
    Victims::Distributor,
    Victims::Sources,
    Victims::Destinations,
    Victims::Everyone,
];

const CYCLE_WITH_LOGS: [Victims; 5] = [
    Victims::Distributor,
    Victims::Sources,
    Victims::Destinations,
    Victims::Logs,
    Victims::Everyone,
];

fn cycle(cast: Cast) -> &'static [Victims] {
    match cast {
        Cast::Originals => &CYCLE,
        Cast::SideBySide | Cast::Sealed | Cast::Natives => &CYCLE_WITH_LOGS,
    }
}

#[derive(Default)]
struct Moving {
    sources: Vec<usize>,
    destinations: Vec<usize>,
    shards: usize,
}

fn rounds(usual: usize) -> usize {
    env::var("CRUSTACEAN_ROUNDS").map_or(usual, |rounds| rounds.parse().unwrap())
}

fn members(town: &Town) -> BTreeMap<Id, usize> {
    let ports = addresses(town);
    let member = |port: u16| town.members.iter().position(|member| member.port == port);
    let members = ports.into_iter();
    members
        .filter_map(|(id, port)| Some((id, member(port)?)))
        .collect()
}

fn moving(town: &Town) -> Moving {
    let members = members(town);
    let shards = shards(town).into_iter();
    let moving: Vec<_> = shards
        .filter(|shard| !shard.destinations.is_empty())
        .collect();
    let named = |ids: Vec<&Id>| {
        let mut named: Vec<usize> = ids
            .iter()
            .filter_map(|id| members.get(id))
            .copied()
            .collect();
        named.sort();
        named.dedup();
        named
    };
    let sources = moving.iter().flat_map(|shard| &shard.sources);
    let coming = moving
        .iter()
        .flat_map(|shard| shard.destinations.difference(&shard.sources));
    Moving {
        sources: named(sources.collect()),
        destinations: named(coming.collect()),
        shards: moving.len(),
    }
}

fn holders(town: &Town) -> Vec<usize> {
    let members = members(town);
    let mut held: BTreeMap<usize, usize> = BTreeMap::new();
    let shards = shards(town).into_iter();
    shards.flat_map(|shard| shard.sources).for_each(|id| {
        if let Some(member) = members.get(&id) {
            *held.entry(*member).or_default() += 1;
        }
    });
    held.into_keys().collect()
}

fn disturbed(town: &Town, leaving: usize) -> Moving {
    let port = town.members[leaving].port;
    town.console(&format!("exclude no_wait 127.0.0.1:{port}"));
    let began = Instant::now();
    let mut seen = moving(town);
    while seen.shards == 0 && began.elapsed() < PATIENCE {
        seen = moving(town);
    }
    seen
}

fn distributing(town: &Town, distributors: &[usize]) -> Vec<usize> {
    let status = town.status();
    let holds = |member: &&usize| town.roles(&status, **member).contains("data_distributor");
    distributors.iter().filter(holds).copied().collect()
}

fn campaign(cast: Cast, programs: &[Program], rounds: usize) {
    let mut town = cast.quarters(&[]);
    let mut load = Load::begin(&town.folder, LIGHT);
    progress(&mut town, &[], &load, 0, 1_000);
    let first = successor_with(&mut town, programs[0], cast.knobs());
    eventually(240, "data on every server", || spread(&town));
    let others = programs[1..].iter();
    let others: Vec<usize> = others
        .map(|program| candidate_with(&mut town, *program, cast.knobs()))
        .collect();
    let distributors = [vec![first], others].concat();
    let mut chance = Rng::with_seed(rounds as u64);
    let everyone: Vec<usize> = (0..town.members.len()).collect();
    let logs = everyone.iter().copied();
    let logs: Vec<usize> = logs
        .filter(|member| town.members[*member].class == "log")
        .collect();
    let cycle = cycle(cast);
    let mut interrupted = 0;
    (0..rounds).for_each(|round| {
        let before = load.commits();
        progress(&mut town, &[], &load, before, 100);
        let holders = holders(&town);
        let leaving = holders[chance.usize(..holders.len())];
        let seen = disturbed(&town, leaving);
        thread::sleep(Duration::from_millis(chance.u64(..700)));
        let victims = cycle[round % cycle.len()];
        let struck = match victims {
            Victims::Distributor => distributing(&town, &distributors),
            Victims::Sources => seen.sources.clone(),
            Victims::Destinations => seen.destinations.clone(),
            Victims::Logs => logs.clone(),
            Victims::Everyone => everyone.clone(),
        };
        let left = moving(&town).shards;
        if !struck.is_empty() {
            town.strike(&struck);
        }
        load.hold();
        struck.iter().for_each(|member| town.resume(*member));
        let rows = verified(&mut town, &[], &load);
        interrupted += usize::from(left > 0);
        println!(
            "{cast:?} {programs:?} round {round}: {victims:?} {struck:?} killed while {left} shards moved away from {leaving}, {rows} rows are right"
        );
        town.console("include all");
        eventually(180, "a healthy cluster", || is_healthy(&town));
    });
    load.finish();
    judged(&town);
    println!(
        "{cast:?} {programs:?}: {rounds} rounds, {interrupted} in the middle of a move, {} commits",
        load.commits()
    );
    assert!(interrupted * 2 > rounds, "most kills hit a move");
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_interrupted_moves() {
    campaign(Cast::Originals, &[Program::Native], rounds(28));
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_moves_handed_between_both_programs() {
    let programs = [Program::Native, Program::Original];
    campaign(Cast::Originals, &programs, rounds(20));
}

#[test]
#[ignore = "needs the original programs"]
fn the_original_goes_through_the_same_campaign() {
    campaign(Cast::Originals, &[Program::Original], rounds(12));
}

#[test]
#[ignore = "needs the original programs"]
fn nothing_is_lost_with_one_native_process_for_every_role() {
    campaign(Cast::Natives, &[Program::Native], rounds(30));
}

#[test]
#[ignore = "needs the original programs"]
fn nothing_is_lost_with_native_and_original_servers_side_by_side() {
    let programs = [Program::Native, Program::Original];
    campaign(Cast::SideBySide, &programs, rounds(30));
}

#[test]
#[ignore = "needs the original programs"]
fn nothing_is_lost_in_an_encrypted_cluster() {
    let programs = [Program::Native, Program::Original];
    campaign(Cast::Sealed, &programs, rounds(15));
}
