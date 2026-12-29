mod load;
mod town;

use std::{
    env, thread,
    time::{Duration, Instant},
};

use fastrand::Rng;
use load::{LIGHT, Load, Weight, progress, verified};
use town::{Program, Town, eventually};

#[derive(Clone, Copy, Debug)]
enum Victims {
    Proxies,
    Everyone,
}

fn rounds(usual: usize) -> usize {
    env::var("CRUSTACEAN_ROUNDS").map_or(usual, |rounds| rounds.parse().unwrap())
}

fn trades(town: &Town, proxies: &[usize]) -> Option<()> {
    let status = town.status();
    let is_recovered = status.pointer("/cluster/recovery_state/name")? == "fully_recovered";
    let mut roles = proxies.iter().map(|proxy| town.roles(&status, *proxy));
    (is_recovered && roles.all(|roles| roles.contains("commit_proxy"))).then_some(())
}

fn staffed(programs: &[Program]) -> (Town, Vec<usize>) {
    let mut town = Town::found(&["unset"]);
    let proxies: Vec<usize> = programs
        .iter()
        .map(|program| town.join(*program, "commit_proxy"))
        .collect();
    town.console(&format!("configure commit_proxies={}", proxies.len()));
    eventually(90, "every proxy", || trades(&town, &proxies));
    (town, proxies)
}

fn chosen(chance: &mut Rng, proxies: &[usize]) -> Vec<usize> {
    let count = chance.usize(1..=proxies.len());
    chance.choose_multiple(proxies.iter().copied(), count)
}

fn campaign(programs: &[Program], victims: Victims, rounds: usize) {
    let (mut town, proxies) = staffed(programs);
    let mut chance = Rng::with_seed(rounds as u64);
    let mut load = Load::begin(&town.folder, LIGHT);
    let everyone: Vec<usize> = (0..town.members.len()).collect();
    (0..rounds).for_each(|round| {
        let before = load.commits();
        progress(&mut town, &proxies, &load, before, 200);
        thread::sleep(Duration::from_millis(chance.u64(..1500)));
        let at = load.commits();
        let struck = match victims {
            Victims::Proxies => chosen(&mut chance, &proxies),
            Victims::Everyone => everyone.clone(),
        };
        town.strike(&struck);
        load.hold();
        struck.iter().for_each(|member| town.resume(*member));
        let rows = verified(&mut town, &proxies, &load);
        println!("{programs:?} round {round}: {struck:?} killed after {at} commits, {rows} rows are right");
        eventually(90, "every proxy again", || trades(&town, &proxies));
    });
    verified(&mut town, &proxies, &load);
    load.finish();
    println!("{} commits, {:.0} per second", load.commits(), load.pace());
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_a_killed_proxy() {
    campaign(&[Program::Native], Victims::Proxies, rounds(10));
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_the_proxies_of_both_programs() {
    let programs = [Program::Native, Program::Original, Program::Native];
    campaign(&programs, Victims::Proxies, rounds(10));
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_a_killed_cluster_with_its_proxy() {
    campaign(&[Program::Native], Victims::Everyone, rounds(8));
}

#[test]
#[ignore = "needs the original programs"]
fn an_original_proxy_goes_through_the_same_campaigns() {
    campaign(&[Program::Original], Victims::Proxies, rounds(5));
    campaign(&[Program::Original], Victims::Everyone, rounds(5));
}

const CROWD: Weight = Weight {
    clients: 128,
    rows: 4,
    row_bytes: 200,
    kept: 48,
};

fn pace(program: Program, weight: Weight) -> f64 {
    let (town, _) = staffed(&[program]);
    let mut load = Load::begin(&town.folder, weight);
    thread::sleep(Duration::from_secs(4));
    let (before, began) = (load.commits(), Instant::now());
    thread::sleep(Duration::from_secs(12));
    let pace = (load.commits() - before) as f64 / began.elapsed().as_secs_f64();
    load.finish();
    pace
}

#[test]
#[ignore = "needs the original programs and a quiet machine"]
fn commits_per_second_next_to_the_original() {
    for (name, weight) in [("16 clients", LIGHT), ("128 clients", CROWD)] {
        for round in 0..3 {
            let [original, native] =
                [Program::Original, Program::Native].map(|program| pace(program, weight));
            println!(
                "{name}, round {round}: original {original:.0}, native {native:.0} per second"
            );
        }
    }
}
