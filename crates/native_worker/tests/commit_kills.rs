mod load;
mod town;

use std::{
    env, fs,
    path::{Path, PathBuf},
    thread,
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

#[derive(Clone, Copy, Debug)]
enum Sealing {
    Open,
    WholeCluster,
    EveryTenant,
}

const KEYS: [&str; 2] = ["--knob_kms_connector_type", "FDBPerfKmsConnector"];

impl Sealing {
    fn town(self) -> Town {
        let sealed = "single ssd-redwood-1 encryption_at_rest_mode=";
        match self {
            Self::Open => Town::found_with(&["unset"], &KEYS),
            Self::WholeCluster => {
                Town::configured(&["unset"], &KEYS, &format!("{sealed}cluster_aware"))
            }
            Self::EveryTenant => {
                let mode = "domain_aware tenant_mode=required_experimental";
                Town::configured(&["unset"], &KEYS, &format!("{sealed}{mode}"))
            }
        }
    }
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

fn staffed(programs: &[Program], sealing: Sealing) -> (Town, Vec<usize>) {
    let mut town = sealing.town();
    let proxies: Vec<usize> = programs
        .iter()
        .map(|program| town.join_with(*program, "commit_proxy", &KEYS))
        .collect();
    town.console(&format!("configure commit_proxies={}", proxies.len()));
    eventually(90, "every proxy", || trades(&town, &proxies));
    (town, proxies)
}

fn chosen(chance: &mut Rng, proxies: &[usize]) -> Vec<usize> {
    let count = chance.usize(1..=proxies.len());
    chance.choose_multiple(proxies.iter().copied(), count)
}

fn campaign(programs: &[Program], sealing: Sealing, victims: Victims, rounds: usize) {
    let (mut town, proxies) = staffed(programs, sealing);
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
    campaign(
        &[Program::Native],
        Sealing::Open,
        Victims::Proxies,
        rounds(10),
    );
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_the_proxies_of_both_programs() {
    let programs = [Program::Native, Program::Original, Program::Native];
    campaign(&programs, Sealing::Open, Victims::Proxies, rounds(10));
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_a_killed_cluster_with_its_proxy() {
    campaign(
        &[Program::Native],
        Sealing::Open,
        Victims::Everyone,
        rounds(8),
    );
}

#[test]
#[ignore = "needs the original programs"]
fn an_original_proxy_goes_through_the_same_campaigns() {
    campaign(
        &[Program::Original],
        Sealing::Open,
        Victims::Proxies,
        rounds(5),
    );
    campaign(
        &[Program::Original],
        Sealing::Open,
        Victims::Everyone,
        rounds(5),
    );
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_of_an_encrypted_cluster_outlive_its_proxies() {
    let programs = [Program::Native, Program::Original];
    campaign(
        &programs,
        Sealing::WholeCluster,
        Victims::Proxies,
        rounds(6),
    );
    campaign(
        &[Program::Native],
        Sealing::WholeCluster,
        Victims::Everyone,
        rounds(5),
    );
}

fn files(folder: &Path) -> Vec<PathBuf> {
    let entries = fs::read_dir(folder).unwrap().flatten();
    let parts = entries.map(|entry| match entry.path().is_dir() {
        true => files(&entry.path()),
        false => vec![entry.path()],
    });
    parts.flatten().collect()
}

fn holds(folder: &Path, secret: &[u8]) -> bool {
    let kept = files(folder).into_iter();
    let mut kept = kept.filter(|path| path.to_string_lossy().contains("/data-"));
    kept.any(|path| {
        let contents = fs::read(path).unwrap_or_default();
        contents.windows(secret.len()).any(|part| part == secret)
    })
}

#[test]
#[ignore = "needs the original programs"]
fn a_secret_is_nowhere_in_the_files_of_an_encrypted_cluster() {
    let told = |program, sealing| {
        let (mut town, proxies) = staffed(&[program], sealing);
        let commands = match sealing {
            Sealing::EveryTenant => {
                "createtenant bank; usetenant bank; writemode on; set zeppelin rhubarb-marmalade"
            }
            Sealing::Open | Sealing::WholeCluster => "writemode on; set zeppelin rhubarb-marmalade",
        };
        println!("{}", town.console(commands));
        let everyone: Vec<usize> = (0..town.members.len()).collect();
        thread::sleep(Duration::from_secs(7));
        town.strike(&everyone);
        let is_told = holds(&town.folder, b"rhubarb-marmalade") || holds(&town.folder, b"zeppelin");
        everyone.iter().for_each(|member| town.resume(*member));
        eventually(90, "the proxy again", || trades(&town, &proxies));
        let asked = match sealing {
            Sealing::EveryTenant => "usetenant bank; get zeppelin",
            Sealing::Open | Sealing::WholeCluster => "get zeppelin",
        };
        let answer = town.console(asked);
        assert!(answer.contains("rhubarb-marmalade"), "{answer}");
        println!("{program:?} {sealing:?}: told {is_told}");
        is_told
    };
    [Program::Original, Program::Native]
        .into_iter()
        .for_each(|program| {
            assert!(told(program, Sealing::Open));
            assert!(!told(program, Sealing::WholeCluster));
            assert!(!told(program, Sealing::EveryTenant));
        });
}

const CROWD: Weight = Weight {
    clients: 128,
    rows: 4,
    row_bytes: 200,
    kept: 48,
    rank: load::Rank::Usual,
};

fn pace(program: Program, weight: Weight) -> f64 {
    let (town, _) = staffed(&[program], Sealing::Open);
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
