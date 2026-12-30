mod campaign;
mod load;
mod town;

use std::{
    fmt::{Display, Formatter},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use campaign::{Campaign, rounds};
use load::{Rank, Weight};
use town::{Program, Town, eventually};

const CONFIGURATION: &str = "double storage_engine=ssd-2 log_engine=ssd-redwood-1";
const LOAD: Weight = Weight {
    clients: 16,
    rows: 4,
    row_bytes: 2000,
    kept: 48,
    rank: Rank::Unthrottled,
};
const LOGS: [usize; 3] = [3, 4, 5];
const MASTERS: [usize; 2] = [6, 7];
const CONTROLLERS: [usize; 2] = [11, 12];
const WATCHED: Duration = Duration::from_millis(2);
const LEAST_WATCH: Duration = Duration::from_secs(4);
const LONGEST_WATCH: Duration = Duration::from_secs(120);
const RESUMED: u64 = 200;
const NOTABLE: f64 = 0.3;

#[derive(Clone, Copy, Debug)]
struct Cast {
    controllers: Program,
    players: Program,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Blow {
    Controller,
    Master,
    Both,
    Log,
    Everyone,
    Freeze,
}

#[derive(Clone, Copy)]
struct Pauses<'a>(&'a [f64]);

impl Display for Pauses<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let mut sorted = self.0.to_vec();
        sorted.sort_by(f64::total_cmp);
        let at = |share: f64| sorted[((sorted.len() - 1) as f64 * share) as usize];
        let count = sorted.len();
        let (least, median, most) = (at(0.0), at(0.5), at(1.0));
        write!(
            formatter,
            "{count} pauses, least {least:.2} s, median {median:.2} s, longest {most:.2} s"
        )
    }
}

fn gathered(cast: Cast) -> Town {
    let zone = |name: &'static str| ["--locality-zoneid", name];
    let mut town = Town::gathering("coordinator", &zone("hall"));
    ["a", "b"].into_iter().for_each(|name| {
        town.join_with(Program::Original, "storage", &zone(name));
    });
    ["a", "b", "c"].into_iter().for_each(|name| {
        town.join_with(cast.players, "log", &zone(name));
    });
    ["d", "e"].into_iter().for_each(|name| {
        town.join_with(cast.players, "master", &zone(name));
    });
    ["a", "b", "c"].into_iter().for_each(|name| {
        town.join_with(Program::Original, "stateless", &zone(name));
    });
    ["d", "e"].into_iter().for_each(|name| {
        town.join_with(cast.controllers, "cluster_controller", &zone(name));
    });
    town
}

fn latest_beginning(town: &Town, members: &[usize], role: &str) -> Option<usize> {
    let beginnings = members.iter().filter_map(|member| {
        let roles = town.events_of(*member, "Role").into_iter();
        let begun = roles.filter(|event| event["As"] == role && event["Transition"] == "Begin");
        let latest = begun.map(|event| event["Time"].parse::<f64>().unwrap());
        Some((latest.reduce(f64::max)?, *member))
    });
    let latest = beginnings.max_by(|left, right| left.0.total_cmp(&right.0));
    latest.map(|(_, member)| member)
}

fn ruler(town: &Town) -> usize {
    latest_beginning(town, &CONTROLLERS, "ClusterController").unwrap()
}

fn sequencer(town: &Town) -> usize {
    let everyone: Vec<usize> = (1..town.members.len()).collect();
    latest_beginning(town, &everyone, "MasterServer").unwrap()
}

fn recoveries(town: &Town) -> usize {
    let reigns = CONTROLLERS.iter().map(|member| {
        let states = town.events_of(*member, "MasterRecoveryState").into_iter();
        states
            .filter(|state| state["Status"] == "fully_recovered")
            .count()
    });
    reigns.sum()
}

fn founded(cast: Cast) -> Town {
    let town = gathered(cast);
    eventually(60, "a controller of the better class", || {
        latest_beginning(&town, &CONTROLLERS, "ClusterController")
    });
    eventually(60, "every process", || {
        let known = town.events_of(ruler(&town), "ClusterControllerActualWorkers");
        (known.len() >= 13).then_some(())
    });
    town.create(CONFIGURATION);
    eventually(60, "a full recovery", || {
        (recoveries(&town) > 0).then_some(())
    });
    town
}

fn hosts_only(town: &Town, role: &str, wanted: &[usize]) {
    let everyone = 0..town.members.len();
    everyone.for_each(|member| {
        let roles = town.events_of(member, "Role");
        let held = roles
            .iter()
            .any(|event| event["As"] == role && event["Transition"] == "Begin");
        assert!(!held || wanted.contains(&member), "{role} on {member}");
    });
}

impl Blow {
    fn members(self, town: &Town, round: usize) -> Vec<usize> {
        match self {
            Self::Controller | Self::Freeze => vec![ruler(town)],
            Self::Master => vec![sequencer(town)],
            Self::Both => vec![ruler(town), sequencer(town)],
            Self::Log => vec![LOGS[round % LOGS.len()]],
            Self::Everyone => (0..town.members.len()).collect(),
        }
    }
}

fn wall_time() -> f64 {
    let elapsed = SystemTime::now().duration_since(UNIX_EPOCH);
    elapsed.unwrap().as_secs_f64()
}

fn chronicle(town: &Town, since: f64) -> String {
    let everyone = 0..town.members.len();
    let steps = everyone.flat_map(|member| {
        let events = town.events(member).into_iter();
        events.map(move |event| (member, event))
    });
    let steps = steps.filter_map(|(member, event)| {
        let at = event["Time"].parse::<f64>().unwrap() - since;
        let field = |name: &str| event.get(name).cloned();
        let step = match event["Type"].as_str() {
            "MasterRecoveryState" => field("Status"),
            "DetectedFailedRecovery" => Some("noticed".to_owned()),
            "DBInfoStartBroadcast" => Some("telling".to_owned()),
            "DBInfoFinishBroadcast" => {
                field("NotUpdated").map(|left| format!("told all but {left}"))
            }
            "GetClientInfoFromLeaderGotClientInfo" => {
                let proxies = ["CommitProxy0", "GrvProxy0"].map(field);
                Some(format!("coordinator heard {proxies:?}"))
            }
            "GrvProxyReadyForTxnStarts" => Some(format!("versions at {member}")),
            "CommitProxyTerminated" => Some(format!("no commits at {member}")),
            "GrvProxyTerminated" => Some(format!("no versions at {member}")),
            "MonitorLeaderAndGetClientInfoLeaderChange" => {
                Some(format!("leader known at {member}"))
            }
            "CCWDB" => field("Error")
                .or_else(|| field("Recruiting").map(|_| "recruiting".to_owned()))
                .or_else(|| field("Watching").map(|_| "watching".to_owned())),
            "Role" if event["As"] == "ClusterController" => match event["Transition"].as_str() {
                "Begin" => Some("ELECTED".to_owned()),
                _ => None,
            },
            _ => None,
        };
        Some((at, step?)).filter(|(at, _)| *at > 0.0)
    });
    let mut steps: Vec<(f64, String)> = steps.collect();
    steps.sort_by(|left, right| left.0.total_cmp(&right.0));
    let shown = steps.iter().map(|(at, step)| format!("{at:.2} {step}"));
    shown.collect::<Vec<_>>().join(", ")
}

fn longest_silence(campaign: &Campaign) -> f64 {
    let struck = Instant::now();
    let (mut seen, mut changed) = (campaign.load.commits(), struck);
    let wanted = seen + RESUMED;
    let mut longest = Duration::ZERO;
    while (seen < wanted || struck.elapsed() < LEAST_WATCH) && struck.elapsed() < LONGEST_WATCH {
        thread::sleep(WATCHED);
        let commits = campaign.load.commits();
        longest = longest.max(changed.elapsed());
        if commits != seen {
            let silence = changed.elapsed().as_secs_f64();
            if silence > NOTABLE {
                let from = changed.duration_since(struck).as_secs_f64();
                println!("SILENT from {from:.2} for {silence:.2} s");
            }
            (seen, changed) = (commits, Instant::now());
        }
    }
    assert!(seen >= wanted, "no commits: {}", campaign.town.mood());
    longest.as_secs_f64()
}

impl Blow {
    fn fall(self, campaign: &mut Campaign, members: &[usize]) {
        match self {
            Self::Freeze => {
                let before = reigns(&campaign.town);
                campaign.town.signal(members[0], "-STOP");
                eventually(60, "a successor", || {
                    (reigns(&campaign.town) > before).then_some(())
                });
                thread::sleep(Duration::from_millis(campaign.chance.u64(..3000)));
                campaign.town.signal(members[0], "-CONT");
            }
            Self::Controller | Self::Master | Self::Both | Self::Log | Self::Everyone => {
                campaign.strike_under_load(members);
                campaign.resume(members);
            }
        }
    }
}

fn reigns(town: &Town) -> usize {
    let begun = CONTROLLERS.iter().map(|member| {
        let roles = town.events_of(*member, "Role").into_iter();
        roles
            .filter(|event| event["As"] == "ClusterController" && event["Transition"] == "Begin")
            .count()
    });
    begun.sum()
}

#[derive(Clone, Copy, Debug)]
struct Generation {
    at: f64,
    number: u64,
    controller: usize,
}

fn rule_one_after_the_other(town: &Town) {
    let everyone = 0..town.members.len();
    let generations = everyone.flat_map(|controller| {
        let commits = town
            .events_of(controller, "MasterRecoveryCommit")
            .into_iter();
        commits.filter_map(move |event| {
            Some(Generation {
                at: event["Time"].parse().unwrap(),
                number: event.get("RecoveryCount")?.parse().unwrap(),
                controller,
            })
        })
    });
    let mut generations: Vec<Generation> = generations.collect();
    generations.sort_by(|left, right| left.at.total_cmp(&right.at));
    let overlapping = generations
        .windows(2)
        .find(|pair| pair[0].number >= pair[1].number);
    assert!(overlapping.is_none(), "two rule at once: {overlapping:?}");
    let latest = generations.last().map_or(0, |generation| generation.number);
    println!(
        "GENERATIONS {} accepted commits one after the other, the last is number {latest}",
        generations.len()
    );
}

fn struck(cast: Cast, blows: &[Blow], usual: usize) {
    let town = founded(cast);
    let mut campaign = Campaign::over(town, &LOGS, LOAD, &format!("{cast:?}"));
    let mut pauses: Vec<Vec<f64>> = blows.iter().map(|_| Vec::new()).collect();
    let survivors: Vec<usize> = Vec::new();
    (0..rounds(usual)).for_each(|round| {
        let kind = round % blows.len();
        campaign.press_on(&survivors, 300, 1500);
        let members = blows[kind].members(&campaign.town, round);
        let since = wall_time();
        blows[kind].fall(&mut campaign, &members);
        pauses[kind].push(longest_silence(&campaign));
        println!(
            "STEPS {:?} {:.2} s: {}",
            blows[kind],
            pauses[kind].last().unwrap(),
            chronicle(&campaign.town, since)
        );
        campaign.check(&survivors, &format!("{:?} {members:?}", blows[kind]));
    });
    blows.iter().zip(&pauses).for_each(|(blow, pauses)| {
        println!("PAUSE {cast:?} {blow:?}: {}", Pauses(pauses));
    });
    rule_one_after_the_other(&campaign.town);
    campaign.conclude();
}

const NATIVE: Cast = Cast {
    controllers: Program::Native,
    players: Program::Native,
};

#[test]
#[ignore = "needs the original programs"]
fn a_native_controller_leads_native_sequencers_and_logs() {
    let town = founded(NATIVE);
    town.keeps("first", "write");
    assert!(MASTERS.contains(&sequencer(&town)), "{}", sequencer(&town));
    hosts_only(&town, "TLog", &LOGS);
    hosts_only(&town, "SharedTLog", &LOGS);
    let before = recoveries(&town);
    let mut town = town;
    town.strike(&[LOGS[0]]);
    town.resume(LOGS[0]);
    eventually(60, "another full recovery", || {
        (recoveries(&town) > before).then_some(())
    });
    let kept = town.console("get first");
    assert!(kept.contains("is `write'"), "{kept}");
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_controllers_and_masters() {
    let blows = [Blow::Controller, Blow::Master, Blow::Both, Blow::Log];
    struck(NATIVE, &blows, 12);
}

#[test]
#[ignore = "a look at the steps after a sequencer's death"]
fn one_sequencer_after_the_other_dies() {
    [Program::Native, Program::Original]
        .into_iter()
        .for_each(|controllers| {
            let cast = Cast {
                controllers,
                ..NATIVE
            };
            struck(cast, &[Blow::Master], 30);
        });
}

#[test]
#[ignore = "needs the original programs"]
fn a_frozen_controller_never_rules_beside_its_successor() {
    struck(NATIVE, &[Blow::Freeze], 8);
}

#[test]
#[ignore = "needs the original programs"]
fn acknowledged_commits_outlive_the_whole_town() {
    struck(NATIVE, &[Blow::Everyone], 4);
}

#[test]
#[ignore = "needs the original programs"]
fn the_same_blows_under_original_controllers() {
    let cast = Cast {
        controllers: Program::Original,
        ..NATIVE
    };
    let blows = [Blow::Controller, Blow::Master, Blow::Both, Blow::Log];
    struck(cast, &blows, 12);
}
