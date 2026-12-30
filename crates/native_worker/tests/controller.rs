mod bench;
#[allow(dead_code)]
mod town;

use std::{
    collections::BTreeSet,
    env, thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use bench::{place, visit, with_server};
use crustacean_coordination::{
    movable::MovableState,
    state::{Lag, Slowness, StateSettings},
};
use crustacean_native_worker::controller::electors::Electors;
use crustacean_wire::interface::core_state::CoreState;
use town::{Event, Program, Town, eventually};

const ORIGINAL: usize = 0;
const SLOW: f64 = 0.5;
const FOUNDINGS: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Turn {
    Begin,
    End,
}

fn turns(town: &Town, member: usize, turn: Turn) -> usize {
    let wanted = format!("{turn:?}");
    let events = town.events_of(member, "Role");
    let ours = events
        .iter()
        .filter(|event| event["As"] == "ClusterController" && event["Transition"] == wanted);
    ours.count()
}

fn elected(town: &Town, member: usize, times: usize) {
    eventually(60, "an elected controller", || {
        (turns(town, member, Turn::Begin) >= times).then_some(())
    });
}

#[test]
#[ignore = "needs the original programs"]
fn a_native_candidate_wins_and_an_original_takes_over_after_its_death() {
    let mut town = Town::found(&["unset"]);
    town.keeps("before", "election");
    let native = town.join(Program::Native, "cluster_controller");
    elected(&town, native, 1);
    town.strike(&[native]);
    town.keeps("after", "kill");
    let kept = town.console("get before");
    assert!(kept.contains("election"), "{kept}");
}

#[test]
#[ignore = "needs the original programs"]
fn a_frozen_native_controller_steps_back() {
    let mut town = Town::found(&["unset"]);
    let native = town.join(Program::Native, "cluster_controller");
    elected(&town, native, 1);
    let before = turns(&town, ORIGINAL, Turn::Begin);
    town.signal(native, "-STOP");
    elected(&town, ORIGINAL, before + 1);
    town.keeps("while", "frozen");
    town.signal(native, "-CONT");
    eventually(60, "the end of its reign", || {
        (turns(&town, native, Turn::End) >= 1).then_some(())
    });
    elected(&town, native, 2);
    thread::sleep(Duration::from_secs(5));
    assert!(town.ended(native).is_none(), "{}", town.portrait(native));
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Listed {
    member: usize,
    class: i16,
    source: i16,
    state: String,
    locality: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Account {
    listed: Vec<Listed>,
    recovery_count: u64,
    roles: String,
}

fn account(program: Program) -> Account {
    let mut town = Town::found(&["unset"]);
    let others = [Program::Original, Program::Native].map(|other| town.join(other, "coordinator"));
    let controller = town.join(program, "cluster_controller");
    elected(&town, controller, 1);
    eventually(60, "a registration of every process", || {
        let welcomed = town.events_of(controller, "ClusterControllerActualWorkers");
        (welcomed.len() >= 4).then_some(())
    });
    let ports: Vec<u16> = town.members.iter().map(|member| member.port).collect();
    let (change, account) = visit(&town, &[], async move |bench| {
        let listed = bench.details.iter().map(|details| {
            let port = place(&details.worker.log).contact.primary.port;
            let entries = details.worker.locality.entries.iter();
            Listed {
                member: ports.iter().position(|known| *known == port).unwrap(),
                class: details.class.class,
                source: details.class.source,
                state: format!("{:?} {:?}", details.degraded, details.recovered_disk_files),
                locality: entries
                    .map(|entry| String::from_utf8_lossy(&entry.key).into_owned())
                    .collect(),
            }
        });
        let mut listed: Vec<Listed> = listed.collect();
        listed.sort();
        let news = &bench.information;
        assert_eq!(news.controller, bench.controller);
        let roles = format!(
            "{:?}",
            [
                news.distributor.is_some(),
                news.ratekeeper.is_some(),
                news.consistency_scan.is_some(),
                news.blob_manager.is_some(),
            ]
        );
        let account = Account {
            listed,
            recovery_count: news.recovery_count,
            roles,
        };
        (news.id.abbreviated(), account)
    });
    let told = |member: usize| {
        let news = town.events_of(member, "GotServerDBInfoChange");
        news.iter().any(|news| news["ChangeID"] == change)
    };
    match program {
        Program::Original => {}
        Program::Native => [0, others[0], others[1], controller]
            .iter()
            .for_each(|member| eventually(30, "the news", || told(*member).then_some(()))),
    }
    account
}

#[test]
#[ignore = "needs the original programs"]
fn every_process_registers_with_a_native_controller_as_with_an_original_one() {
    let [original, native] = [Program::Original, Program::Native].map(account);
    println!("{original:#?}");
    assert_eq!(native.listed, original.listed);
}

fn present(town: &Town) -> usize {
    visit(town, &[], async |bench| bench.details.len())
}

#[test]
#[ignore = "needs the original programs"]
fn a_lost_process_is_struck_off_and_welcomed_again() {
    [Program::Original, Program::Native]
        .iter()
        .for_each(|program| {
            let mut town = Town::found(&["unset"]);
            let worker = town.join(*program, "coordinator");
            let controller = town.join(Program::Native, "cluster_controller");
            elected(&town, controller, 1);
            let count = |town: &Town, wanted: usize| {
                eventually(60, &format!("{wanted} processes"), || {
                    (present(town) == wanted).then_some(())
                });
            };
            count(&town, 3);
            town.strike(&[worker]);
            count(&town, 2);
            eventually(20, "the report of a failed process", || {
                let failed = town.events_of(controller, "ClusterControllerWorkerFailed");
                (failed.len() == 1).then_some(())
            });
            town.resume(worker);
            count(&town, 3);
            town.strike(&[worker]);
            town.resume(worker);
            thread::sleep(Duration::from_secs(4));
            count(&town, 3);
            assert!(
                town.ended(controller).is_none(),
                "{}",
                town.portrait(controller)
            );
        });
}

#[test]
#[ignore = "needs the original programs"]
fn clients_hear_of_a_native_controller_through_the_coordinators() {
    let mut town = Town::found(&["unset"]);
    let native = town.join(Program::Native, "cluster_controller");
    let kind = "GetClientInfoFromLeaderGotClientInfo";
    let known: BTreeSet<String> = town
        .events_of(ORIGINAL, kind)
        .iter()
        .map(|event| event["ClientID"].clone())
        .collect();
    elected(&town, native, 1);
    let begun = latest(&town, native, Turn::Begin);
    eventually(30, "client information from the native controller", || {
        let heard = town.events_of(ORIGINAL, kind);
        let mut fresh = heard.iter().filter(|event| {
            let is_later = event["Time"].parse::<f64>().unwrap() > begun;
            is_later && !known.contains(&event["ClientID"])
        });
        fresh.next().map(drop)
    });
}

fn now() -> f64 {
    let elapsed = SystemTime::now().duration_since(UNIX_EPOCH);
    elapsed.unwrap().as_secs_f64()
}

fn latest(town: &Town, member: usize, turn: Turn) -> f64 {
    let wanted = format!("{turn:?}");
    let events = town.events_of(member, "Role");
    let ours = events
        .iter()
        .filter(|event| event["As"] == "ClusterController" && event["Transition"] == wanted);
    let times = ours.map(|event| event["Time"].parse::<f64>().unwrap());
    times.fold(0.0, f64::max)
}

fn overlaps(program: Program, rounds: usize) -> Vec<f64> {
    let mut town = Town::found(&["unset"]);
    let sleeper = town.join(program, "cluster_controller");
    let overlaps = (0..rounds).map(|_| {
        eventually(60, "the reign of the better candidate", || {
            let begun = latest(&town, sleeper, Turn::Begin);
            (begun > latest(&town, sleeper, Turn::End)).then_some(())
        });
        thread::sleep(Duration::from_secs(1));
        let frozen = now();
        town.signal(sleeper, "-STOP");
        eventually(60, "another controller", || {
            (latest(&town, ORIGINAL, Turn::Begin) > frozen).then_some(())
        });
        let woken = now();
        town.signal(sleeper, "-CONT");
        let end = eventually(30, "the end of the old reign", || {
            Some(latest(&town, sleeper, Turn::End)).filter(|end| *end > woken)
        });
        if end - woken > SLOW {
            recount(&town, sleeper, woken, end);
        }
        end - woken
    });
    overlaps.collect()
}

fn recount(town: &Town, sleeper: usize, woken: f64, end: f64) {
    println!(
        "SLOW {:?}: {:.3} s",
        town.members[sleeper].program,
        end - woken
    );
    let time = |event: &Event| event["Time"].parse::<f64>().unwrap();
    [(sleeper, "sleeper"), (ORIGINAL, "coordinator")]
        .into_iter()
        .for_each(|(member, name)| {
            let events = town.events(member).into_iter();
            let events = events.filter(|event| (woken - 0.1..=end + 0.1).contains(&time(event)));
            events.for_each(|event| {
                let at = time(&event) - woken;
                let shown = [
                    "Type",
                    "Error",
                    "PeerAddr",
                    "PeerAddress",
                    "Reason",
                    "NewLeader",
                ];
                let shown = shown.iter().filter_map(|field| event.get(*field));
                let shown: Vec<&str> = shown.map(String::as_str).collect();
                println!("  {name} {at:+.3} {}", shown.join(" "));
            });
        });
}

#[test]
#[ignore = "needs the original programs"]
fn a_controller_that_wakes_up_steps_back_as_fast_as_an_original_one() {
    let rounds = env::var("CRUSTACEAN_ROUNDS").map_or(5, |rounds| rounds.parse().unwrap());
    let [mut original, mut native] =
        [Program::Original, Program::Native].map(|program| overlaps(program, rounds));
    [&mut original, &mut native]
        .into_iter()
        .for_each(|times| times.sort_by(f64::total_cmp));
    println!("RESULT seconds from waking up to the end of the reign");
    println!("  original {original:.3?}");
    println!("  native   {native:.3?}");
    let longest = original[rounds - 1];
    assert!(native[rounds - 1] <= longest + 0.5, "ours rules on");
}

#[test]
#[ignore = "needs the original programs"]
fn the_state_an_original_controller_wrote_is_understood_to_the_last_byte() {
    let town = Town::found(&["unset"]);
    town.keeps("before", "reading");
    let connection = std::fs::read_to_string(town.folder.join("fdb.cluster")).unwrap();
    let raw = with_server(&town, async move |_, network| {
        let electors = Electors::of(&network, &connection.parse().unwrap());
        let settings = StateSettings {
            lag: Lag {
                slowness: Slowness::Occasional,
                longest: 1.0,
            },
            conflict_interval: 1.0,
        };
        MovableState::new(electors, settings).read().await.unwrap()
    });
    let state = CoreState::stored(&raw).unwrap();
    println!("{state:#?}");
    assert_eq!(state.document(), raw);
    assert_eq!(state.log_sets.len(), 1);
    assert!(state.recovery_count > 0);
    town.keeps("after", "reading");
}

#[test]
#[ignore = "needs the original programs"]
fn a_native_controller_recruits_a_master_and_reads_the_state() {
    let mut town = Town::found(&["unset"]);
    let native = town.join(Program::Native, "cluster_controller");
    elected(&town, native, 1);
    let recruited = eventually(30, "a recruited master", || {
        town.events_of(native, "RecruitedMasterWorker").pop()
    });
    assert_eq!(recruited["Address"], town::place(town.members[0].port));
    let locking = eventually(30, "a state that was read", || {
        let states = town.events_of(native, "MasterRecoveryState");
        states
            .into_iter()
            .find(|state| state["Status"] == "locking_coordinated_state")
    });
    println!("{locking:?}");
    assert_eq!(locking["TLogs"], "1");
    eventually(20, "a second master on the original process", || {
        let masters = town.events_of(0, "Role");
        let begun = masters
            .iter()
            .filter(|event| event["As"] == "MasterServer" && event["Transition"] == "Begin");
        (begun.count() >= 2).then_some(())
    });
}

fn times_reached(town: &Town, member: usize, status: &str) -> usize {
    let states = town.events_of(member, "MasterRecoveryState");
    let states = states.iter();
    states.filter(|state| state["Status"] == status).count()
}

fn reached_again(town: &Town, member: usize, status: &str, before: usize) {
    eventually(60, status, || {
        (times_reached(town, member, status) > before).then_some(())
    });
}

fn reached(town: &Town, member: usize, status: &str) {
    reached_again(town, member, status, 0);
}

fn stays_calm(town: &Town, member: usize) {
    let events = town.events(member).into_iter();
    let mut upset: Vec<String> = events
        .filter(|event| {
            event["Severity"]
                .parse::<u8>()
                .is_ok_and(|severity| severity >= 30)
        })
        .map(|event| format!("{} {:?}", event["Type"], event.get("Error")))
        .collect();
    upset.sort();
    upset.dedup();
    assert!(upset.is_empty(), "{upset:#?}");
}

fn holds(town: &Town, key: &str, value: &str) {
    let kept = town.console(&format!("get {key}"));
    assert!(kept.contains(&format!("is `{value}'")), "{kept}");
}

#[test]
#[ignore = "needs the original programs"]
fn a_database_founded_by_a_native_controller_keeps_a_write() {
    let mut town = Town::gathering("unset", &[]);
    let native = town.join(Program::Native, "cluster_controller");
    elected(&town, native, 1);
    reached(&town, native, "configuration_never_created");
    town.create("single memory");
    reached(&town, native, "accepting_commits");
    town.keeps("first", "write");
    reached(&town, native, "fully_recovered");
    assert_eq!(turns(&town, native, Turn::Begin), 1);
}

const STEPS: [&str; 4] = [
    "MasterRecoveryState",
    "MasterRecovering",
    "MasterRecoveryCommit",
    "MasterRecoveryAvailable",
];

fn steps(town: &Town, member: usize) -> Vec<String> {
    let events = town.events(member).into_iter();
    let steps = events.filter(|event| STEPS.contains(&event["Type"].as_str()));
    let shown = steps.map(|event| {
        let field = |name: &str| event.get(name).cloned().unwrap_or_default();
        let counted = [
            "StatusCode",
            "Status",
            "CommitProxies",
            "GrvProxies",
            "TLogs",
            "Resolvers",
            "StorageServers",
            "LastEpochEnd",
            "RecoveryTransactionVersion",
        ];
        let is_list = event["Type"] == "MasterRecoveryCommit";
        let counted = counted
            .iter()
            .filter(|name| !(is_list && **name == "TLogs"));
        let fields: Vec<String> = counted.map(|name| field(name)).collect();
        format!("{} {}", event["Type"], fields.join(" "))
    });
    let shown: Vec<String> = shown.collect();
    let founding = shown
        .iter()
        .rposition(|step| step.contains("reading_coordinated_state"));
    shown[founding.unwrap()..].to_vec()
}

fn founded_at_once(program: Program, configuration: &str) -> Option<Vec<String>> {
    let mut town = Town::gathering("coordinator", &["--locality-zoneid", "hall"]);
    let controller = town.join_with(
        program,
        "cluster_controller",
        &["--locality-zoneid", "office"],
    );
    [
        ("log", "a"),
        ("log", "b"),
        ("log", "c"),
        ("storage", "a"),
        ("storage", "b"),
        ("storage", "c"),
        ("stateless", "d"),
        ("stateless", "e"),
    ]
    .into_iter()
    .for_each(|(class, zone)| {
        town.join_with(Program::Original, class, &["--locality-zoneid", zone]);
    });
    elected(&town, controller, 1);
    reached(&town, controller, "configuration_never_created");
    eventually(60, "every process", || {
        let welcomed = town.events_of(controller, "ClusterControllerActualWorkers");
        (welcomed.len() >= 10).then_some(())
    });
    town.create(configuration);
    reached(&town, controller, "fully_recovered");
    town.keeps("first", "write");
    assert_eq!(turns(&town, controller, Turn::Begin), 1);
    let locks = |member: usize| {
        let mut states = town.events_of(member, "MasterRecoveryState");
        states.retain(|state| state["Status"] == "locking_coordinated_state");
        states
    };
    let all: usize = (0..town.members.len())
        .map(|member| locks(member).len())
        .sum();
    let last = locks(controller).pop().unwrap();
    assert_eq!(last["MyRecoveryCount"], (all + 1).to_string());
    let attempts = locks(controller).len();
    println!("FOUNDED {program:?} {configuration}: {attempts} recoveries");
    (attempts == 1).then(|| steps(&town, controller))
}

fn founded(program: Program, configuration: &str) -> Vec<String> {
    let mut attempts = (0..FOUNDINGS).filter_map(|_| founded_at_once(program, configuration));
    attempts.next().unwrap()
}

#[test]
#[ignore = "needs the original programs"]
fn a_wide_database_is_founded_with_the_steps_of_an_original_controller() {
    ["double ssd", "triple memory"]
        .into_iter()
        .for_each(|configuration| {
            let original = founded(Program::Original, configuration);
            let native = founded(Program::Native, configuration);
            println!("{configuration}: {native:#?}");
            assert_eq!(native, original, "{configuration}");
        });
}

#[test]
#[ignore = "needs the original programs"]
fn a_native_controller_takes_over_the_database_of_an_original_one() {
    let mut town = Town::found(&["unset"]);
    town.keeps("before", "takeover");
    let native = town.join(Program::Native, "cluster_controller");
    elected(&town, native, 1);
    reached(&town, native, "accepting_commits");
    holds(&town, "before", "takeover");
    town.keeps("after", "takeover");
    reached(&town, native, "fully_recovered");
    holds(&town, "before", "takeover");
    assert_eq!(turns(&town, native, Turn::Begin), 1);
    stays_calm(&town, native);
}

#[test]
#[ignore = "needs the original programs"]
fn a_native_controller_recovers_its_database_after_a_loss() {
    let mut town = Town::gathering("coordinator", &[]);
    let native = town.join(Program::Native, "cluster_controller");
    let storage = town.join(Program::Original, "storage");
    let log = town.join(Program::Original, "log");
    let stateless = town.join(Program::Original, "stateless");
    elected(&town, native, 1);
    reached(&town, native, "configuration_never_created");
    town.create("single ssd");
    reached(&town, native, "fully_recovered");
    town.keeps("round-0", "kept");
    [stateless, log, storage, stateless]
        .into_iter()
        .enumerate()
        .for_each(|(round, member)| {
            let before = times_reached(&town, native, "fully_recovered");
            town.strike(&[member]);
            town.resume(member);
            if member != storage {
                reached_again(&town, native, "fully_recovered", before);
            }
            (0..=round).for_each(|round| holds(&town, &format!("round-{round}"), "kept"));
            town.keeps(&format!("round-{}", round + 1), "kept");
        });
    stays_calm(&town, native);
    assert_eq!(turns(&town, native, Turn::Begin), 1);
}

fn wide(program: Program) -> (Town, usize) {
    let mut town = Town::gathering("coordinator", &[]);
    let controller = town.join(program, "cluster_controller");
    [
        "storage",
        "log",
        "log",
        "stateless",
        "stateless",
        "stateless",
    ]
    .into_iter()
    .for_each(|class| {
        town.join(Program::Original, class);
    });
    elected(&town, controller, 1);
    reached(&town, controller, "configuration_never_created");
    town.create("single ssd");
    reached(&town, controller, "fully_recovered");
    (town, controller)
}

fn recruited(town: &Town, member: usize, what: &str) -> String {
    let states = town.events_of(member, "MasterRecoveryState");
    let mut states = states.into_iter().rev();
    let latest = states.find(|state| state["Status"] == "initializing_transaction_servers");
    latest.unwrap()[what].clone()
}

#[test]
#[ignore = "needs the original programs"]
fn a_changed_configuration_is_followed_as_by_an_original_controller() {
    let [original, native] = [Program::Original, Program::Native].map(|program| {
        let (town, controller) = wide(program);
        town.keeps("before", "change");
        let reigns = turns(&town, controller, Turn::Begin);
        let changed = town.console("configure FORCE commit_proxies=2 grv_proxies=1 logs=2");
        assert!(changed.contains("Configuration changed"), "{changed}");
        eventually(60, "two logs and two proxies", || {
            let counts = ["TLogs", "CommitProxies"].map(|what| recruited(&town, controller, what));
            (counts == ["2", "2"]).then_some(())
        });
        let done = times_reached(&town, controller, "fully_recovered");
        assert!(done <= 2);
        reached_again(&town, controller, "fully_recovered", 1);
        holds(&town, "before", "change");
        town.keeps("after", "change");
        turns(&town, controller, Turn::Begin) - reigns
    });
    assert_eq!(native, original);
}

#[test]
#[ignore = "needs the original programs"]
fn the_published_list_of_logs_forgets_the_old_ones() {
    let [original, native] = [Program::Original, Program::Native].map(|program| {
        let (mut town, controller) = wide(program);
        town.strike(&[5]);
        town.resume(5);
        reached_again(&town, controller, "fully_recovered", 1);
        eventually(30, "a list without old logs", || {
            let listed = town.console("option on ACCESS_SYSTEM_KEYS; get \\xff/logs");
            listed.contains(r"\x00\x00\x00\x00'").then_some(())
        });
        let listed = town.console("option on ACCESS_SYSTEM_KEYS; get \\xff/logs");
        listed.matches(r"\x01\x00\x00\x7f").count()
    });
    assert_eq!(native, original);
}

const AS_SERVER: &str = "option on LOCK_AWARE; option on ACCESS_SYSTEM_KEYS";

#[test]
#[ignore = "needs the original programs"]
fn a_locked_database_is_recovered_and_followed() {
    [Program::Original, Program::Native]
        .into_iter()
        .for_each(|program| {
            let (mut town, controller) = wide(program);
            town.keeps("before", "lock");
            let locked = town.console("lock");
            assert!(locked.contains("Database locked"), "{locked}");
            let refused = town.console("get before");
            assert!(refused.contains("locked"), "{refused}");
            town.strike(&[5]);
            town.resume(5);
            reached_again(&town, controller, "fully_recovered", 1);
            let publishes = format!("{AS_SERVER}; get \\xff/logs");
            eventually(30, "a list without old logs in a locked database", || {
                let listed = town.console(&publishes);
                listed.contains(r"\x00\x00\x00\x00'").then_some(())
            });
            let done = times_reached(&town, controller, "fully_recovered");
            let proxies = "\\xff/conf/commit_proxies";
            town.console(&format!("{AS_SERVER}; writemode on; set {proxies} 2"));
            eventually(60, "two commit proxies in a locked database", || {
                (recruited(&town, controller, "CommitProxies") == "2").then_some(())
            });
            reached_again(&town, controller, "fully_recovered", done);
            let still = town.console("get before");
            assert!(still.contains("locked"), "{still}");
            let kept = town.console(&format!("{AS_SERVER}; get before"));
            assert!(kept.contains("is `lock'"), "{kept}");
            town.console(&format!("{AS_SERVER}; writemode on; clear \\xff/dbLocked"));
            holds(&town, "before", "lock");
            town.keeps("after", "lock");
        });
}

#[test]
#[ignore = "needs the original programs"]
fn the_coordinators_move_under_a_native_controller() {
    [Program::Original, Program::Native]
        .into_iter()
        .for_each(|program| {
            let (mut town, controller) = wide(program);
            town.keeps("before", "move");
            let stateless = town::place(town.members[7].port);
            let moved = town.console(&format!("coordinators {stateless}"));
            assert!(moved.contains("Coordination state changed"), "{moved}");
            town.strike(&[0]);
            holds(&town, "before", "move");
            town.keeps("after", "move");
            let connection = std::fs::read_to_string(town.folder.join("fdb.cluster")).unwrap();
            assert!(connection.contains(&stateless), "{connection}");
            assert!(turns(&town, controller, Turn::Begin) >= 2);
        });
}
