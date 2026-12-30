mod town;

use std::{
    collections::BTreeMap,
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;
use town::{Program, Town, eventually, place};

const SINGLETONS: [&str; 3] = ["consistency_scan", "data_distributor", "ratekeeper"];
const STEADY: Duration = Duration::from_secs(15);

#[derive(Clone, Debug, PartialEq, Eq)]
struct Holder {
    address: String,
    id: String,
}

type Offices = BTreeMap<String, Holder>;

fn text(value: &Value) -> String {
    value.as_str().unwrap_or_default().to_owned()
}

fn offices(town: &Town) -> Offices {
    let status = town.status();
    let processes = status["cluster"]["processes"].as_object().cloned();
    let processes = processes.into_iter().flatten().map(|(_, process)| process);
    let held = processes.flat_map(|process| {
        let address = text(&process["address"]);
        let roles = process["roles"].as_array().cloned().unwrap_or_default();
        roles.into_iter().map(move |role| {
            let holder = Holder {
                address: address.clone(),
                id: text(&role["id"]),
            };
            (text(&role["role"]), holder)
        })
    });
    held.filter(|(role, _)| SINGLETONS.contains(&role.as_str()))
        .collect()
}

fn staffed(town: &Town) -> Offices {
    eventually(60, "every singleton", || {
        let offices = offices(town);
        (offices.len() == SINGLETONS.len()).then_some(offices)
    })
}

fn led_by(program: Program, classes: &[&'static str]) -> (Town, usize) {
    let mut town = Town::gathering("coordinator", &["--locality-zoneid", "coordinator"]);
    let controller = town.join_with(
        program,
        "cluster_controller",
        &["--locality-zoneid", "controller"],
    );
    classes.iter().enumerate().for_each(|(zone, class)| {
        let zone = format!("zone{zone}");
        town.join_with(Program::Original, class, &["--locality-zoneid", &zone]);
    });
    thread::sleep(Duration::from_secs(3));
    town.create("single ssd");
    town.keeps("kept", "value");
    (town, controller)
}

fn member_at(town: &Town, address: &str) -> usize {
    let mut members = town.members.iter();
    let found = members.position(|member| place(member.port) == address);
    found.unwrap()
}

fn seconds_until(town: &Town, what: &str, holds: impl Fn(&Offices) -> bool) -> f64 {
    let began = Instant::now();
    eventually(90, what, || holds(&offices(town)).then_some(()));
    began.elapsed().as_secs_f64()
}

const DEDICATED: [&str; 7] = [
    "stateless",
    "stateless",
    "stateless",
    "ratekeeper",
    "data_distributor",
    "log",
    "storage",
];

fn replaces_the_lost(program: Program) {
    let (mut town, _) = led_by(program, &DEDICATED);
    staffed(&town);
    ["ratekeeper", "data_distributor"].iter().for_each(|role| {
        let dedicated = town.members.iter().find(|member| member.class == *role);
        let dedicated = place(dedicated.unwrap().port);
        let is_home = |offices: &Offices| {
            let holder = offices.get(*role);
            holder.is_some_and(|holder| holder.address == dedicated)
        };
        seconds_until(&town, "its own process", is_home);
        let lost = staffed(&town)[*role].clone();
        let member = member_at(&town, &lost.address);
        town.strike(&[member]);
        let elapsed = seconds_until(&town, "a successor", |offices| {
            offices.get(*role).is_some_and(|holder| *holder != lost)
        });
        let successor = &staffed(&town)[*role];
        println!("LOST {program:?} {role}: {lost:?}, {successor:?} after {elapsed:.1} s");
        assert_ne!(successor.address, lost.address);
        town.resume(member);
        let elapsed = seconds_until(&town, "the way back", is_home);
        println!("BACK {program:?} {role}: on its own process after {elapsed:.1} s");
    });
    town.keeps("later", "value");
}

#[test]
#[ignore = "needs the original programs"]
fn lost_singletons_are_replaced_and_return_to_their_process() {
    thread::scope(|scope| {
        [Program::Original, Program::Native]
            .into_iter()
            .for_each(|program| {
                scope.spawn(move || replaces_the_lost(program));
            });
    });
}

fn inherits(program: Program) {
    let (mut town, controller) = led_by(program, &DEDICATED);
    let before = staffed(&town);
    let heir = town.join_with(
        program,
        "cluster_controller",
        &["--locality-zoneid", "controller"],
    );
    thread::sleep(Duration::from_secs(3));
    town.strike(&[controller]);
    eventually(60, "the heir", || {
        let status = town.status();
        town.roles(&status, heir)
            .contains("cluster_controller")
            .then_some(())
    });
    let after = staffed(&town);
    println!("HEIR {program:?}: before {before:?}, after {after:?}");
    thread::sleep(STEADY);
    let later = staffed(&town);
    ["ratekeeper", "data_distributor"].iter().for_each(|role| {
        assert_eq!(before[*role], after[*role], "{program:?} {role}");
        assert_eq!(before[*role], later[*role], "{program:?} {role} later");
    });
}

#[test]
#[ignore = "needs the original programs"]
fn an_heir_keeps_the_singletons_that_live() {
    thread::scope(|scope| {
        [Program::Original, Program::Native]
            .into_iter()
            .for_each(|program| {
                scope.spawn(move || inherits(program));
            });
    });
}

fn follows_exclusion(program: Program) {
    let classes = [
        "stateless",
        "stateless",
        "stateless",
        "log",
        "log",
        "storage",
    ];
    let (town, _) = led_by(program, &classes);
    staffed(&town);
    let every = |town: &Town| {
        let status = town.status();
        let members = 0..town.members.len();
        members
            .map(|member| town.roles(&status, member))
            .collect::<Vec<_>>()
    };
    let before = every(&town);
    let log = before
        .iter()
        .position(|roles| roles.contains("log"))
        .unwrap();
    let place = place(town.members[log].port);
    let began = Instant::now();
    let said = town.console(&format!("exclude FORCE {place}"));
    let elapsed = began.elapsed().as_secs_f64();
    let after = every(&town);
    println!("EXCLUDED {program:?} {place}: {elapsed:.1} s, {said:?}");
    println!("  before {before:?}\n  after  {after:?}");
    assert!(!after[log].contains("log"));
    town.keeps("later", "value");
    let included = town.console("include all");
    println!("INCLUDED {program:?}: {included:?}");
}

#[test]
#[ignore = "needs the original programs"]
fn an_excluded_log_is_left() {
    thread::scope(|scope| {
        [Program::Original, Program::Native]
            .into_iter()
            .for_each(|program| {
                scope.spawn(move || follows_exclusion(program));
            });
    });
}

fn welcomes_storage(program: Program) {
    let (mut town, _) = led_by(program, &DEDICATED);
    staffed(&town);
    let newcomer = town.join_with(
        Program::Original,
        "storage",
        &["--locality-zoneid", "fresh"],
    );
    let began = Instant::now();
    eventually(120, "a storage server on the new process", || {
        let status = town.status();
        town.roles(&status, newcomer)
            .contains("storage")
            .then_some(())
    });
    let elapsed = began.elapsed().as_secs_f64();
    println!("STORAGE {program:?}: recruited after {elapsed:.1} s");
}

#[test]
#[ignore = "needs the original programs"]
fn a_new_process_gets_a_storage_server() {
    thread::scope(|scope| {
        [Program::Original, Program::Native]
            .into_iter()
            .for_each(|program| {
                scope.spawn(move || welcomes_storage(program));
            });
    });
}

fn follows_class(program: Program) {
    let classes = [
        "stateless",
        "stateless",
        "stateless",
        "log",
        "unset",
        "storage",
    ];
    let (town, _) = led_by(program, &classes);
    staffed(&town);
    let unset = 6;
    let place = place(town.members[unset].port);
    let said = town.console(&format!("setclass {place} log"));
    let class = eventually(60, "the new class", || {
        let listed = town.listed(&town.status(), unset)?;
        let class = text(&listed["class_type"]);
        (class == "log").then(|| (class, text(&listed["class_source"])))
    });
    println!("CLASS {program:?}: {said:?} {class:?}");
    assert_eq!(class.1, "set_class");
}

#[test]
#[ignore = "needs the original programs"]
fn a_class_set_by_the_console_is_followed() {
    thread::scope(|scope| {
        [Program::Original, Program::Native]
            .into_iter()
            .for_each(|program| {
                scope.spawn(move || follows_class(program));
            });
    });
}
