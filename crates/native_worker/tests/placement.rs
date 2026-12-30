mod town;

use std::{collections::BTreeSet, thread, time::Duration};

use town::{Program, Town, eventually};

const PROGRAMS: [Program; 2] = [Program::Original, Program::Native];

struct Layout {
    programs: &'static [Program],
    others: &'static [&'static str],
    own: &'static str,
    given: &'static [&'static str],
}

const NATIVE: [Program; 1] = [Program::Native];

const SAFE: [Layout; 9] = [
    Layout {
        programs: &PROGRAMS,
        others: &["storage", "log", "stateless"],
        own: "data_distributor",
        given: &["DataDistributor", "Worker"],
    },
    Layout {
        programs: &PROGRAMS,
        others: &["unset", "data_distributor"],
        own: "master",
        given: &["ConsistencyScan", "MasterServer", "Ratekeeper", "Worker"],
    },
    Layout {
        programs: &PROGRAMS,
        others: &["storage", "log", "stateless"],
        own: "consistency_scan",
        given: &["ConsistencyScan", "Worker"],
    },
    Layout {
        programs: &PROGRAMS,
        others: &["storage", "log", "stateless"],
        own: "resolution",
        given: &["Resolver", "Worker"],
    },
    Layout {
        programs: &NATIVE,
        others: &["storage", "log", "stateless"],
        own: "commit_proxy",
        given: &["CommitProxyServer", "Worker"],
    },
    Layout {
        programs: &PROGRAMS,
        others: &["storage", "log", "stateless", "cluster_controller"],
        own: "commit_proxy",
        given: &["CommitProxyServer", "Worker"],
    },
    Layout {
        programs: &PROGRAMS,
        others: &["storage", "log", "stateless"],
        own: "grv_proxy",
        given: &["GrvProxyServer", "Worker"],
    },
    Layout {
        programs: &PROGRAMS,
        others: &["storage", "log", "stateless"],
        own: "ratekeeper",
        given: &["Ratekeeper", "Worker"],
    },
    Layout {
        programs: &PROGRAMS,
        others: &["unset"],
        own: "resolution",
        given: &["Resolver", "Worker"],
    },
];

const UNSAFE: [(&[&str], &str); 6] = [
    (&["unset"], "master"),
    (&["unset", "stateless", "stateless"], "master"),
    (&["storage", "log", "cluster_controller"], "commit_proxy"),
    (&["storage", "log"], "grv_proxy"),
    (&["storage", "log"], "ratekeeper"),
    (&["storage", "log"], "consistency_scan"),
];

const HARMLESS: [&str; 8] = [
    "ClusterController",
    "CommitProxyServer",
    "ConsistencyScan",
    "GrvProxyServer",
    "MasterServer",
    "Ratekeeper",
    "Resolver",
    "Worker",
];

fn try_out(others: &[&'static str], program: Program, own: &'static str) -> BTreeSet<String> {
    let mut town = Town::found(others);
    eventually(60, "every other process", || {
        let status = town.status();
        let mut members = 0..town.members.len();
        let is_missing = |member| town.listed(&status, member).is_none();
        (!members.any(is_missing)).then_some(())
    });
    let member = town.join(program, own);
    eventually(60, "the first status", || {
        town.listed(&town.status(), member).map(drop)
    });
    thread::sleep(Duration::from_secs(60));
    town.keeps("hello", "world");
    assert!(town.events_of(member, "RecruitmentRefused").is_empty());
    let begun = town.events_of(member, "Role");
    let begun = begun.iter().filter(|event| event["Transition"] == "Begin");
    let given = begun.map(|event| event["As"].clone()).collect();
    println!("{others:?} + {program:?} {own}: {given:?}");
    given
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn with_the_promised_company_only_playable_roles_are_given() {
    PROGRAMS.iter().for_each(|program| {
        thread::scope(|scope| {
            let layouts = SAFE.iter();
            let layouts = layouts.filter(|layout| layout.programs.contains(program));
            layouts.for_each(|layout| {
                scope.spawn(|| {
                    let given = try_out(layout.others, *program, layout.own);
                    let expected = layout.given.iter().map(|role| role.to_string());
                    assert_eq!(given, expected.collect());
                });
            });
        });
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn without_the_company_other_roles_are_given_too() {
    thread::scope(|scope| {
        UNSAFE.iter().for_each(|(others, own)| {
            scope.spawn(|| {
                let given = try_out(others, Program::Original, own);
                assert!(!given.iter().all(|role| HARMLESS.contains(&role.as_str())));
            });
        });
    });
}
