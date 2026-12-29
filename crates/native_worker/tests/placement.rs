mod town;

use std::{collections::BTreeSet, thread, time::Duration};

use town::{Program, Town, eventually};

const PROGRAMS: [Program; 2] = [Program::Original, Program::Native];

struct Layout {
    others: &'static [&'static str],
    own: &'static str,
    given: &'static [&'static str],
}

const SAFE: [Layout; 5] = [
    Layout {
        others: &["unset", "data_distributor", "consistency_scan"],
        own: "master",
        given: &["MasterServer", "Ratekeeper", "Worker"],
    },
    Layout {
        others: &["storage", "log", "stateless"],
        own: "resolution",
        given: &["Resolver", "Worker"],
    },
    Layout {
        others: &["storage", "log", "stateless"],
        own: "grv_proxy",
        given: &["GrvProxyServer", "Worker"],
    },
    Layout {
        others: &["storage", "log", "stateless"],
        own: "ratekeeper",
        given: &["Ratekeeper", "Worker"],
    },
    Layout {
        others: &["unset"],
        own: "resolution",
        given: &["Resolver", "Worker"],
    },
];

const UNSAFE: [(&[&str], &str); 5] = [
    (&["unset"], "master"),
    (&["unset", "stateless", "stateless"], "master"),
    (&["storage", "log"], "resolution"),
    (&["storage", "log"], "grv_proxy"),
    (&["storage", "log"], "ratekeeper"),
];

const HARMLESS: [&str; 6] = [
    "ClusterController",
    "GrvProxyServer",
    "MasterServer",
    "Ratekeeper",
    "Resolver",
    "Worker",
];

fn try_out(others: &[&'static str], program: Program, own: &'static str) -> BTreeSet<String> {
    let mut town = Town::found(others);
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
            SAFE.iter().for_each(|layout| {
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
