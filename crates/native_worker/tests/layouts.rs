mod town;

use std::{
    collections::BTreeSet,
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;
use town::{Event, Program, Town, eventually};

const COMPARED: [&str; 9] = [
    "commit_proxy",
    "consistency_scan",
    "data_distributor",
    "grv_proxy",
    "log",
    "master",
    "ratekeeper",
    "resolver",
    "storage",
];
const SETTLING: Duration = Duration::from_secs(15);
const SIDE_BY_SIDE: usize = 3;
const DRAWS: usize = 7;

struct Layout {
    configuration: &'static str,
    processes: &'static [&'static str],
}

const LAYOUTS: [Layout; 24] = [
    Layout {
        configuration: "single ssd",
        processes: &["unset@a"],
    },
    Layout {
        configuration: "single ssd",
        processes: &["unset@a", "unset@b", "unset@c"],
    },
    Layout {
        configuration: "single memory",
        processes: &["stateless@a", "stateless@b", "log@a", "storage@b"],
    },
    Layout {
        configuration: "single ssd",
        processes: &[
            "storage@a",
            "storage@b",
            "storage@c",
            "stateless@a",
            "log@b",
        ],
    },
    Layout {
        configuration: "single ssd",
        processes: &["stateless@a", "unset@b", "unset@c"],
    },
    Layout {
        configuration: "double ssd",
        processes: &["unset@a", "unset@b", "unset@c", "unset@d"],
    },
    Layout {
        configuration: "double ssd",
        processes: &[
            "log@a",
            "log@b",
            "log@c",
            "storage@a",
            "storage@b",
            "storage@c",
            "stateless@a",
            "stateless@b",
            "stateless@c",
        ],
    },
    Layout {
        configuration: "double ssd",
        processes: &[
            "log@a",
            "log@b",
            "storage@a",
            "storage@b",
            "unset@c",
            "unset@d",
        ],
    },
    Layout {
        configuration: "double ssd logs=2",
        processes: &[
            "log@a",
            "log@b",
            "log@c",
            "log@d",
            "storage@a",
            "storage@b",
            "storage@c",
            "stateless@a",
            "stateless@b",
        ],
    },
    Layout {
        configuration: "double ssd logs=3",
        processes: &[
            "log@a",
            "log@a",
            "log@b",
            "log@c",
            "storage@a",
            "storage@b",
            "stateless@a",
            "stateless@b",
        ],
    },
    Layout {
        configuration: "double ssd",
        processes: &["storage@a", "storage@b", "storage@c", "storage@d"],
    },
    Layout {
        configuration: "double memory",
        processes: &["unset@a", "unset@b", "unset@c", "log@d", "log@e"],
    },
    Layout {
        configuration: "double ssd",
        processes: &[
            "transaction@a",
            "transaction@b",
            "transaction@c",
            "storage@a",
            "storage@b",
            "storage@c",
            "stateless@a",
            "stateless@b",
        ],
    },
    Layout {
        configuration: "double ssd",
        processes: &[
            "unset@a",
            "unset@b",
            "stateless@a",
            "stateless@b",
            "log@a",
            "log@b",
            "storage@a",
            "storage@b",
        ],
    },
    Layout {
        configuration: "triple ssd",
        processes: &[
            "log@a",
            "log@b",
            "log@c",
            "storage@a",
            "storage@b",
            "storage@c",
            "stateless@a",
            "stateless@b",
            "stateless@c",
        ],
    },
    Layout {
        configuration: "triple ssd logs=4",
        processes: &[
            "log@a",
            "log@b",
            "log@c",
            "log@d",
            "log@e",
            "storage@a",
            "storage@b",
            "storage@c",
            "stateless@a",
            "stateless@b",
            "stateless@c",
        ],
    },
    Layout {
        configuration: "triple memory",
        processes: &["unset@a", "unset@b", "unset@c", "unset@d", "unset@e"],
    },
    Layout {
        configuration: "triple ssd",
        processes: &[
            "log@a",
            "log@a",
            "log@b",
            "log@c",
            "storage@a",
            "storage@b",
            "storage@c",
            "stateless@a",
            "stateless@b",
        ],
    },
    Layout {
        configuration: "single ssd commit_proxies=3 resolvers=2",
        processes: &[
            "stateless@a",
            "stateless@b",
            "stateless@c",
            "stateless@d",
            "stateless@e",
            "stateless@f",
            "log@a",
            "storage@b",
        ],
    },
    Layout {
        configuration: "single ssd commit_proxies=1 grv_proxies=1 resolvers=1",
        processes: &[
            "stateless@a",
            "stateless@b",
            "stateless@c",
            "log@a",
            "storage@b",
        ],
    },
    Layout {
        configuration: "single ssd commit_proxies=2 grv_proxies=2",
        processes: &[
            "commit_proxy@a",
            "commit_proxy@b",
            "grv_proxy@a",
            "grv_proxy@b",
            "log@a",
            "storage@b",
            "stateless@c",
        ],
    },
    Layout {
        configuration: "single ssd resolvers=2",
        processes: &[
            "resolution@a",
            "resolution@b",
            "stateless@a",
            "stateless@b",
            "log@a",
            "storage@b",
        ],
    },
    Layout {
        configuration: "three_data_hall ssd",
        processes: &[
            "unset@a/x",
            "unset@b/x",
            "unset@c/y",
            "unset@d/y",
            "unset@e/z",
            "unset@f/z",
        ],
    },
    Layout {
        configuration: "three_data_hall ssd",
        processes: &[
            "log@a/x",
            "log@b/x",
            "log@c/y",
            "log@d/y",
            "storage@e/x",
            "storage@f/y",
            "storage@g/z",
            "stateless@h/x",
            "stateless@i/y",
        ],
    },
];

type Company = Vec<(String, Vec<String>)>;

fn joined(town: &mut Town, program: Program, process: &'static str) -> usize {
    let (class, home) = process.split_once('@').unwrap();
    let (zone, hall) = home.split_once('/').unwrap_or((home, "none"));
    let locality = ["--locality-zoneid", zone, "--locality-data_hall", hall];
    town.join_with(program, class, &locality)
}

fn time(event: &Event) -> f64 {
    event["Time"].parse().unwrap()
}

fn duties(town: &Town, status: &Value, member: usize) -> Vec<String> {
    let listed = town.listed(status, member);
    let roles = listed.and_then(|process| process["roles"].as_array().cloned());
    let roles = roles.into_iter().flatten();
    let mut roles: Vec<String> = roles
        .filter_map(|role| role["role"].as_str().map(str::to_owned))
        .filter(|role| COMPARED.contains(&role.as_str()))
        .collect();
    roles.sort();
    roles
}

fn settled(layout: &Layout, program: Program) -> Company {
    let hall = ["--locality-zoneid", "hall", "--locality-data_hall", "none"];
    let mut town = Town::gathering("coordinator", &hall);
    let controller = joined(&mut town, program, "cluster_controller@office");
    let members: Vec<usize> = layout
        .processes
        .iter()
        .map(|process| joined(&mut town, Program::Original, process))
        .collect();
    let reached = |status: &str| {
        eventually(90, status, || {
            let states = town.events_of(controller, "MasterRecoveryState");
            let mut states = states.iter();
            states.find(|state| state["Status"] == status).map(time)
        })
    };
    reached("configuration_never_created");
    eventually(60, "every process", || {
        let known = town.events_of(controller, "ClusterControllerActualWorkers");
        let known: BTreeSet<String> = known
            .iter()
            .map(|event| event["ProcessId"].clone())
            .collect();
        (known.len() >= town.members.len()).then_some(())
    });
    town.create(layout.configuration);
    reached("accepting_commits");
    reached("fully_recovered");
    let began = Instant::now();
    town.console("writemode on; set first write");
    eventually(60, "the first write read back", || {
        let kept = town.console("get first");
        kept.contains("is `write'").then_some(())
    });
    println!(
        "READ BACK {program:?} {} on {} processes after {:.1} s",
        layout.configuration,
        layout.processes.len(),
        began.elapsed().as_secs_f64()
    );
    thread::sleep(SETTLING);
    let status = town.status();
    let mut company: Company = members
        .iter()
        .map(|member| {
            (
                town.members[*member].class.to_owned(),
                duties(&town, &status, *member),
            )
        })
        .chain([0, controller].map(|member| ("aside".to_owned(), duties(&town, &status, member))))
        .collect();
    company.sort();
    company
}

fn draws_alike(place: usize, original: &Company, native: &Company) -> bool {
    let layout = &LAYOUTS[place];
    let drawn = |program: Program, first: &Company| {
        let further = (0..DRAWS).map(|_| settled(layout, program));
        [first.clone()].into_iter().chain(further).collect()
    };
    let (originals, natives): (BTreeSet<Company>, BTreeSet<Company>) = thread::scope(|scope| {
        let originals = scope.spawn(|| drawn(Program::Original, original));
        let natives = scope.spawn(|| drawn(Program::Native, native));
        (originals.join().unwrap(), natives.join().unwrap())
    });
    let shared = originals.intersection(&natives).count();
    println!(
        "DRAWN {place}: {} fillings by the original, {} by ours, {shared} in common",
        originals.len(),
        natives.len()
    );
    originals
        .iter()
        .for_each(|company| println!("  original {company:?}"));
    natives
        .iter()
        .for_each(|company| println!("  native   {company:?}"));
    shared > 0 && originals.len() > 1
}

#[test]
#[ignore = "needs the original programs"]
fn a_native_controller_fills_the_offices_as_an_original_one() {
    let places: Vec<usize> = (0..LAYOUTS.len()).collect();
    let judged: Vec<(usize, Company, Company)> = places
        .chunks(SIDE_BY_SIDE)
        .flat_map(|places| {
            thread::scope(|scope| {
                let founded = places.iter().map(|place| {
                    let layout = &LAYOUTS[*place];
                    let original = scope.spawn(|| settled(layout, Program::Original));
                    let native = scope.spawn(|| settled(layout, Program::Native));
                    (*place, original, native)
                });
                let founded: Vec<_> = founded.collect();
                let judged = founded.into_iter().map(|(place, original, native)| {
                    (place, original.join().unwrap(), native.join().unwrap())
                });
                judged.collect::<Vec<_>>()
            })
        })
        .collect();
    let unlike = judged.iter().filter(|(place, original, native)| {
        let agrees = original == native || draws_alike(*place, original, native);
        let Layout {
            configuration,
            processes,
        } = &LAYOUTS[*place];
        let verdict = match (original == native, agrees) {
            (true, _) => "same",
            (false, true) => "drawn by lot",
            (false, false) => "DIFFERENT",
        };
        println!("LAYOUT {place} {verdict}: {configuration} on {processes:?}");
        if !agrees {
            println!("  original {original:?}\n  native   {native:?}");
        }
        !agrees
    });
    assert_eq!(unlike.count(), 0);
}
