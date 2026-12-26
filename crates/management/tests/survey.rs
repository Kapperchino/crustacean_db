mod town;

use crustacean_encryption::json::Json;
use crustacean_management::{
    replication::Surveyor,
    staff::Class,
    survey::{Advice, advise},
};
use town::{Town, address};

fn process(last: usize, extra: &str) -> String {
    format!(
        r#""p{last}":{{"address":"1.2.3.{last}:4500","class_source":"command_line",
        "class_type":"unset","machine_id":"m{last}"{extra}}}"#
    )
}

fn advice(replication: &str, configuration: &str, processes: &[String]) -> Option<Advice> {
    let machines: Vec<_> = (1..=processes.len())
        .map(|last| format!(r#""m{last}":{{"datacenter_id":"dc"}}"#))
        .collect();
    let status = format!(
        r#"{{"cluster":{{"configuration":{{"redundancy":{{"factor":"{replication}"}}{configuration}}},
        "machines":{{{}}},"processes":{{{}}}}}}}"#,
        machines.join(","),
        processes.join(",")
    );
    let town = Town::with(&[]);
    let status = Json::try_from(status.as_bytes()).expect("a status");
    advise(&town, &status, &town.usual())
}

#[test]
fn a_status_becomes_advice_for_its_processes() {
    let processes: Vec<_> = (1..=40).map(|last| process(last, "")).collect();
    let found = advice("triple", r#","logs":7"#, &processes).expect("advice");
    assert_eq!(found.replication, "triple");
    assert_eq!(found.suggestion.cluster.processes, 40);
    assert_eq!(found.suggestion.logs.automatic, 7);
    assert_eq!(found.suggestion.commit_proxies.old, 3);
    assert_eq!(found.tuning.replication, None);
    let drafted = found.tuning.classes;
    assert_eq!(drafted.get(&address(1, 4500)), Some(&Class::DRAFTED));
    assert!(drafted.values().all(|class| *class == Class::DRAFTED));
}

#[test]
fn excluded_processes_do_not_count() {
    let mut processes: Vec<_> = (1..=28).map(|last| process(last, "")).collect();
    processes.push(process(29, r#","excluded":true"#));
    let found = advice("triple", "", &processes).expect("advice");
    assert_eq!(found.suggestion.cluster.processes, 28);
    assert!(!found.tuning.classes.contains_key(&address(29, 4500)));
}

#[test]
fn an_incomplete_status_gives_no_advice() {
    let nameless = vec![r#""p1":{"address":"1.2.3.1:4500"}"#.to_owned()];
    assert_eq!(advice("triple", "", &nameless), None);
    let few: Vec<_> = (1..=16).map(|last| process(last, "")).collect();
    assert_eq!(advice("triple", "", &few), None);
    let town = Town::with(&[]);
    assert_eq!(advise(&town, &Json::Null, &town.usual()), None);
}
