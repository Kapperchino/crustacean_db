mod town;

use std::{
    collections::BTreeSet,
    fs, thread,
    time::{Duration, Instant},
};

use serde_json::Value;
use town::{Program, Town, eventually, place};

const PROGRAMS: [Program; 2] = [Program::Original, Program::Native];
const PATIENCE: Duration = Duration::from_secs(60);

fn paths(value: &Value, prefix: &str) -> BTreeSet<String> {
    match value {
        Value::Object(fields) => fields
            .iter()
            .flat_map(|(name, value)| paths(value, &format!("{prefix}/{name}")))
            .collect(),
        _ => BTreeSet::from([prefix.to_owned()]),
    }
}

fn message_names(status: &Value) -> BTreeSet<String> {
    let messages = status
        .pointer("/cluster/messages")
        .and_then(Value::as_array);
    let names = messages.into_iter().flatten();
    names
        .filter_map(|message| message["name"].as_str().map(str::to_owned))
        .collect()
}

fn complete(town: &Town, member: usize) -> Option<Value> {
    let status = town.status();
    let listed = town.listed(&status, member)?;
    let is_complete = !message_names(&status).contains("status_incomplete");
    (is_complete && listed.get("cpu").is_some()).then_some(listed)
}

fn await_worker(town: &mut Town, member: usize) -> Value {
    let began = Instant::now();
    let mut found = complete(town, member);
    while found.is_none() {
        let is_late = began.elapsed() > PATIENCE;
        assert!(!is_late, "no complete status: {}", town.portrait(member));
        thread::sleep(Duration::from_millis(250));
        found = complete(town, member);
    }
    found.unwrap()
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn status_describes_a_native_worker_like_an_original_one() {
    let [original, native] = PROGRAMS.map(|program| {
        let mut town = Town::found(&["unset"]);
        let member = town.join(program, "router");
        let listed = await_worker(&mut town, member);
        let host = town.listed(&town.status(), 0).unwrap();
        ["fault_domain", "machine_id", "version"]
            .iter()
            .for_each(|name| assert_eq!(listed[name], host[name], "{program:?} {name}"));
        assert_eq!(listed["class_type"], "router");
        assert_eq!(listed["class_source"], "command_line");
        assert_eq!(listed["messages"], Value::Array(Vec::new()));
        listed
    });
    assert_eq!(paths(&native, ""), paths(&original, ""));
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_worker_follows_the_cluster_through_a_new_controller() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = Town::found(&["unset"]);
        let member = town.join(*program, "router");
        await_worker(&mut town, member);
        let changes = |town: &Town| {
            let events = town.events_of(member, "GotServerDBInfoChange");
            events
                .last()
                .map(|event| (events.len(), event["MasterID"].clone()))
        };
        let (before, master) = eventually(20, "the first news", || changes(&town));
        town.stop(0);
        thread::sleep(Duration::from_secs(2));
        town.resume(0);
        let (_, successor) = eventually(60, "news of another master", || {
            changes(&town).filter(|(after, latest)| *after > before && *latest != master)
        });
        assert_ne!(successor, master);
        await_worker(&mut town, member);
        town.keeps("hello", "world");
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn news_reaches_more_workers_than_the_controller_tells() {
    let mut town = Town::found(&["unset"]);
    let members: Vec<usize> = (0..12)
        .map(|_| town.join(Program::Native, "router"))
        .collect();
    let latest = |town: &Town, member: usize| {
        let events = town.events_of(member, "GotServerDBInfoChange");
        events.last().map(|event| event["ChangeID"].clone())
    };
    eventually(60, "the same news everywhere", || {
        let known: BTreeSet<Option<String>> = members
            .iter()
            .map(|member| latest(&town, *member))
            .collect();
        (known.len() == 1 && !known.contains(&None)).then_some(())
    });
    let told = latest(&town, members[0]);
    town.console("configure logs=2");
    let informed = eventually(60, "newer news everywhere", || {
        let known: BTreeSet<Option<String>> = members
            .iter()
            .map(|member| latest(&town, *member))
            .collect();
        (known.len() == 1 && !known.contains(&told)).then_some(known)
    });
    assert_eq!(informed.len(), 1);
    thread::sleep(Duration::from_secs(6));
    let finished = town.events_of(0, "DBInfoFinishBroadcast");
    let behind = finished.last().map(|event| event["NotUpdated"].clone());
    assert_eq!(behind.as_deref(), Some("0"));
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_role_it_cannot_play_is_refused_aloud() {
    let mut town = Town::found(&["unset"]);
    let member = town.join(Program::Native, "storage");
    let refused = eventually(90, "a refused recruitment", || {
        town.events_of(member, "RecruitmentRefused").pop()
    });
    assert_eq!(refused["Role"], "StorageServer");
    assert_eq!(refused["Severity"], "30");
    town.keeps("hello", "world");
    assert!(town.roles(&town.status(), member).is_empty());
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn the_console_can_kill_a_worker() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = Town::found(&["unset"]);
        let member = town.join(*program, "router");
        await_worker(&mut town, member);
        let own = place(town.members[member].port);
        let killed = town.console(&format!("kill; kill {own}; sleep 1"));
        assert!(killed.contains("Attempted to kill"), "{killed}");
        let status = eventually(20, "its end", || town.ended(member));
        assert_eq!(status.code(), Some(0), "{program:?}");
        assert_eq!(town.events_of(member, "ProcessReboot").len(), 1);
        assert!(town.trace(member).trim_end().ends_with("</Trace>"));
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_folder_with_stores_is_not_touched() {
    let mut town = Town::found(&["unset"]);
    town.keeps("hello", "world");
    town.stop(0);
    let member = town.join(Program::Native, "stateless");
    town.stop(member);
    let (taken, own) = (town.members[0].port, town.members[member].port);
    fs::remove_dir_all(town.folder.join(format!("data-{own}"))).unwrap_or_default();
    let stores = town.folder.join(format!("data-{taken}"));
    fs::rename(&stores, town.folder.join(format!("data-{own}"))).unwrap();
    town.resume(member);
    let status = eventually(20, "its end", || town.ended(member));
    assert_eq!(status.code(), Some(1));
    assert!(!town.events_of(member, "DataFolderHoldsStores").is_empty());
    fs::rename(town.folder.join(format!("data-{own}")), &stores).unwrap();
    town.resume(0);
    let found = town.console("get hello");
    assert!(found.contains("`hello' is `world'"), "{found}");
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_worker_can_become_the_only_coordinator() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = Town::found(&["unset"]);
        let member = town.join(*program, "router");
        await_worker(&mut town, member);
        town.keeps("hello", "world");
        let own = place(town.members[member].port);
        let moved = town.console(&format!("coordinators {own}"));
        assert!(moved.contains("Coordination state changed"), "{moved}");
        let coordinates = |town: &Town| {
            let roles = town.roles(&town.status(), member);
            roles.contains("coordinator").then_some(())
        };
        eventually(60, "the coordinator's role", || coordinates(&town));
        town.stop(member);
        town.stop(0);
        thread::sleep(Duration::from_secs(1));
        town.resume(member);
        town.resume(0);
        eventually(60, "the coordinator's return", || coordinates(&town));
        let found = town.console("get hello");
        assert!(found.contains("`hello' is `world'"), "{program:?} {found}");
        town.keeps("later", "words");
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_worker_comes_back_after_a_long_sleep() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = Town::found(&["unset"]);
        let member = town.join(*program, "router");
        await_worker(&mut town, member);
        town.signal(member, "-STOP");
        eventually(60, "a cluster without the sleeper", || {
            let status = town.status();
            let is_answered = status.pointer("/cluster/processes").is_some();
            (is_answered && town.listed(&status, member).is_none()).then_some(())
        });
        town.signal(member, "-CONT");
        await_worker(&mut town, member);
        assert_eq!(town.events_of(member, "ProgramStart").len(), 1);
    });
}
