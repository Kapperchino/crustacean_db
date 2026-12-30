mod bench;
mod town;

use std::{cell::Cell, collections::BTreeSet, rc::Rc, thread, time::Duration};

use bench::{place, with_database, with_server};
use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction, transact};
use crustacean_core::key::KeyRange;
use crustacean_native_coordinator::presence::stream;
use crustacean_native_database::{
    database::NativeDatabase,
    listing::{listing, server},
    transaction::NativeTransaction,
};
use crustacean_native_network::{
    service::{Asked, Inbox, Remote, Vacancy},
    station::NativeNetwork,
};
use crustacean_runtime::{host::Host, priority::Priority};
use crustacean_transport::station::Station;
use crustacean_wire::interface::storage::{
    GetKeyValuesRequest, StorageServerInterface, WaitMetricsRequest,
};
use futures::future::{join, select};
use town::{Event, Program, Town, eventually};

const PROGRAMS: [Program; 2] = [Program::Original, Program::Native];
const ROWS: usize = 3_000;
const BATCH: usize = 100;

fn compares(town: &Town, member: usize) -> Option<()> {
    let status = town.status();
    let is_recovered = status.pointer("/cluster/recovery_state/name")? == "fully_recovered";
    let roles = town.roles(&status, member);
    (is_recovered && roles.contains("consistency_scan")).then_some(())
}

fn finished_rounds(town: &Town) -> i64 {
    let status = town.status();
    let rounds = status.pointer("/cluster/consistency_scan_info/finished_rounds");
    rounds.and_then(|rounds| rounds.as_i64()).unwrap_or(0)
}

fn bytes_read(town: &Town) -> f64 {
    let status = town.status();
    let bytes = status.pointer("/cluster/consistency_scan_info/bytes_read_prev_round");
    bytes.and_then(|bytes| bytes.as_f64()).unwrap_or(0.0)
}

async fn fill(database: NativeDatabase, value: u8) {
    for batch in 0..ROWS / BATCH {
        let done = transact(&database, async |transaction: &NativeTransaction| {
            (0..BATCH).try_for_each(|row| {
                let name = format!("row/{:06}", batch * BATCH + row);
                transaction.set(name.as_bytes(), &[value; 1_000])
            })
        });
        done.await.unwrap();
    }
}

fn twofold(program: Program) -> (Town, usize) {
    let mut town = Town::found(&["unset"]);
    town.join_with(
        Program::Original,
        "storage",
        &["--locality-zoneid", "second"],
    );
    let member = town.join(program, "consistency_scan");
    eventually(60, "the recruitment", || compares(&town, member));
    with_database(&town, async |database| fill(database, b'a').await);
    town.console("configure double");
    eventually(150, "the second copy", || {
        let status = town.status();
        let replicas = status.pointer("/cluster/data/state/min_replicas_remaining");
        let is_healthy = status.pointer("/cluster/data/state/healthy")? == true;
        (is_healthy && replicas? == 2).then_some(())
    });
    (town, member)
}

struct Round {
    kinds: Vec<String>,
    fields: BTreeSet<String>,
}

fn is_own(event: &Event) -> bool {
    event["Type"].starts_with("Consistency") || event["Type"] == "TestFailure"
}

fn round(town: &Town, member: usize) -> Option<Round> {
    let events = town.events(member);
    let own: Vec<&Event> = events.iter().filter(|event| is_own(event)).collect();
    let lives: Vec<&[&Event]> = own
        .split_inclusive(|event| event["Type"] == "ConsistencyScan_Done")
        .collect();
    let life = lives.iter().find(|life| {
        let is = |kind: &str| life.iter().any(|event| event["Type"] == kind);
        is("ConsistencyCheck_RateLimitForThisRound") && is("ConsistencyScan_Done")
    })?;
    let begin = life
        .iter()
        .rposition(|event| event["Type"] == "ConsistencyScan_Starting");
    let life = &life[begin.unwrap_or(0)..];
    let mut kinds: Vec<String> = life.iter().map(|event| event["Type"].clone()).collect();
    let mut known = BTreeSet::new();
    kinds.retain(|kind| known.insert(kind.clone()));
    let fields = life.iter().map(|event| {
        let names: Vec<&str> = event.keys().map(String::as_str).collect();
        format!("{}: {}", event["Type"], names.join(","))
    });
    Some(Round {
        kinds,
        fields: fields.collect(),
    })
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_copies_are_compared_alike() {
    let rounds = PROGRAMS.map(|program| {
        let (town, member) = twofold(program);
        assert_eq!(finished_rounds(&town), 0);
        town.console("consistencyscan on maxRate 50000000 targetInterval 10");
        eventually(120, "two rounds", || {
            (finished_rounds(&town) >= 2).then_some(())
        });
        let round = eventually(30, "a whole round", || round(&town, member));
        let bytes = bytes_read(&town);
        println!("{program:?}: {bytes} bytes, {:#?}", round.kinds);
        assert!(town.events_of(member, "TestFailure").is_empty());
        assert!(bytes > 2.0 * ROWS as f64 * 1_000.0);
        (round, bytes)
    });
    let [(original, original_bytes), (native, native_bytes)] = rounds;
    assert_eq!(original.kinds, native.kinds);
    assert_eq!(original.fields, native.fields);
    assert!((original_bytes / native_bytes).ln().abs() < 0.05);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn writes_during_a_scan_are_no_difference() {
    PROGRAMS.iter().for_each(|program| {
        let (town, member) = twofold(*program);
        town.console("consistencyscan on maxRate 50000000 targetInterval 10");
        with_database(&town, async |database| {
            let end = database.host().now() + 25.0;
            let mut value = b'b';
            while database.host().now() < end {
                fill(database.clone(), value).await;
                value = value.wrapping_add(1);
            }
        });
        let rounds = finished_rounds(&town);
        println!("{program:?}: {rounds} rounds during the writes");
        assert!(rounds > 1);
        assert!(town.events_of(member, "TestFailure").is_empty());
    });
}

const SERVERS: &[u8] = b"\xff/serverList/";
const CHANGED: &[u8] = b"row/000123";
const MISSING: &[u8] = b"row/000125";

struct Liar {
    real: StorageServerInterface,
    network: NativeNetwork,
    rows: Inbox<GetKeyValuesRequest>,
    metrics: Inbox<WaitMetricsRequest>,
}

impl Liar {
    fn stand_in(network: &NativeNetwork, real: StorageServerInterface) -> (Self, Bytes) {
        let usual = Priority::DEFAULT_ENDPOINT;
        let unused = [0, 1, 3].map(|_| Vacancy::<WaitMetricsRequest>::new(network, usual));
        let rows = Vacancy::new(network, usual);
        let metrics = Vacancy::new(network, usual);
        let first = network.insert_adjacent(&[
            unused[0].stream,
            unused[1].stream,
            rows.stream,
            unused[2].stream,
            metrics.stream,
        ])[0];
        let unused = unused.into_iter().zip([0, 1, 3]);
        unused.for_each(|(vacancy, index)| drop(vacancy.at(first.adjusted(index))));
        let mut own = real.clone();
        own.get_value = stream(network.station().contact())(first);
        let liar = Self {
            real,
            network: network.clone(),
            rows: rows.at(first.adjusted(2)),
            metrics: metrics.at(first.adjusted(4)),
        };
        (liar, listing(&own))
    }

    async fn tell_rows(&self) {
        let real: Remote<GetKeyValuesRequest> =
            Remote::at(&self.network, place(&self.real.get_key_values()));
        loop {
            let Asked { request, caller } = self.rows.next().await.unwrap();
            let asked = real.ask(|reply| GetKeyValuesRequest { reply, ..request });
            let answer = asked.await.map(|mut answer| {
                answer.rows.0.retain(|row| row.key != MISSING);
                let changed = answer.rows.0.iter_mut().filter(|row| row.key == CHANGED);
                changed.for_each(|row| row.value = Bytes::from_static(b"another"));
                answer
            });
            caller.answer(answer.map_err(|fault| fault.code));
        }
    }

    async fn tell_metrics(&self) {
        let real: Remote<WaitMetricsRequest> =
            Remote::at(&self.network, place(&self.real.wait_metrics()));
        loop {
            let Asked { request, caller } = self.metrics.next().await.unwrap();
            let asked = real.ask(|reply| WaitMetricsRequest { reply, ..request });
            caller.answer(asked.await.map_err(|fault| fault.code));
        }
    }
}

async fn enlist(database: &NativeDatabase, network: &NativeNetwork, port: u16) -> Liar {
    let liar = Cell::new(None);
    let done = transact(database, async |transaction: &NativeTransaction| {
        transaction.claim(Privilege::SystemKeys)?;
        let listed = KeyRange::starting_with(Bytes::from_static(SERVERS));
        let listed = transaction.scan(&listed, 10).await?.every();
        let row = listed.into_iter().find(|row| {
            let interface = server(&row.value).unwrap();
            place(&interface.get_value).contact.primary.port == port
        });
        let row = row.unwrap();
        let (stand_in, record) = Liar::stand_in(network, server(&row.value)?);
        liar.set(Some(stand_in));
        transaction.set(&row.key, &record)
    });
    done.await.unwrap();
    liar.into_inner().unwrap()
}

fn differences(town: &Town, member: usize) -> Vec<Event> {
    town.events_of(member, "ConsistencyCheck_DataInconsistent")
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_different_copy_is_found_alike() {
    let findings = PROGRAMS.map(|program| {
        let (town, member) = twofold(program);
        town.console("consistencyscan on maxRate 50000000 targetInterval 10");
        let port = town.members[1].port;
        let town = Rc::new(town);
        let watched = town.clone();
        with_server(&town, async move |database, network| {
            let liar = enlist(&database, &network, port).await;
            let telling = Box::pin(join(liar.tell_rows(), liar.tell_metrics()));
            let noticing = Box::pin(async {
                let mut looks = 0;
                while differences(&watched, member).is_empty() && looks < 90 {
                    let pause = database.host().pause(1.0, Priority::DEFAULT_DELAY);
                    pause.await.unwrap();
                    looks += 1;
                }
            });
            select(telling, noticing).await;
        });
        let found = differences(&town, member).into_iter().next();
        let found = found.expect("the difference is found");
        println!("{program:?}: {found:?}");
        let failures = town.events_of(member, "TestFailure");
        let mut uniques = [&found["Server0Uniques"], &found["Server1Uniques"]].map(String::clone);
        let mut keys = [&found["Server0UniqueKey"], &found["Server1UniqueKey"]].map(String::clone);
        uniques.sort();
        keys.sort();
        let failure = &failures[0];
        let told = ["Reason", "Workload", "Severity"].map(|name| failure[name].clone());
        let mismatches = ["ValueMismatches", "ValueMismatchKey", "Severity", "IsTSS"];
        let mismatches = mismatches.map(|name| found[name].clone());
        eventually(60, "the end of the round", || {
            let ends = town.events_of(member, "ConsistencyScan_Failed");
            (!ends.is_empty()).then_some(())
        });
        (uniques, keys, mismatches, told)
    });
    assert_eq!(findings[0], findings[1]);
    assert_eq!(findings[0].0, ["0", "1"]);
    assert_eq!(findings[0].2[1], "row/000123");
}

fn last_steps(town: &Town, member: usize) -> Option<Vec<String>> {
    let events = town.events(member);
    let is_role = |event: &&Event| event["Type"] == "Role" && event["As"] == "ConsistencyScan";
    let begun = events.iter().find(is_role)?;
    let steps = events.iter().filter(|event| {
        let is_refresh = event
            .get("Transition")
            .is_some_and(|step| step == "Refresh");
        let is_own = event["ID"] == begun["ID"] || is_own(event);
        is_own && !is_refresh
    });
    let steps = steps.map(|event| {
        let names: Vec<&str> = event.keys().map(String::as_str).collect();
        let fixed = ["Transition", "Name", "Error", "Reason"];
        let fixed = fixed.iter().filter_map(|name| event.get(*name));
        let fixed: Vec<&str> = fixed.map(String::as_str).collect();
        format!("{} {fixed:?} {}", event["Type"], names.join(","))
    });
    let steps: Vec<String> = steps.collect();
    Some(steps)
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_waiting_scan_leaves_the_same_events() {
    let lives = PROGRAMS.map(|program| {
        let mut town = Town::found(&["unset"]);
        let member = town.join(program, "consistency_scan");
        eventually(60, "the recruitment", || compares(&town, member));
        let own = town::place(town.members[member].port);
        town.console(&format!("setclass {own} coordinator"));
        eventually(60, "the successor", || compares(&town, 0));
        thread::sleep(Duration::from_secs(5));
        town.keeps("hello", "world");
        last_steps(&town, member).unwrap()
    });
    println!("{:#?}", lives[1]);
    assert_eq!(lives[0], lives[1]);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn the_cluster_survives_the_end_and_the_return_of_its_scan() {
    PROGRAMS.iter().for_each(|program| {
        let (mut town, member) = twofold(*program);
        town.console("consistencyscan on maxRate 1000000 targetInterval 10");
        thread::sleep(Duration::from_secs(3));
        town.stop(member);
        eventually(60, "the successor", || compares(&town, 0));
        town.resume(member);
        eventually(60, "the return", || compares(&town, member));
        town.console("consistencyscan on maxRate 50000000 targetInterval 10");
        let rounds = finished_rounds(&town);
        eventually(120, "another round", || {
            (finished_rounds(&town) > rounds).then_some(())
        });
        println!("{program:?}: from {rounds} to {}", finished_rounds(&town));
    });
}
