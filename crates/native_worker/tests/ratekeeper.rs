mod bench;
mod town;

use std::{cell::Cell, collections::BTreeSet, thread, time::Duration};

use bench::{Bench, Quiet, place, visit};
use bytes::Bytes;
use crustacean_backup::database::{Transaction, transact};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_native_database::{database::NativeDatabase, transaction::NativeTransaction};
use crustacean_native_network::{rules::USUAL, service::Remote, station::Native};
use crustacean_reactor::reactor::{Pace, Reactor};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use crustacean_transport::station::Role;
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::{SpanContext, TenantInfo},
        proxy::{
            CommitCostEstimate, CommitTransaction, CommitTransactionRequest, GetReadVersionReply,
            GetReadVersionRequest, GrvProxyInterface, MutationRecord, TagCount,
        },
    },
    uid::Uid,
};
use futures::future::join_all;
use serde_json::Value;
use town::{Program, Town, eventually};

const PROGRAMS: [Program; 2] = [Program::Original, Program::Native];
const NORMAL: u32 = 8 << 24;
const CLIENTS: usize = 16;
const SPAN: SpanContext = SpanContext {
    trace: Uid {
        first: 0,
        second: 0,
    },
    span: 0,
    flags: 0,
};

fn keeps_rates(town: &Town, member: usize) -> Option<()> {
    let status = town.status();
    let is_recovered = status.pointer("/cluster/recovery_state/name")? == "fully_recovered";
    let known = status.pointer("/cluster/qos/performance_limited_by/name");
    let is_known = known.is_some();
    (is_recovered && is_known && town.roles(&status, member).contains("ratekeeper")).then_some(())
}

fn keeper(program: Program, knobs: &[&str]) -> (Town, usize) {
    let mut town = Town::found_with(&["unset"], knobs);
    let member = town.join_with(program, "ratekeeper", knobs);
    eventually(60, "the recruitment", || keeps_rates(&town, member));
    (town, member)
}

fn shape(value: &Value, prefix: &str) -> BTreeSet<String> {
    match value {
        Value::Object(fields) => fields
            .iter()
            .flat_map(|(name, value)| shape(value, &format!("{prefix}/{name}")))
            .collect(),
        _ => BTreeSet::from([prefix.to_owned()]),
    }
}

fn number(event: &town::Event, name: &str) -> f64 {
    event[name].parse().unwrap()
}

fn with_database<T: 'static>(
    town: &Town,
    work: impl AsyncFnOnce(NativeDatabase) -> T + 'static,
) -> T {
    let reactor = Reactor::new(Pace::default(), Quiet).unwrap();
    let nowhere = crustacean_core::address::Contact {
        primary: "127.0.0.1:1".parse().unwrap(),
        secondary: None,
    };
    let network = Native::open(reactor.clone(), Role::Client, nowhere, USUAL);
    let database = NativeDatabase::open(&network, town.folder.join("fdb.cluster")).unwrap();
    let visited = database.clone();
    let outcome = reactor.block_on(async move { Ok(work(visited).await) });
    database.close();
    network.station().close();
    outcome.unwrap().unwrap()
}

async fn flood(database: NativeDatabase, before: f64, measured: f64) -> f64 {
    let written = Cell::new(0.0);
    let host = database.host().clone();
    let begin = host.now() + before;
    let end = begin + measured;
    let value = vec![b'x'; 10_000];
    let clients = (0..CLIENTS).map(async |client| {
        let mut round = 0;
        while host.now() < end {
            round += 1;
            let name = format!("flood/{client:02}/{:03}", round % 50);
            let done = transact(&database, async |transaction: &NativeTransaction| {
                transaction.set(name.as_bytes(), &value)
            });
            done.await.unwrap();
            if host.now() > begin {
                written.set(written.get() + value.len() as f64);
            }
        }
    });
    join_all(clients).await;
    written.get() / measured
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn status_describes_the_limits_alike() {
    let described = PROGRAMS.map(|program| {
        let (town, member) = keeper(program, &[]);
        thread::sleep(Duration::from_secs(6));
        let status = town.status();
        let qos = status.pointer("/cluster/qos").unwrap().clone();
        println!("{program:?}: {qos}");
        let limited = qos.pointer("/performance_limited_by/name").unwrap().clone();
        let forms: BTreeSet<Vec<String>> = ["RkUpdate", "RkUpdateBatch"]
            .iter()
            .flat_map(|kind| town.events_of(member, kind))
            .map(|event| event.keys().cloned().collect())
            .collect();
        (shape(&qos, ""), limited, forms)
    });
    assert_eq!(described[0], described[1]);
    assert_eq!(described[0].1, "workload");
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_full_disk_stops_transactions_alike() {
    let told = PROGRAMS.map(|program| {
        let mut town = Town::found(&["unset"]);
        let full = ["--knob_min_available_space_ratio", "0.9999"];
        let member = town.join_with(program, "ratekeeper", &full);
        let limits = eventually(60, "the limit", || {
            let status = town.status();
            let is_there = town.roles(&status, member).contains("ratekeeper");
            let update = town.events_of(member, "RkUpdate").pop()?;
            (is_there && number(&update, "TPSLimit") == 0.0).then_some(update)
        });
        println!("{program:?}: reason {}", limits["Reason"]);
        (limits["Reason"].clone(), limits["StorageServers"].clone())
    });
    assert_eq!(told[0], told[1]);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_long_queue_slows_writers_down_alike() {
    let small = [
        "--knob_target_bytes_per_storage_server",
        "6000000",
        "--knob_spring_bytes_storage_server",
        "3000000",
        "--knob_target_bytes_per_storage_server_batch",
        "4000000",
        "--knob_spring_bytes_storage_server_batch",
        "2000000",
    ];
    let speeds = PROGRAMS.map(|program| {
        let (town, member) = keeper(program, &small);
        let speed = with_database(&town, async |database| flood(database, 40.0, 12.0).await);
        let updates = town.events_of(member, "RkUpdate");
        let limiting: Vec<&town::Event> = updates
            .iter()
            .filter(|event| event["Reason"] != "0")
            .collect();
        let queues = updates.iter().map(|event| number(event, "WorstStorageServerQueue"));
        let longest = queues.fold(0.0, f64::max);
        let reasons: BTreeSet<&String> = limiting.iter().map(|event| &event["Reason"]).collect();
        println!(
            "{program:?}: {speed} bytes per second, {} of {} updates limiting, reasons {reasons:?}, longest queue {longest}",
            limiting.len(),
            updates.len()
        );
        assert!(!limiting.is_empty());
        speed
    });
    let free = {
        let (town, _) = keeper(Program::Original, &[]);
        with_database(&town, async |database| flood(database, 40.0, 12.0).await)
    };
    println!("without a limit {free} bytes per second");
    let [original, native] = speeds;
    assert!(original < free / 20.0 && native < free / 20.0);
}

async fn ask(
    bench: &Bench,
    proxy: &GrvProxyInterface,
    tag: &'static str,
) -> Result<GetReadVersionReply, Fault> {
    let remote: Remote<GetReadVersionRequest> =
        Remote::at(&bench.network, place(&proxy.get_read_version));
    let asked = remote.ask(|reply| GetReadVersionRequest {
        transaction_count: 1,
        flags: NORMAL,
        tags: vec![TagCount {
            tag: tag.into(),
            count: 1,
        }],
        debug_id: None,
        reply,
        span: SPAN,
        max_version: Version(-1),
    });
    asked.await
}

async fn rejected(bench: &Bench, tag: &'static str) -> usize {
    let proxy = bench.information.client.grv_proxies[0].clone();
    let answers = join_all((0..300).map(|_| ask(bench, &proxy, tag))).await;
    let faults = answers.into_iter().filter_map(Result::err);
    faults
        .inspect(|fault| assert_eq!(fault.code, ErrorCode::PROXY_TAG_THROTTLED))
        .count()
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_quota_reaches_the_proxies_alike() {
    let rejections = PROGRAMS.map(|program| {
        let (town, member) = keeper(program, &[]);
        town.console("quota set hot total_throughput 20000");
        thread::sleep(Duration::from_secs(5));
        visit(&town, &[member], async move |bench| {
            rejected(&bench, "hot").await;
            let host = bench.network.station();
            host.pause(12.0, Priority::DEFAULT_DELAY).await.unwrap();
            let rejections = [
                rejected(&bench, "hot").await,
                rejected(&bench, "cold").await,
            ];
            println!("{program:?}: rejected {rejections:?} of 300 hot and 300 cold ones");
            rejections
        })
    });
    let [original, native] = rejections;
    assert!(original[0] > 100 && native[0] > 100);
    assert!(original[0].abs_diff(native[0]) < 60);
    assert_eq!([original[1], native[1]], [0, 0]);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_manual_throttle_reaches_the_clients_alike() {
    let throttles = PROGRAMS.map(|program| {
        let by_clients = ["--knob_global_tag_throttling", "false"];
        let (town, member) = keeper(program, &by_clients);
        eventually(30, "the throttle", || {
            let throttled = town.console("throttle on tag hot 5 1h default");
            throttled.contains("has been throttled").then_some(())
        });
        thread::sleep(Duration::from_secs(8));
        let list = town.console("throttle list");
        let told = visit(&town, &[member], async |bench| {
            let proxy = bench.information.client.grv_proxies[0].clone();
            let reply = ask(&bench, &proxy, "hot").await.unwrap();
            let throttle = reply.tag_throttles.first().cloned().unwrap();
            assert!((3_000.0..3_601.0).contains(&throttle.limits.expiration));
            (throttle.tag, throttle.limits.tps_rate.to_string())
        });
        town.console("throttle off tag hot");
        let after = eventually(30, "the end of the throttle", || {
            let throttles = visit(&town, &[member], async |bench| {
                let proxy = bench.information.client.grv_proxies[0].clone();
                ask(&bench, &proxy, "hot").await.unwrap().tag_throttles
            });
            throttles.is_empty().then_some(true)
        });
        println!("{program:?}: {told:?} {list}");
        (told, after)
    });
    assert_eq!(throttles[0], throttles[1]);
}

async fn commit_tagged(bench: &Bench, round: usize, tag: &'static str) {
    let proxies = &bench.information.client;
    let version = ask(bench, &proxies.grv_proxies[0], tag).await.unwrap();
    let remote: Remote<CommitTransactionRequest> =
        Remote::at(&bench.network, place(&proxies.commit_proxies[0].commit));
    let key = Bytes::from(format!("tagged/{:03}", round % 50));
    let value = Bytes::from(vec![b'x'; 40_000]);
    let length = [tag.len() as u8];
    let committed = remote.ask(|reply| CommitTransactionRequest {
        transaction: CommitTransaction {
            read_conflicts: Vec::new(),
            write_conflicts: vec![KeyRange::single(key.clone())],
            mutations: vec![MutationRecord::set(key, value)],
            read_snapshot: version.version,
            report_conflicting_keys: Flag::Off,
            lock_aware: Flag::Off,
            span: None,
            tenants: None,
        },
        reply,
        flags: 0,
        debug_id: None,
        cost: Some(CommitCostEstimate {
            operations: 1,
            write_costs: 40_000,
            clear_costs: Vec::new(),
            expensive_estimates: 0,
        }),
        tags: Some([&length[..], tag.as_bytes()].concat().into()),
        span: SPAN,
        tenant: TenantInfo {
            id: -1,
            token: None,
        },
        idempotency_id: Bytes::new(),
    });
    committed.await.unwrap();
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn the_costs_of_writes_reach_the_storage_servers_alike() {
    let costs = PROGRAMS.map(|program| {
        let (town, member) = keeper(program, &[]);
        visit(&town, &[member], async |bench| {
            let host = bench.network.station();
            let end = host.now() + 25.0;
            let clients = (0..4).map(async |client| {
                let mut round = client;
                while host.now() < end {
                    commit_tagged(&bench, round, "busy").await;
                    host.pause(0.02, Priority::DEFAULT_DELAY).await.unwrap();
                    round += 4;
                }
            });
            join_all(clients).await;
        });
        let charged = eventually(20, "the costs", || {
            let mut events = town.events_of(0, "BusiestWriteTag");
            events.retain(|event| event.get("Tag").is_some_and(|tag| tag == "busy"));
            events.pop()
        });
        println!("{program:?}: {charged:?}");
        number(&charged, "TagCost")
    });
    let [original, native] = costs;
    assert!(original > 0.0 && native > 0.0);
    assert!((original / native).ln().abs() < 0.7, "{original} {native}");
}

fn own_steps(town: &Town, member: usize) -> Option<Vec<String>> {
    let events = town.events(member);
    let begun = events.iter().find(|event| {
        event["Type"] == "Role" && event.get("As").is_some_and(|role| role == "Ratekeeper")
    })?;
    let own = events.iter().filter(|event| event["ID"] == begun["ID"]);
    let own: Vec<&town::Event> = own.collect();
    let is_over = |event: &&&town::Event| event.get("Transition").is_some_and(|at| at == "End");
    own.iter().find(is_over)?;
    let fixed = [
        "Role",
        "DumpToken",
        "RatekeeperStarting",
        "RatekeeperHalted",
        "RatekeeperDied",
        "Ratekeeper_InitRequest",
    ];
    let steps = own.iter().filter(|event| {
        let is_refresh = event.get("Transition").is_some_and(|at| at == "Refresh");
        fixed.contains(&event["Type"].as_str()) && !is_refresh
    });
    let steps = steps.map(|event| {
        let names: Vec<&str> = event.keys().map(String::as_str).collect();
        let fixed = ["Transition", "Name", "Error", "Reason"];
        let fixed = fixed.iter().filter_map(|name| event.get(*name));
        let fixed: Vec<&str> = fixed.map(String::as_str).collect();
        format!("{} {fixed:?} {}", event["Type"], names.join(","))
    });
    Some(steps.collect())
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_ratekeeper_can_be_sent_away_alike() {
    let lives = PROGRAMS.map(|program| {
        let (town, member) = keeper(program, &[]);
        let own = town::place(town.members[member].port);
        town.console(&format!("setclass {own} coordinator"));
        let steps = eventually(60, "its end", || own_steps(&town, member));
        eventually(60, "the successor", || keeps_rates(&town, 0));
        town.keeps("hello", "world");
        steps
    });
    println!("{:#?}", lives[1]);
    assert_eq!(lives[0], lives[1]);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn the_cluster_survives_the_end_and_the_return_of_its_ratekeeper() {
    PROGRAMS.iter().for_each(|program| {
        let (mut town, member) = keeper(*program, &[]);
        town.stop(member);
        eventually(60, "the successor", || keeps_rates(&town, 0));
        town.keeps("while", "away");
        town.resume(member);
        eventually(60, "the return", || keeps_rates(&town, member));
        let written = with_database(&town, async |database| {
            let speed = flood(database.clone(), 0.0, 5.0).await;
            let read = transact(&database, async |transaction: &NativeTransaction| {
                transaction.get(b"flood/00/001").await
            });
            assert!(read.await.unwrap().is_some());
            speed
        });
        println!("{program:?}: {written} bytes per second after the return");
        assert!(written > 50_000.0);
    });
}
