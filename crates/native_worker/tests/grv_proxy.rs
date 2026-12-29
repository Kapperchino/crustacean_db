mod bench;
mod town;

use std::{collections::BTreeSet, thread, time::Duration};

use bench::{Bench, place, two_workers, visit};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_native_network::service::Remote;
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::SpanContext,
        distributor::DistributorMetricsRequest,
        proxy::{
            GetReadVersionReply, GetReadVersionRequest, GlobalConfigReply, GlobalConfigRequest,
            GrvProxyInterface, HealthMetricsRequest, TagCount,
        },
        ratekeeper::HealthMetrics,
        recruitment::InitializeGrvProxyRequest,
    },
    streaming::Streamed,
    uid::Uid,
};
use futures::future::{Either, join_all, select};
use serde_json::Value;
use town::{Program, Town, eventually};

const MIDDLE_PATIENCE: f64 = 60.0;
const PROGRAMS: [Program; 2] = [Program::Original, Program::Native];
const FAR_RECOVERY: u64 = 1_000_000;
const RISKY: u32 = 1;
const KNOWN_COMMITTED: u32 = 4;
const BATCH: u32 = 1 << 24;
const NORMAL: u32 = 8 << 24;
const IMMEDIATE: u32 = 15 << 24;
const SPAN: SpanContext = SpanContext {
    trace: Uid {
        first: 0,
        second: 0,
    },
    span: 0,
    flags: 0,
};

async fn ask(
    bench: &Bench,
    proxy: &GrvProxyInterface,
    flags: u32,
    tag: Option<&'static str>,
) -> Result<GetReadVersionReply, Fault> {
    let remote: Remote<GetReadVersionRequest> =
        Remote::at(&bench.network, place(&proxy.get_read_version));
    let asked = remote.ask(|reply| GetReadVersionRequest {
        transaction_count: 1,
        flags,
        tags: tag
            .iter()
            .map(|tag| TagCount {
                tag: (*tag).into(),
                count: 1,
            })
            .collect(),
        debug_id: None,
        reply,
        span: SPAN,
        max_version: Version(-1),
    });
    asked.await
}

async fn measured_middle(bench: &Bench) -> Option<i64> {
    let distributor = bench.information.distributor.as_ref()?;
    let remote: Remote<DistributorMetricsRequest> =
        Remote::at(&bench.network, place(&distributor.get_metrics));
    let asked = remote.ask(|reply| DistributorMetricsRequest {
        range: KeyRange::until_key(b"\xff"[..].into()),
        limit: 1_000_000,
        reply,
        only_middle: Flag::On,
    });
    asked.await.ok()?.middle_shard_size
}

async fn await_the_middle_shard(bench: &Bench, proxy: &GrvProxyInterface) {
    let host = bench.network.station();
    let deadline = host.now() + MIDDLE_PATIENCE;
    let is_known = async || {
        let told = ask(bench, proxy, NORMAL, None).await.ok();
        let told = told.map(|reply| reply.mid_shard_size);
        told.is_some() && told == measured_middle(bench).await
    };
    while !is_known().await {
        assert!(host.now() < deadline, "the proxy learns the middle shard");
        host.pause(0.5, Priority::DEFAULT_DELAY).await.unwrap();
    }
}

fn sells(town: &Town, member: usize) -> Option<()> {
    let status = town.status();
    let is_recovered = status.pointer("/cluster/recovery_state/name")? == "fully_recovered";
    (is_recovered && town.roles(&status, member).contains("grv_proxy")).then_some(())
}

fn seller(program: Program, knobs: &[&str]) -> (Town, usize) {
    let mut town = Town::found_with(&["unset"], knobs);
    let member = town.join_with(program, "grv_proxy", knobs);
    eventually(60, "the recruitment", || sells(&town, member));
    (town, member)
}

#[derive(Debug, PartialEq)]
struct Form {
    asked: (u32, Option<&'static str>),
    error: Option<ErrorCode>,
    locked: Option<Flag>,
    metadata_version: Option<bytes::Bytes>,
    throttles: Vec<(bytes::Bytes, String)>,
    throttled: [Option<Flag>; 2],
    is_from_the_proxy: bool,
    has_a_vector: bool,
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_listed_proxy_answers_every_kind_of_request_alike() {
    let forms = PROGRAMS.map(|program| {
        let by_clients = ["--knob_global_tag_throttling", "false"];
        let (town, member) = seller(program, &by_clients);
        eventually(30, "the throttle", || {
            let throttled = town.console("throttle on tag hot 5 1h default");
            throttled.contains("has been throttled").then_some(())
        });
        town.keeps("hello", "world");
        thread::sleep(Duration::from_secs(12));
        visit(&town, &[member], async |bench| {
            let proxy = bench.information.client.grv_proxies[0].clone();
            await_the_middle_shard(&bench, &proxy).await;
            let mut forms = Vec::new();
            for tag in [None, Some("hot"), Some("cold")] {
                for flags in [
                    NORMAL,
                    NORMAL | RISKY,
                    NORMAL | KNOWN_COMMITTED,
                    BATCH,
                    IMMEDIATE,
                    0,
                ] {
                    let answer = ask(&bench, &proxy, flags, tag).await;
                    let reply = answer.as_ref().ok();
                    reply.iter().for_each(|reply| {
                        assert!(reply.version.0 > 0);
                        assert!((0..1_000_000).contains(&reply.process_busy_time));
                        let mut throttles = reply.tag_throttles.iter();
                        assert!(throttles.all(|throttle| {
                            (3_000.0..3_601.0).contains(&throttle.limits.expiration)
                        }));
                    });
                    let id = proxy.get_read_version.endpoint.token;
                    let throttles = reply.map(|reply| {
                        let throttles = reply.tag_throttles.iter();
                        throttles
                            .map(|throttle| {
                                let rate = throttle.limits.tps_rate.to_string();
                                (throttle.tag.clone(), rate)
                            })
                            .collect()
                    });
                    forms.push(Form {
                        asked: (flags, tag),
                        error: answer.as_ref().err().map(|fault| fault.code),
                        locked: reply.map(|reply| reply.locked),
                        metadata_version: reply.and_then(|reply| reply.metadata_version.clone()),
                        throttles: throttles.unwrap_or_default(),
                        throttled: [
                            reply.map(|reply| reply.default_throttled),
                            reply.map(|reply| reply.batch_throttled),
                        ],
                        is_from_the_proxy: reply.is_some_and(|reply| reply.proxy == id),
                        has_a_vector: reply
                            .is_some_and(|reply| !reply.version_vector.commits.is_empty()),
                    });
                }
            }
            forms
        })
    });
    let hot = forms[0].iter().filter(|form| !form.throttles.is_empty());
    assert!(hot.count() > 0);
    forms[0]
        .iter()
        .zip(&forms[1])
        .for_each(|(original, native)| assert_eq!(original, native));
}

#[derive(Debug, Default)]
struct Rush {
    served: usize,
    delayed: usize,
    rejected: usize,
}

async fn rush(bench: &Bench, proxy: &GrvProxyInterface, tag: &'static str) -> Rush {
    let asked = (0..300).map(|_| ask(bench, proxy, NORMAL, Some(tag)));
    let answers = join_all(asked).await.into_iter();
    answers.fold(Rush::default(), |rush, answer| match answer {
        Ok(reply) => Rush {
            served: rush.served + 1,
            delayed: rush.delayed + usize::from(reply.tag_throttled_duration > 0.1),
            ..rush
        },
        Err(fault) => {
            assert_eq!(fault.code, ErrorCode::PROXY_TAG_THROTTLED);
            Rush {
                rejected: rush.rejected + 1,
                ..rush
            }
        }
    })
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_quota_for_a_tag_is_enforced_by_the_proxy() {
    let rushes = PROGRAMS.map(|program| {
        let (town, member) = seller(program, &[]);
        let set = town.console("quota set hot total_throughput 20000");
        println!("{set}");
        thread::sleep(Duration::from_secs(5));
        visit(&town, &[member], async move |bench| {
            let proxy = bench.information.client.grv_proxies[0].clone();
            let host = bench.network.station();
            rush(&bench, &proxy, "hot").await;
            host.pause(12.0, Priority::DEFAULT_DELAY).await.unwrap();
            let hot = rush(&bench, &proxy, "hot").await;
            let cold = rush(&bench, &proxy, "cold").await;
            println!("{program:?}: hot {hot:?}, cold {cold:?}");
            [hot, cold]
        })
    });
    rushes.iter().for_each(|[hot, cold]| {
        assert!(hot.rejected > 0 && hot.served > 0, "{hot:?}");
        assert_eq!((cold.served, cold.delayed, cold.rejected), (300, 0, 0));
    });
    let [original, native] = rushes.map(|[hot, _]| hot.rejected as i64);
    assert!((original - native).abs() < 60, "{original} {native}");
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_proxies_know_the_settings_and_the_health() {
    let (town, members) = two_workers(Program::Native);
    let set = town.console("profile client set 0.25 1MB");
    println!("{set}");
    thread::sleep(Duration::from_secs(3));
    visit(&town, &members, async |bench| {
        let recruiting = bench.workers.iter().map(async |worker| {
            let remote: Remote<InitializeGrvProxyRequest> =
                Remote::at(&bench.network, place(&worker.grv_proxy));
            let information = &bench.information;
            let recruited = remote.ask(|reply| InitializeGrvProxyRequest {
                master: information.master.clone(),
                master_lifetime: information.master_lifetime.clone(),
                recovery_count: information.recovery_count + FAR_RECOVERY,
                reply,
            });
            recruited.await.unwrap()
        });
        let proxies = join_all(recruiting).await;
        let host = bench.network.station();
        host.pause(8.0, Priority::DEFAULT_DELAY).await.unwrap();
        let settings = async |known: i64| {
            let asked = proxies.iter().map(async |proxy| {
                let remote: Remote<GlobalConfigRequest> =
                    Remote::at(&bench.network, place(&proxy.refresh_global_config()));
                let asked = remote.ask(|reply| GlobalConfigRequest {
                    last_known: Version(known),
                    reply,
                });
                asked.await.map_err(|fault| fault.code)
            });
            let answers: Vec<Result<GlobalConfigReply, ErrorCode>> = join_all(asked).await;
            answers
        };
        let current = settings(0).await;
        assert_eq!(current[0], current[1]);
        let reply = current[0].as_ref().unwrap();
        println!(
            "{} settings at {:?}",
            reply.entries.rows.len(),
            reply.version
        );
        assert!(reply.version.0 > 0 && !reply.entries.rows.is_empty());
        let future = settings(i64::MAX).await;
        assert_eq!(future[0], future[1]);
        assert_eq!(future[0], Err(ErrorCode::FUTURE_VERSION));
        for detailed in [Flag::Off, Flag::On] {
            let asked = proxies.iter().map(async |proxy| {
                let remote: Remote<HealthMetricsRequest> =
                    Remote::at(&bench.network, place(&proxy.get_health_metrics()));
                let asked = remote.ask(|reply| HealthMetricsRequest { reply, detailed });
                asked.await.unwrap().serialized
            });
            let told = join_all(asked).await;
            assert_eq!(told[0][..8], told[1][..8]);
            let health = told
                .iter()
                .map(|told| HealthMetrics::parse(told.slice(8..)).unwrap());
            let health: Vec<HealthMetrics> = health.collect();
            println!("{health:?}");
            assert_eq!(health[0].batch_limited, health[1].batch_limited);
            assert!(health.iter().all(|health| health.tps_limit > 0.0));
            let known = |health: &HealthMetrics| {
                let servers = health.storage.iter().map(|server| server.server);
                let servers: BTreeSet<String> = servers.map(|id| id.to_string()).collect();
                (servers, health.log_queues.len())
            };
            assert_eq!(known(&health[0]), known(&health[1]));
        }
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_proxy_that_slept_through_a_recovery_sells_no_old_version() {
    PROGRAMS.iter().for_each(|program| {
        let (town, member) = seller(*program, &[]);
        let before = visit(&town, &[member], async |bench| {
            let proxy = bench.information.client.grv_proxies[0].clone();
            let reply = ask(&bench, &proxy, NORMAL, None).await.unwrap();
            (proxy, reply.version)
        });
        let (proxy, old) = before;
        town.signal(member, "-STOP");
        eventually(60, "a cluster without the sleeper", || {
            let status = town.status();
            let name = status.pointer("/cluster/recovery_state/name")?;
            let roles = town.roles(&status, 0);
            (name == "fully_recovered" && roles.contains("grv_proxy")).then_some(())
        });
        town.keeps("while", "asleep");
        let network_town = &town;
        let answer = visit(network_town, &[0], {
            let process = network_town.process_id(member).to_string();
            async move |bench| {
                let current = bench.information.client.grv_proxies[0].clone();
                let latest = ask(&bench, &current, NORMAL, None).await.unwrap().version;
                let host = bench.network.station().clone();
                let asked = [NORMAL, NORMAL | RISKY, IMMEDIATE]
                    .map(|flags| Box::pin(ask(&bench, &proxy, flags, None)));
                let wake = async {
                    host.pause(1.0, Priority::DEFAULT_DELAY).await.unwrap();
                    let woken = std::process::Command::new("kill")
                        .args(["-CONT", &process])
                        .status();
                    assert!(woken.unwrap().success());
                };
                let answers = asked.map(async |asked| {
                    let late = host.pause(6.0, Priority::DEFAULT_DELAY);
                    match select(asked, late).await {
                        Either::Left((answer, _)) => Some(answer.map_err(|fault| fault.code)),
                        Either::Right(_) => None,
                    }
                });
                let (answers, ()) = futures::join!(join_all(answers), wake);
                (latest, answers)
            }
        });
        let (latest, answers) = answer;
        println!(
            "{program:?}: slept at {old:?}, the cluster is at {latest:?}, answers {answers:?}"
        );
        assert!(latest > old);
        answers
            .iter()
            .flatten()
            .flatten()
            .for_each(|reply| assert!(reply.version >= latest, "{reply:?}"));
        eventually(60, "the sleeper's return", || sells(&town, member));
        let starts = town.events_of(member, "ProgramStart");
        let kinds: Vec<String> = town
            .events(member)
            .iter()
            .filter(|event| event["Severity"] != "10")
            .map(|event| format!("{} {:?}", event["Type"], event.get("Error")))
            .collect();
        println!("{program:?}: {} starts, warnings {kinds:?}", starts.len());
        assert_eq!(starts.len(), 1);
        town.keeps("after", "sleep");
    });
}

fn described(value: &Value, prefix: &str) -> BTreeSet<String> {
    match value {
        Value::Object(fields) => fields
            .iter()
            .flat_map(|(name, value)| described(value, &format!("{prefix}/{name}")))
            .collect(),
        _ => BTreeSet::from([prefix.to_owned()]),
    }
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn status_shows_the_latencies_and_the_load_of_a_proxy() {
    let shown = PROGRAMS.map(|program| {
        let (town, member) = seller(program, &[]);
        town.console("writemode on; set \\xff\\x02/latencyBandConfig \"{\\\"get_read_version\\\":{\\\"bands\\\":[0.01,0.1]}}\"");
        let role = eventually(100, "the latencies", || {
            town.console("get hello; get hello; get hello");
            let status = town.status();
            let listed = town.listed(&status, member)?;
            let mut roles = listed["roles"].as_array()?.iter();
            let role = roles.find(|role| role["role"] == "grv_proxy")?.clone();
            let default = role.pointer("/grv_latency_statistics/default/count")?;
            (default.as_f64()? > 0.0).then(|| {
                let started = status.pointer("/cluster/workload/transactions/started/counter");
                let started = started.and_then(Value::as_f64).unwrap();
                assert!(started > 0.0);
                role
            })
        });
        println!("{program:?}: {role}");
        described(&role, "")
    });
    assert_eq!(shown[0], shown[1]);
}
