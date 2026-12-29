mod bench;
mod town;

use std::collections::BTreeSet;

use bench::{Bench, place, two_workers, visit};
use bytes::Bytes;
use crustacean_core::{tag::Locality, version::Version};
use crustacean_native_network::service::Remote;
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use crustacean_wire::{
    address::RequestStream,
    domain::Flag,
    interface::{
        common::SpanContext,
        master::{
            GetCommitVersionReply, GetCommitVersionRequest, LifetimeToken,
            LiveCommittedVersionReply, LiveCommittedVersionRequest, MasterInterface,
            ReportCommittedVersionRequest, UpdateRecoveryDataRequest,
        },
        proxy::CommitProxyInterface,
        recruitment::RecruitMasterRequest,
    },
    reply::{ReplyPromise, Request},
    uid::Uid,
};
use fastrand::Rng;
use futures::future::{Either, join_all, select};
use town::{Program, Town, eventually};

const SPAN: SpanContext = SpanContext {
    trace: Uid {
        first: 0,
        second: 0,
    },
    span: 0,
    flags: 0,
};
const FAR_LIFE: i64 = 1_000;
const SILENCE: f64 = 1.0;
const LONGEST_STEP: i64 = 5_000_000;
const FIRST: Uid = Uid {
    first: 11,
    second: 12,
};
const SECOND: Uid = Uid {
    first: 21,
    second: 22,
};
const STRANGER: Uid = Uid {
    first: 31,
    second: 32,
};

struct Subject<'a> {
    bench: &'a Bench,
    interface: MasterInterface,
}

fn proxy(id: Uid, model: &RequestStream) -> CommitProxyInterface {
    let mut commit = model.clone();
    commit.endpoint.token = id;
    CommitProxyInterface {
        process_id: None,
        provisional: Flag::Off,
        commit,
    }
}

async fn recruited(bench: &Bench) -> Vec<Subject<'_>> {
    let recruiting = bench.workers.iter().map(async |worker| {
        let remote: Remote<RecruitMasterRequest> =
            Remote::at(&bench.network, place(&worker.sequencer));
        let life = bench.information.master_lifetime.clone();
        let interface = remote.ask(|reply| RecruitMasterRequest {
            lifetime: LifetimeToken {
                count: life.count + FAR_LIFE,
                ..life
            },
            force_recovery: Flag::Off,
            reply,
        });
        Subject {
            bench,
            interface: interface.await.unwrap(),
        }
    });
    join_all(recruiting).await
}

impl Subject<'_> {
    async fn ask<Q: Request>(
        &self,
        stream: RequestStream,
        request: impl FnOnce(ReplyPromise<Q::Reply>) -> Q,
    ) -> Result<Q::Reply, Fault>
    where
        Q::Reply: Clone + 'static,
    {
        let remote: Remote<Q> = Remote::at(&self.bench.network, place(&stream));
        remote.ask(request).await
    }

    async fn begin(&self, first: Version, epoch: Option<i64>) {
        let model = &self.interface.wait_failure;
        let begun = self.ask(self.interface.update_recovery_data(), |reply| {
            UpdateRecoveryDataRequest {
                recovery_transaction_version: first,
                last_epoch_end: Version(first.0 - 500),
                commit_proxies: vec![proxy(FIRST, model), proxy(SECOND, model)],
                resolvers: Vec::new(),
                version_epoch: epoch,
                reply,
                primary_locality: Locality(0),
            }
        });
        begun.await.unwrap();
    }

    async fn assign(&self, proxy: Uid, number: u64, processed: u64) -> GetCommitVersionReply {
        let assigned = self.ask(self.interface.get_commit_version(), |reply| {
            GetCommitVersionRequest {
                request_number: number,
                most_recent_processed_request: processed,
                proxy,
                reply,
                span: SPAN,
            }
        });
        assigned.await.unwrap()
    }

    async fn is_silent(&self, proxy: Uid, number: u64, processed: u64) -> bool {
        let host = self.bench.network.station();
        let late = host.pause(SILENCE, Priority::DEFAULT_DELAY);
        let assigned = Box::pin(self.assign(proxy, number, processed));
        matches!(select(assigned, late).await, Either::Right(_))
    }

    async fn report(&self, report: &Told) {
        let Told {
            version,
            locked,
            metadata_version,
            known,
            previous,
        } = report.clone();
        let reported = self.ask(self.interface.report_live_committed_version(), |reply| {
            ReportCommittedVersionRequest {
                version,
                locked,
                metadata_version,
                minimum_known_committed: known,
                previous_version: previous,
                written_tags: None,
                reply,
            }
        });
        reported.await.unwrap();
    }

    async fn latest(&self) -> LiveCommittedVersionReply {
        let latest = self.ask(self.interface.get_live_committed_version(), |reply| {
            LiveCommittedVersionRequest {
                debug_id: None,
                reply,
                span: SPAN,
                max_version: Version(-1),
            }
        });
        latest.await.unwrap()
    }

    async fn rest(&self, seconds: f64) {
        let host = self.bench.network.station();
        host.pause(seconds, Priority::DEFAULT_DELAY).await.unwrap();
    }
}

#[derive(Clone, Debug)]
struct Told {
    version: Version,
    locked: Flag,
    metadata_version: Option<Bytes>,
    known: Version,
    previous: Option<Version>,
}

fn told(chance: &mut Rng, around: i64) -> Told {
    let version = around + chance.i64(-300..500);
    Told {
        version: Version(version),
        locked: match chance.u32(..4) {
            0 => Flag::On,
            _ => Flag::Off,
        },
        metadata_version: (chance.u32(..3) == 0).then(|| {
            let length = chance.usize(..12);
            Bytes::from(vec![chance.u8(..); length])
        }),
        known: Version(version - chance.i64(0..2_000)),
        previous: (chance.u32(..2) == 0).then(|| Version(around + chance.i64(-300..900))),
    }
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_sequencers_remember_committed_versions_alike() {
    let (town, members) = two_workers(Program::Native);
    let changes = visit(&town, &members, async |bench| {
        let subjects = recruited(&bench).await;
        let first = Version(1_000_000);
        join_all(subjects.iter().map(|subject| subject.begin(first, None))).await;
        let everywhere = async || join_all(subjects.iter().map(Subject::latest)).await;
        let start = everywhere().await;
        assert_eq!(start[0], start[1]);
        assert_eq!(start[0].version, first);
        let mut chance = Rng::with_seed(1);
        let (mut around, mut changes) = (first.0, 0);
        let mut last = start[0].clone();
        for step in 0..3_000 {
            let report = told(&mut chance, around);
            join_all(subjects.iter().map(|subject| subject.report(&report))).await;
            let latest = everywhere().await;
            assert_eq!(latest[0], latest[1], "step {step} after {report:?}");
            changes += usize::from(latest[0] != last);
            last = latest[0].clone();
            around = around.max(report.version.0);
        }
        changes
    });
    println!("3000 reports, {changes} changed the answer");
    assert!(changes > 1_000);
}

fn is_chained(mut assigned: Vec<GetCommitVersionReply>, first: Version) {
    assigned.sort_by_key(|reply| reply.version);
    assert_eq!(assigned[0].version, first);
    assert_eq!(assigned[0].previous_version, Version(first.0 - 500));
    assigned.windows(2).for_each(|pair| {
        assert_eq!(pair[1].previous_version, pair[0].version);
        assert!(pair[1].version > pair[0].version);
        assert!(pair[1].version.0 - pair[0].version.0 <= LONGEST_STEP);
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_sequencers_hand_out_an_unbroken_chain() {
    let (town, members) = two_workers(Program::Native);
    let speeds = visit(&town, &members, async |bench| {
        let subjects = recruited(&bench).await;
        let first = Version(7_000_000);
        let work = subjects.iter().map(async |subject| {
            subject.begin(first, None).await;
            let mut chance = Rng::with_seed(2);
            let mut assigned = Vec::new();
            let host = bench.network.station();
            let began = host.now();
            for round in 0..300 {
                let numbers = round * 10 + 1..round * 10 + 11;
                let mut wanted: Vec<(Uid, u64)> = numbers
                    .flat_map(|number| [(FIRST, number), (SECOND, number)])
                    .collect();
                chance.shuffle(&mut wanted);
                let asked = |wanted: &[(Uid, u64)]| {
                    let asked = wanted
                        .iter()
                        .map(|(proxy, number)| subject.assign(*proxy, *number, round * 10));
                    join_all(asked.collect::<Vec<_>>())
                };
                let replies = asked(&wanted).await;
                let numbers = wanted.iter().map(|(_, number)| *number);
                assert!(numbers.eq(replies.iter().map(|reply| reply.request_number)));
                let again = asked(&wanted[..5]).await;
                assert_eq!(again, replies[..5]);
                assigned.extend(replies);
            }
            let elapsed = host.now() - began;
            let last = assigned.iter().map(|reply| reply.version.0).max().unwrap();
            assert_eq!(assigned.len(), 6_000);
            is_chained(assigned, first);
            assert!(subject.is_silent(FIRST, 5, 3_000).await);
            assert!(subject.is_silent(STRANGER, 1, 0).await);
            (last - first.0) as f64 / elapsed
        });
        join_all(work).await
    });
    println!("versions per second {speeds:?}");
    speeds
        .iter()
        .for_each(|speed| assert!((900_000.0..1_050_000.0).contains(speed), "{speed}"));
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_sequencers_steer_towards_the_reference_alike() {
    let (town, members) = two_workers(Program::Native);
    let steps = visit(&town, &members, async |bench| {
        let subjects = recruited(&bench).await;
        let work = subjects.iter().map(async |subject| {
            let mut steps = Vec::new();
            let mut number = 0;
            for epoch in [None, Some(i64::MIN / 4), Some(i64::MAX / 4)] {
                subject.begin(Version(5_000_000), epoch).await;
                number = 0;
                for _ in 0..2 {
                    number += 1;
                    let reply = subject.assign(FIRST, number, number - 1).await;
                    steps.push(reply.version.0 - reply.previous_version.0);
                    subject.rest(5.3).await;
                }
            }
            assert_eq!(number, 2);
            steps
        });
        join_all(work).await
    });
    println!("steps after rests longer than the longest step: {steps:?}");
    assert_eq!(steps[0], steps[1]);
    let expected = [
        500,
        LONGEST_STEP,
        5_500_000,
        5_500_000,
        4_500_000,
        4_500_000,
    ];
    assert_eq!(steps[0], expected);
}

const LOOSE: [&str; 2] = ["MasterMetrics", "UpdateRecoveryData"];

#[derive(Debug, PartialEq)]
struct Beginning {
    steps: Vec<String>,
    loose: BTreeSet<String>,
}

fn described(event: &town::Event) -> String {
    let names: Vec<&str> = event.keys().map(String::as_str).collect();
    let fixed = ["As", "Transition", "Name"];
    let fixed = fixed.iter().filter_map(|name| event.get(*name));
    let fixed: Vec<&str> = fixed.map(String::as_str).collect();
    format!("{} {fixed:?} {}", event["Type"], names.join(","))
}

fn own_events(town: &Town, member: usize, id: Uid) -> Option<Beginning> {
    let id = id.abbreviated().to_string();
    let events = town.events(member);
    let own = events.iter().filter(|event| {
        let is_refresh = event.get("Transition").is_some_and(|at| at == "Refresh");
        event.get("ID") == Some(&id) && !is_refresh
    });
    let (loose, steps): (Vec<&town::Event>, Vec<&town::Event>) =
        own.partition(|event| LOOSE.contains(&event["Type"].as_str()));
    let loose: BTreeSet<String> = loose.iter().map(|event| described(event)).collect();
    (loose.len() == LOOSE.len()).then(|| Beginning {
        steps: steps.iter().map(|event| described(event)).collect(),
        loose,
    })
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_sequencer_leaves_the_same_events() {
    let (town, members) = two_workers(Program::Native);
    let ids: Vec<Uid> = visit(&town, &members, async |bench| {
        let subjects = recruited(&bench).await;
        subjects[0].rest(1.0).await;
        let first = Version(1_000_000);
        join_all(subjects.iter().map(|subject| subject.begin(first, None))).await;
        let ids = subjects.iter().map(|subject| {
            let stream = subject.interface.get_commit_version();
            stream.endpoint.token
        });
        ids.collect()
    });
    let events: Vec<Beginning> = members
        .iter()
        .zip(ids)
        .map(|(member, id)| eventually(20, "the first metrics", || own_events(&town, *member, id)))
        .collect();
    assert_eq!(events[0], events[1]);
}
