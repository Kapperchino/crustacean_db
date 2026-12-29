mod bench;
mod town;

use std::collections::BTreeMap;

use bench::{Bench, PROXIES, place, two_workers, visit};
use bytes::Bytes;
use crustacean_core::{
    key::KeyRange,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_native_network::service::Remote;
use crustacean_runtime::{host::Host, priority::Priority};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::SpanContext,
        proxy::{CommitTransaction, MutationRecord},
        recruitment::InitializeResolverRequest,
        resolver::{
            ResolutionMetricsRequest, ResolutionSplitRequest, ResolveBatchReply,
            ResolveBatchRequest, ResolverInterface,
        },
        settings::{EncryptionKind, EncryptionMode},
    },
    reply::ReplyPromise,
    uid::Uid,
};
use fastrand::Rng;
use futures::{
    future::{Either, join_all, select},
    try_join,
};
use town::{Program, Town, eventually, eventually_seen};

const FAR_RECOVERY: u64 = 1_000_000;
const PATIENCE: f64 = 30.0;
const CONFLICT: u8 = 0;
const TOO_OLD: u8 = 1;
const COMMITTED: u8 = 3;

trait Resolving {
    async fn recruit(&self, resolvers: i32) -> Vec<ResolverInterface>;
    async fn resolve(
        &self,
        resolver: &ResolverInterface,
        batches: &[Batch],
    ) -> Vec<ResolveBatchReply>;
    async fn resolve_everywhere(
        &self,
        resolvers: &[ResolverInterface],
        batches: &[Batch],
    ) -> Vec<Vec<ResolveBatchReply>>;
}

impl Resolving for Bench {
    async fn recruit(&self, resolvers: i32) -> Vec<ResolverInterface> {
        let requests = self.workers.iter().map(|worker| {
            let remote: Remote<InitializeResolverRequest> =
                Remote::at(&self.network, place(&worker.resolver));
            let information = self.information.clone();
            async move {
                let recruited = remote.ask(|reply| InitializeResolverRequest {
                    master_lifetime: information.master_lifetime,
                    recovery_count: information.recovery_count + FAR_RECOVERY,
                    commit_proxy_count: PROXIES as i32,
                    resolver_count: resolvers,
                    master: Uid::default(),
                    reply,
                    encryption: EncryptionMode {
                        kind: EncryptionKind::Disabled,
                    },
                });
                recruited.await.unwrap()
            }
        });
        join_all(requests.collect::<Vec<_>>()).await
    }

    async fn resolve(
        &self,
        resolver: &ResolverInterface,
        batches: &[Batch],
    ) -> Vec<ResolveBatchReply> {
        let asked = batches.iter().map(|Batch { proxy, request }| {
            let network = &self.proxies[*proxy];
            let remote: Remote<ResolveBatchRequest> = Remote::at(network, place(&resolver.resolve));
            let request = request.clone();
            async move {
                let answered = remote.ask(|reply| ResolveBatchRequest { reply, ..request });
                answered.await.unwrap()
            }
        });
        let asked = join_all(asked.collect::<Vec<_>>());
        let host = self.network.station();
        let late = host.pause(PATIENCE, Priority::DEFAULT_DELAY);
        match select(Box::pin(asked), late).await {
            Either::Left((replies, _)) => replies,
            Either::Right(_) => panic!("every batch gets a reply in time"),
        }
    }

    async fn resolve_everywhere(
        &self,
        resolvers: &[ResolverInterface],
        batches: &[Batch],
    ) -> Vec<Vec<ResolveBatchReply>> {
        let asked = resolvers
            .iter()
            .map(|resolver| self.resolve(resolver, batches));
        join_all(asked).await
    }
}

#[derive(Clone)]
struct Batch {
    proxy: usize,
    request: ResolveBatchRequest,
}

struct Author {
    chance: Rng,
    version: Version,
    received: [Version; PROXIES],
    largest_value: usize,
}

fn key(number: usize) -> Vec<u8> {
    format!("k{number:03}").into_bytes()
}

impl Author {
    fn new(seed: u64) -> Self {
        Self {
            chance: Rng::with_seed(seed),
            version: Version(10_000_000),
            received: [Version(-1); PROXIES],
            largest_value: 40,
        }
    }

    fn odds(&mut self, one_in: u32) -> Flag {
        match self.chance.u32(..one_in) {
            0 => Flag::On,
            _ => Flag::Off,
        }
    }

    fn optional<T>(&mut self, one_in: u32, made: impl FnOnce(&mut Self) -> T) -> Option<T> {
        let chosen = self.odds(one_in) == Flag::On;
        chosen.then(|| made(self))
    }

    fn range(&mut self) -> KeyRange {
        let first = self.chance.usize(..200);
        let (begin, end) = match self.chance.u32(..20) {
            0 => (key(first), key(first)),
            1..=8 => (key(first), [key(first), vec![0]].concat()),
            9..=18 => (key(first), key(first + self.chance.usize(1..6))),
            _ => (key(first), key(first + 100)),
        };
        KeyRange::new(begin.into(), end.into()).unwrap()
    }

    fn ranges(&mut self, most: usize) -> Vec<KeyRange> {
        let count = self.chance.usize(..=most);
        (0..count).map(|_| self.range()).collect()
    }

    fn mutation(&mut self) -> MutationRecord {
        let name = Bytes::from([&b"\xff/"[..], &key(self.chance.usize(..200))].concat());
        let length = self.chance.usize(..=self.largest_value);
        match self.chance.u32(..3) {
            0 => MutationRecord::set(name, vec![b'v'; length].into()),
            1 => MutationRecord::clear(&KeyRange::single(name)),
            _ => {
                let end = [&name[..], &b"zz"[..]].concat().into();
                MutationRecord::clear(&KeyRange::new(name, end).unwrap())
            }
        }
    }

    fn transaction(&mut self) -> CommitTransaction {
        let age = match self.chance.u32(..5) {
            0 => self.chance.i64(3_000_000..7_000_000),
            _ => self.chance.i64(0..900_000),
        };
        let mutations = self.chance.usize(..4);
        CommitTransaction {
            read_conflicts: self.ranges(4),
            write_conflicts: self.ranges(4),
            mutations: (0..mutations).map(|_| self.mutation()).collect(),
            read_snapshot: Version(self.version.0 - age),
            report_conflicting_keys: self.odds(3),
            lock_aware: self.odds(2),
            span: self.optional(3, |_| SpanContext {
                trace: Uid::default(),
                span: 7,
                flags: 1,
            }),
            tenants: self.optional(3, |author| {
                let count = author.chance.usize(..3);
                (0..count).map(|_| author.chance.i64(..1_000)).collect()
            }),
        }
    }

    fn batch(&mut self) -> Batch {
        let count = self.chance.usize(..16);
        let transactions: Vec<CommitTransaction> = (0..count).map(|_| self.transaction()).collect();
        let state = (0..count as i32).filter(|_| self.chance.u32(..6) == 0);
        let state_transactions: Vec<i32> = state.collect();
        let step = match self.chance.u32(..150) {
            0 => 6_000_000,
            _ => self.chance.i64(1..200_000),
        };
        let proxy = self.chance.usize(..PROXIES);
        let previous = self.version;
        self.version = Version(previous.0 + step);
        Batch {
            proxy,
            request: ResolveBatchRequest {
                previous_version: previous,
                version: self.version,
                last_received_version: self.received[proxy],
                transactions,
                state_transactions,
                reply: ReplyPromise::to(Uid::default()),
                debug_id: self.optional(4, |_| Uid {
                    first: 1,
                    second: 2,
                }),
                written_tags: (0..self.chance.u16(..4))
                    .map(|id| Tag {
                        locality: Locality(0),
                        id,
                    })
                    .collect(),
                span: SpanContext {
                    trace: Uid::default(),
                    span: 0,
                    flags: 0,
                },
            },
        }
    }

    fn recovery(&self) -> Batch {
        Batch {
            proxy: 0,
            request: ResolveBatchRequest {
                previous_version: Version(-1),
                version: self.version,
                last_received_version: Version(-1),
                transactions: Vec::new(),
                state_transactions: Vec::new(),
                reply: ReplyPromise::to(Uid::default()),
                debug_id: None,
                written_tags: Vec::new(),
                span: SpanContext {
                    trace: Uid::default(),
                    span: 0,
                    flags: 0,
                },
            },
        }
    }

    fn acknowledge(&mut self, batches: &[Batch]) {
        batches.iter().for_each(|Batch { proxy, request }| {
            let received = &mut self.received[*proxy];
            *received = Version(received.0.max(request.version.0));
        });
    }
}

#[derive(Debug, Default)]
struct Seen {
    batches: usize,
    transactions: usize,
    verdicts: BTreeMap<u8, usize>,
    explained: usize,
    state_transactions: usize,
    repeated: usize,
    reordered: usize,
}

impl Seen {
    fn add(&mut self, replies: &[ResolveBatchReply]) {
        replies.iter().for_each(|reply| {
            self.batches += 1;
            self.transactions += reply.committed.len();
            reply.committed.iter().for_each(|verdict| {
                *self.verdicts.entry(*verdict).or_default() += 1;
            });
            let explained = reply.conflicting_ranges.iter();
            self.explained += explained.filter(|found| !found.ranges.is_empty()).count();
            self.state_transactions += reply.state_mutations.iter().map(Vec::len).sum::<usize>();
        });
    }
}

fn totals(event: &town::Event) -> BTreeMap<String, String> {
    let counted = event.iter().filter(|(name, _)| {
        name.starts_with("Resolve")
            || name.starts_with("Transactions")
            || name.ends_with("Requests")
    });
    let last = |value: &String| value.rsplit(' ').next().unwrap().to_owned();
    counted
        .map(|(name, value)| (name.clone(), last(value)))
        .collect()
}

fn metrics(town: &Town, member: usize, resolver: &ResolverInterface) -> Vec<town::Event> {
    let id = resolver.id.abbreviated().to_string();
    let mut events = town.events_of(member, "ResolverMetrics");
    events.retain(|event| event["ID"] == id);
    events
}

fn sorted(replies: &[ResolveBatchReply]) -> Vec<ResolveBatchReply> {
    let mut replies = replies.to_vec();
    replies.iter_mut().for_each(|reply| {
        let explained = reply.conflicting_ranges.iter_mut();
        explained.for_each(|found| found.ranges.sort_unstable());
    });
    replies
}

fn reordered(left: &[ResolveBatchReply], right: &[ResolveBatchReply]) -> usize {
    let explained = |replies: &[ResolveBatchReply]| {
        let replies = replies.iter();
        let explained = replies.flat_map(|reply| reply.conflicting_ranges.clone());
        explained.collect::<Vec<_>>()
    };
    let pairs = explained(left).into_iter().zip(explained(right));
    pairs.filter(|(left, right)| left != right).count()
}

struct Rehearsal {
    resolvers: Vec<ResolverInterface>,
    seen: Seen,
}

async fn rehearse_with(bench: Bench, seed: u64, rounds: usize, largest_value: usize) -> Rehearsal {
    let resolvers = bench.recruit(1).await;
    let mut author = Author {
        largest_value,
        ..Author::new(seed)
    };
    let first = bench
        .resolve_everywhere(&resolvers, &[author.recovery()])
        .await;
    assert_eq!(first[0], first[1]);
    let mut seen = Seen::default();
    for round in 0..rounds {
        let count = author.chance.usize(1..5);
        let mut batches: Vec<Batch> = (0..count).map(|_| author.batch()).collect();
        let written = batches.clone();
        author.chance.shuffle(&mut batches);
        let replies = bench.resolve_everywhere(&resolvers, &batches).await;
        let agreed = sorted(&replies[0]);
        assert_eq!(agreed, sorted(&replies[1]), "seed {seed} round {round}");
        seen.reordered += reordered(&replies[0], &replies[1]);
        seen.add(&replies[0]);
        if author.odds(5) == Flag::On {
            let again = bench.resolve_everywhere(&resolvers, &batches).await;
            assert_eq!(again[0], replies[0], "seed {seed} round {round} again");
            assert_eq!(again[1], replies[1], "seed {seed} round {round} again");
            seen.repeated += batches.len();
        }
        author.acknowledge(&written);
    }
    Rehearsal { resolvers, seen }
}

fn rehearse(second: Program, seed: u64, rounds: usize, largest_value: usize) -> Seen {
    let (town, members) = two_workers(second);
    let Rehearsal { resolvers, seen } = visit(&town, &members, async move |bench| {
        rehearse_with(bench, seed, rounds, largest_value).await
    });
    let asked = seen.batches + seen.repeated + 1;
    let look = || -> Vec<BTreeMap<String, String>> {
        let pairs = members.iter().zip(&resolvers);
        let latest = pairs.filter_map(|(member, resolver)| metrics(&town, *member, resolver).pop());
        latest.map(|event| totals(&event)).collect()
    };
    let what = format!("the counters of both after {asked} batches");
    let counted = eventually_seen(60, &what, look, |counted| {
        let is_final = counted.len() == 2
            && counted
                .iter()
                .all(|totals| totals["ResolveBatchOut"] == asked.to_string());
        match is_final {
            true => Ok(counted),
            false => Err(counted),
        }
    });
    assert_eq!(counted[0], counted[1]);
    println!("{second:?} seed {seed}: {seen:?} counters {:?}", counted[1]);
    seen
}

fn answer_random_batches(second: Program) {
    let seen: Vec<Seen> = [1, 2, 3].map(|seed| rehearse(second, seed, 600, 40)).into();
    let sum = |part: fn(&Seen) -> usize| seen.iter().map(part).sum::<usize>();
    let of = |verdict: u8| -> usize {
        let counts = seen.iter().filter_map(|seen| seen.verdicts.get(&verdict));
        counts.sum()
    };
    assert!(sum(|seen| seen.transactions) > 10_000);
    [CONFLICT, TOO_OLD, COMMITTED]
        .iter()
        .for_each(|verdict| assert!(of(*verdict) > 500, "{verdict}: {}", of(*verdict)));
    assert!(sum(|seen| seen.explained) > 500);
    assert!(sum(|seen| seen.state_transactions) > 1_000);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_native_resolver_answers_random_batches_like_an_original_one() {
    answer_random_batches(Program::Native);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn two_original_resolvers_answer_random_batches_alike() {
    answer_random_batches(Program::Original);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_resolvers_hold_large_state_alike() {
    [Program::Original, Program::Native]
        .iter()
        .for_each(|second| {
            let seen = rehearse(*second, 4, 150, 90_000);
            assert!(seen.state_transactions > 100);
        });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_resolvers_stay_silent_about_acknowledged_batches() {
    let (town, members) = two_workers(Program::Native);
    let silent = visit(&town, &members, async |bench| {
        let resolvers = bench.recruit(1).await;
        let mut author = Author::new(6);
        let recovery = [author.recovery()];
        bench.resolve_everywhere(&resolvers, &recovery).await;
        let batch = |author: &mut Author| Batch {
            proxy: 0,
            ..author.batch()
        };
        let mut old = batch(&mut author);
        old.request.last_received_version = Version(-1);
        bench.resolve_everywhere(&resolvers, &[old.clone()]).await;
        let mut next = batch(&mut author);
        next.request.last_received_version = old.request.version;
        bench.resolve_everywhere(&resolvers, &[next]).await;
        let asked = resolvers.iter().map(async |resolver| {
            let remote: Remote<ResolveBatchRequest> =
                Remote::at(&bench.proxies[0], place(&resolver.resolve));
            let request = old.request.clone();
            let again = remote.ask(|reply| ResolveBatchRequest { reply, ..request });
            let late = bench.network.station().pause(2.0, Priority::DEFAULT_DELAY);
            matches!(select(Box::pin(again), late).await, Either::Right(_))
        });
        join_all(asked).await
    });
    assert_eq!(silent, [true, true]);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_resolvers_measure_and_split_their_load() {
    const EXPECTED: i64 = 20_000 * 106;
    let (town, members) = two_workers(Program::Native);
    let measured = visit(&town, &members, async |bench| {
        let resolvers = bench.recruit(2).await;
        let mut author = Author::new(5);
        let recovery = author.recovery();
        let previous = author.version;
        let mut batch = author.batch();
        batch.request.previous_version = previous;
        batch.request.version = Version(previous.0 + 100);
        batch.request.state_transactions = Vec::new();
        batch.request.transactions = (0..20_000)
            .map(|number| CommitTransaction {
                read_conflicts: Vec::new(),
                write_conflicts: vec![KeyRange::single(format!("n{number:05}").into())],
                ..author.transaction()
            })
            .collect();
        let measuring = resolvers.iter().map(async |resolver| {
            bench
                .resolve(resolver, std::slice::from_ref(&recovery))
                .await;
            bench.resolve(resolver, std::slice::from_ref(&batch)).await;
            let loads: Remote<ResolutionMetricsRequest> =
                Remote::at(&bench.network, place(&resolver.metrics));
            let splits: Remote<ResolutionSplitRequest> =
                Remote::at(&bench.network, place(&resolver.split));
            let (load, split) = try_join!(
                loads.ask(|reply| ResolutionMetricsRequest { reply }),
                splits.ask(|reply| ResolutionSplitRequest {
                    range: KeyRange::new("n".into(), "o".into()).unwrap(),
                    offset: EXPECTED / 4,
                    front: Flag::On,
                    reply,
                }),
            )
            .unwrap();
            let key = String::from_utf8_lossy(&split.key).into_owned();
            (load.value, split.used, key)
        });
        join_all(measuring).await
    });
    println!("expected {EXPECTED}: {measured:?}");
    measured.iter().for_each(|(load, used, key)| {
        assert!((load - EXPECTED).abs() < EXPECTED / 2, "{load}");
        assert!((used - EXPECTED / 4).abs() < EXPECTED / 5, "{used}");
        assert!(key.as_str() > "n02000" && key.as_str() < "n09000", "{key}");
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_resolver_leaves_the_same_events() {
    let (town, members) = two_workers(Program::Native);
    let resolvers = visit(&town, &members, async |bench| bench.recruit(1).await);
    let kinds: Vec<Vec<String>> = members
        .iter()
        .zip(&resolvers)
        .map(|(member, resolver)| {
            let id = resolver.id.abbreviated().to_string();
            eventually(20, "the first metrics", || {
                let events = town.events(*member);
                let own: Vec<town::Event> = events
                    .into_iter()
                    .filter(|event| event.get("ID") == Some(&id))
                    .collect();
                let is_measured = own.iter().any(|event| event["Type"] == "ResolverMetrics");
                is_measured.then(|| {
                    own.iter()
                        .map(|event| {
                            let names: Vec<&str> = event.keys().map(String::as_str).collect();
                            format!("{} {}", event["Type"], names.join(","))
                        })
                        .take(7)
                        .collect()
                })
            })
        })
        .collect();
    assert_eq!(kinds[0], kinds[1]);
}
