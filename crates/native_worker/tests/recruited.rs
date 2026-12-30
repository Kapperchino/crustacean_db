mod town;

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    rc::Rc,
};

use crustacean_backup::database::{
    Dialect, Isolation, Privilege, Selection, Transaction, transact,
};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_knobs::book::Knobs;
use crustacean_native_database::{database::NativeDatabase, transaction::NativeTransaction};
use crustacean_native_network::station::Native;
use crustacean_reactor::{
    journal::Journal,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};
use crustacean_tls::settings::Settings;
use crustacean_transport::station::Role;
use fastrand::Rng;
use futures::future::{join, join_all};
use town::{Program, Town, eventually};

const PROGRAMS: [Program; 2] = [Program::Original, Program::Native];
const KEYS: usize = 60;
const NODES: usize = 40;
const CLIENTS: usize = 16;
const FRESH: i64 = 3_000_000;
const MANY_STALE: usize = 50;
const STALE: i64 = 7_000_000;
const RECENT: usize = 40;

struct Quiet;

impl Journal for Quiet {
    fn notices(&self, _severity: Severity) -> bool {
        false
    }

    fn write(&self, _time: f64, _event: Event) {}

    fn flush(&self, _time: f64) {}
}

fn visit<T: 'static>(town: &Town, work: impl AsyncFnOnce(NativeDatabase) -> T + 'static) -> T {
    visit_with(town.folder.join("fdb.cluster"), work)
}

fn visit_with<T: 'static>(
    cluster_file: PathBuf,
    work: impl AsyncFnOnce(NativeDatabase) -> T + 'static,
) -> T {
    let reactor = Reactor::new(Pace::default(), Quiet).unwrap();
    let nowhere = crustacean_core::address::Contact {
        primary: "127.0.0.1:1".parse().unwrap(),
        secondary: None,
    };
    let network = Native::open(
        reactor.clone(),
        Role::Client,
        nowhere,
        &Knobs::default(),
        Settings::default(),
    );
    let database = NativeDatabase::open(&network, cluster_file).unwrap();
    let visited = database.clone();
    let outcome = reactor.block_on(async move { Ok(work(visited).await) });
    database.close();
    network.station().close();
    outcome.unwrap().unwrap()
}

fn key(number: usize) -> Vec<u8> {
    format!("script/{number:03}").into_bytes()
}

fn node(number: usize) -> Vec<u8> {
    format!("ring/{number:03}").into_bytes()
}

fn overlap(left: &KeyRange, right: &KeyRange) -> bool {
    left.begin() < right.end() && right.begin() < left.end()
}

#[derive(Clone)]
struct Written {
    ranges: Vec<KeyRange>,
    version: Version,
    step: usize,
}

impl Written {
    fn touches(&self, reads: &[KeyRange]) -> bool {
        let mut pairs = self
            .ranges
            .iter()
            .flat_map(|write| reads.iter().map(move |read| (write, read)));
        pairs.any(|(write, read)| overlap(write, read))
    }
}

#[derive(Clone, Copy)]
struct Snapshot {
    version: Version,
    step: usize,
}

#[derive(Clone, Copy, Debug, Default)]
struct Score {
    committed: usize,
    conflicted: usize,
    too_old: usize,
    phantom: usize,
}

struct Script {
    chance: Rng,
    first: Snapshot,
    recent: Vec<Snapshot>,
    committed: Vec<Written>,
    aborted: Vec<Written>,
    score: Score,
}

impl Script {
    fn range(&mut self) -> KeyRange {
        let first = self.chance.usize(..KEYS);
        let length = self.chance.usize(1..5);
        KeyRange::new(key(first).into(), key(first + length).into()).unwrap()
    }

    fn ranges(&mut self, least: usize) -> Vec<KeyRange> {
        let count = self.chance.usize(least..4);
        (0..count).map(|_| self.range()).collect()
    }

    fn snapshot(&mut self) -> Snapshot {
        let latest = self.recent.last().unwrap().version.0;
        let usable = self.recent.iter();
        let usable = usable.filter(|snapshot| latest - snapshot.version.0 < FRESH);
        let usable: Vec<Snapshot> = usable.copied().collect();
        let is_stale = latest - self.first.version.0 > STALE;
        match is_stale && self.chance.u32(..15) == 0 {
            true => self.first,
            false => self.chance.choice(usable).unwrap(),
        }
    }

    async fn step(&mut self, database: &NativeDatabase, step: usize) {
        let snapshot = self.snapshot();
        let (reads, writes) = (self.ranges(0), self.ranges(1));
        let transaction = NativeTransaction::begin(database, Dialect::Native);
        let is_state = self.chance.u32(..12) == 0;
        if is_state {
            transaction.claim(Privilege::SystemKeys).unwrap();
        }
        transaction.attempt().start_at(snapshot.version);
        reads
            .iter()
            .for_each(|range| transaction.guard_reads(range).unwrap());
        writes
            .iter()
            .for_each(|range| transaction.guard_writes(range).unwrap());
        let value = step.to_string();
        match is_state {
            true => transaction.set(b"\xff/script/state", value.as_bytes()),
            false => transaction.set(b"script/value", value.as_bytes()),
        }
        .unwrap();
        let outcome = transaction.commit().await.map_err(|fault| fault.code);
        let latest = self.recent.last().unwrap().version;
        let is_too_old = latest.0 - snapshot.version.0 > STALE;
        let is_conflicting = self
            .committed
            .iter()
            .any(|written| written.version > snapshot.version && written.touches(&reads));
        let may_be_phantom = self
            .aborted
            .iter()
            .any(|written| written.step >= snapshot.step && written.touches(&reads));
        let own = Written {
            ranges: writes,
            version: transaction.committed_version(),
            step,
        };
        match (outcome, is_too_old, is_conflicting) {
            (Err(ErrorCode::TRANSACTION_TOO_OLD), true, _) => {
                self.score.too_old += 1;
                self.aborted.push(own);
            }
            (Err(ErrorCode::NOT_COMMITTED), false, true) => {
                self.score.conflicted += 1;
                self.aborted.push(own);
            }
            (Err(ErrorCode::NOT_COMMITTED), false, false) if may_be_phantom => {
                self.score.phantom += 1;
                self.aborted.push(own);
            }
            (Ok(()), false, false) => {
                self.score.committed += 1;
                self.recent.push(Snapshot {
                    version: own.version,
                    step: step + 1,
                });
                self.committed.push(own);
            }
            (outcome, ..) => panic!(
                "step {step}: {outcome:?}, too old {is_too_old}, conflicting {is_conflicting}"
            ),
        }
        let surplus = self.recent.len().saturating_sub(RECENT);
        self.recent.drain(..surplus);
    }

    async fn play(database: NativeDatabase, seed: u64, steps: usize) -> Score {
        let transaction = NativeTransaction::begin(&database, Dialect::Native);
        let first = Snapshot {
            version: transaction.read_version().await.unwrap(),
            step: 0,
        };
        let mut script = Self {
            chance: Rng::with_seed(seed),
            first,
            recent: vec![first],
            committed: Vec::new(),
            aborted: Vec::new(),
            score: Score::default(),
        };
        let mut step = 0;
        while step < steps || script.score.too_old < MANY_STALE {
            script.step(&database, step).await;
            step += 1;
        }
        script.score
    }
}

async fn neighbour(transaction: &NativeTransaction, of: usize) -> Result<usize, Fault> {
    let next = transaction.get(&node(of)).await?;
    let next = next.ok_or(Fault::INTERNAL)?;
    String::from_utf8_lossy(&next)
        .parse()
        .map_err(|_| Fault::INTERNAL)
}

async fn found_ring(database: &NativeDatabase) {
    let written = transact(database, async |transaction| {
        (0..NODES).try_for_each(|number| {
            let next = (number + 1) % NODES;
            transaction.set(&node(number), next.to_string().as_bytes())
        })
    });
    written.await.unwrap();
}

async fn swap(database: &NativeDatabase, first: usize, tries: &Cell<usize>) -> Result<(), Fault> {
    transact(database, async |transaction| {
        tries.set(tries.get() + 1);
        let second = neighbour(transaction, first).await?;
        let third = neighbour(transaction, second).await?;
        let fourth = neighbour(transaction, third).await?;
        transaction.set(&node(first), third.to_string().as_bytes())?;
        transaction.set(&node(third), second.to_string().as_bytes())?;
        transaction.set(&node(second), fourth.to_string().as_bytes())
    })
    .await
}

async fn ring_length(database: &NativeDatabase) -> usize {
    let walked = transact(database, async |transaction| {
        let mut visited = BTreeSet::new();
        let mut at = 0;
        while visited.insert(at) {
            at = neighbour(transaction, at).await?;
        }
        Ok((visited.len(), at))
    });
    let (length, end) = walked.await.unwrap();
    assert_eq!(end, 0, "the ring closes");
    length
}

#[derive(Debug)]
struct Turmoil {
    swaps: usize,
    tries: usize,
}

async fn churn(database: &NativeDatabase, seconds: f64, seed: u64) -> Turmoil {
    let (swaps, tries) = (Cell::new(0), Cell::new(0));
    let end = database.host().now() + seconds;
    let clients = (0..CLIENTS).map(async |client| {
        let mut chance = Rng::with_seed(seed + client as u64);
        while database.host().now() < end {
            swap(database, chance.usize(..NODES), &tries).await.unwrap();
            swaps.set(swaps.get() + 1);
        }
    });
    join_all(clients).await;
    Turmoil {
        swaps: swaps.get(),
        tries: tries.get(),
    }
}

#[derive(Clone, Copy)]
struct Part {
    company: &'static [&'static str],
    class: &'static str,
    role: &'static str,
    called: &'static str,
    metrics: &'static str,
}

const RESOLVER: Part = Part {
    company: &["unset"],
    class: "resolution",
    role: "resolver",
    called: "Resolver",
    metrics: "ResolverMetrics",
};
const SEQUENCER: Part = Part {
    company: &["unset", "data_distributor"],
    class: "master",
    role: "master",
    called: "MasterServer",
    metrics: "MasterMetrics",
};

const READ_VERSIONS: Part = Part {
    company: &["unset"],
    class: "grv_proxy",
    role: "grv_proxy",
    called: "GrvProxyServer",
    metrics: "GrvProxyMetrics",
};

const COMMITS: Part = Part {
    company: &["unset"],
    class: "commit_proxy",
    role: "commit_proxy",
    called: "CommitProxyServer",
    metrics: "ProxyMetrics",
};

fn plays(town: &Town, member: usize, part: Part) -> Option<()> {
    let status = town.status();
    let is_recovered = status.pointer("/cluster/recovery_state/name")? == "fully_recovered";
    (is_recovered && town.roles(&status, member).contains(part.role)).then_some(())
}

fn total(event: &town::Event, counter: &str) -> i64 {
    event[counter].rsplit(' ').next().unwrap().parse().unwrap()
}

fn sum(town: &Town, member: usize, part: Part, counter: &str) -> i64 {
    let mut latest = BTreeMap::new();
    town.events_of(member, part.metrics)
        .iter()
        .for_each(|event| {
            latest.insert(event["ID"].clone(), total(event, counter));
        });
    latest.values().sum()
}

const LOOSE: [&str; 14] = [
    "DefaultTxnGRVTimeInQueue",
    "BatchTxnGRVTimeInQueue",
    "GRVLatencyMetrics",
    "GRVBatchLatencyMetrics",
    "GrvProxyMetrics",
    "GrvProxyRateLeaseExpired",
    "MasterMetrics",
    "ResolverMetrics",
    "ProxyRatekeeperChanged",
    "ProxyMetrics",
    "CommitLatencyMetrics",
    "CommitBatchingEmptyMessageRatio",
    "CommitBatchingWindowSize",
    "ComputeLatency",
];
const QUIET_ENDS: [&str; 7] = [
    "worker_removed",
    "tlog_stopped",
    "tlog_failed",
    "coordinators_changed",
    "coordinated_state_conflict",
    "new_coordinators_timed_out",
    "master_failed",
];

struct Life {
    steps: Vec<String>,
    loose: BTreeMap<String, String>,
}

fn is_loose(event: &town::Event) -> bool {
    LOOSE.contains(&event["Type"].as_str())
        || event.get("Transition").is_some_and(|at| at == "Refresh")
}

fn described(event: &town::Event) -> String {
    let names: Vec<&str> = event.keys().map(String::as_str).collect();
    let fixed = ["Transition", "Name", "Reason", "EncryptMode"];
    let fixed = fixed.iter().filter_map(|name| event.get(*name));
    let fixed: Vec<&str> = fixed.map(String::as_str).collect();
    let error = event.get("Error").map(String::as_str);
    let error = error.map(|error| match QUIET_ENDS.contains(&error) {
        true => "a quiet end",
        false => error,
    });
    format!("{} {fixed:?} {error:?} {}", event["Type"], names.join(","))
}

fn first_life(town: &Town, member: usize, part: Part) -> Option<Life> {
    let events = town.events(member);
    let begun = events.iter().find(|event| {
        event["Type"] == "Role" && event.get("As").is_some_and(|role| role == part.called)
    })?;
    let own = events.iter().filter(|event| event["ID"] == begun["ID"]);
    let own: Vec<&town::Event> = own.collect();
    let is_over = |event: &&&town::Event| event.get("Transition").is_some_and(|at| at == "End");
    own.iter().find(is_over)?;
    let (loose, steps): (Vec<&town::Event>, Vec<&town::Event>) =
        own.into_iter().partition(|event| is_loose(event));
    let mut known = BTreeSet::new();
    let steps = steps.iter().map(|event| described(event));
    Some(Life {
        steps: steps.filter(|step| known.insert(step.clone())).collect(),
        loose: loose
            .iter()
            .map(|event| (event["Type"].clone(), described(event)))
            .collect(),
    })
}

fn agree([original, native]: &[Life; 2], part: Part) {
    assert_eq!(original.steps, native.steps);
    [original, native]
        .iter()
        .for_each(|life| assert!(life.loose.contains_key(part.metrics)));
    let known = original.loose.iter();
    let shared = known.filter_map(|(kind, form)| native.loose.get(kind).map(|own| (form, own)));
    shared.for_each(|(original, native)| assert_eq!(original, native));
}

fn is_counted(town: &Town, member: usize, part: Part) -> bool {
    let least: &[(&str, i64)] = match part.role {
        "resolver" => &[
            ("ResolvedTransactions", 4_000),
            ("ResolvedStateTransactions", 100),
        ],
        "grv_proxy" => &[("TxnRequestIn", 10), ("TxnStartOut", 10)],
        "commit_proxy" => &[
            ("TxnCommitIn", 4_000),
            ("TxnCommitOut", 4_000),
            ("TxnConflicts", 400),
            ("Mutations", 1_000),
        ],
        _ => &[
            ("GetCommitVersionRequests", 4_000),
            ("ReportLiveCommittedVersionRequests", 1_000),
        ],
    };
    let mut counters = least.iter();
    counters.all(|(counter, least)| sum(town, member, part, counter) >= *least)
}

fn follow_the_rules(part: Part) {
    let lives = PROGRAMS.map(|program| {
        let mut town = Town::found(part.company);
        let member = town.join(program, part.class);
        eventually(60, "the recruitment", || plays(&town, member, part));
        assert!(!town.roles(&town.status(), 0).contains(part.role));
        let score = visit(&town, async |database| {
            Script::play(database, 7, 4_000).await
        });
        println!("{program:?} {}: {score:?}", part.role);
        assert_eq!(score.phantom, 0);
        assert!(score.committed > 1_000 && score.conflicted > 400);
        eventually(20, "the counters", || {
            is_counted(&town, member, part).then_some(())
        });
        town.console("configure logs=2");
        eventually(60, "the end of the first one", || {
            first_life(&town, member, part)
        })
    });
    agree(&lives, part);
}

fn come_back(part: Part) {
    PROGRAMS.iter().for_each(|program| {
        let mut town = Town::found(part.company);
        let member = town.join(*program, part.class);
        eventually(60, "the recruitment", || plays(&town, member, part));
        let town = Rc::new(RefCell::new(town));
        let shared = town.clone();
        let cluster_file = town.borrow().folder.join("fdb.cluster");
        let turmoil = visit_with(cluster_file, async move |database| {
            found_ring(&database).await;
            let disturbance = async {
                let host = database.host().clone();
                let rest = |seconds| host.pause(seconds, Priority::DEFAULT_DELAY);
                rest(4.0).await.unwrap();
                shared.borrow_mut().stop(member);
                rest(8.0).await.unwrap();
                swap(&database, 0, &Cell::new(0)).await.unwrap();
                assert!(shared.borrow_mut().ended(member).is_some());
                shared.borrow_mut().resume(member);
            };
            let (turmoil, ()) = join(churn(&database, 24.0, 200), disturbance).await;
            assert_eq!(ring_length(&database).await, NODES);
            turmoil
        });
        println!("{program:?} {}: {turmoil:?}", part.role);
        assert!(turmoil.swaps > 200);
        eventually(60, "the return", || plays(&town.borrow(), member, part));
        town.borrow().keeps("hello", "world");
    });
}

struct Cast {
    sequencer: Program,
    resolvers: [Program; 2],
}

fn share_the_keys(
    Cast {
        sequencer,
        resolvers,
    }: Cast,
) {
    let balancing = ["--knob_min_balance_difference", "20000"];
    let mut town = Town::found(SEQUENCER.company);
    let head = town.join_with(sequencer, SEQUENCER.class, &balancing);
    let members = resolvers.map(|program| town.join(program, RESOLVER.class));
    town.console("configure resolvers=2");
    eventually(60, "the sequencer and both resolvers", || {
        plays(&town, head, SEQUENCER)?;
        let mut members = members.iter();
        members.try_for_each(|member| plays(&town, *member, RESOLVER))
    });
    let score = visit(&town, async |database| {
        found_ring(&database).await;
        let turmoil = churn(&database, 8.0, 100).await;
        println!("{turmoil:?}");
        assert!(turmoil.tries > turmoil.swaps);
        assert_eq!(ring_length(&database).await, NODES);
        Script::play(database, 8, 4_000).await
    });
    println!("{sequencer:?} over {resolvers:?}: {score:?}");
    assert!(score.committed > 1_000 && score.conflicted > 400);
    eventually(20, "the counters of both", || {
        let counted = members.map(|member| {
            ["ResolvedTransactions", "MetricsRequests", "SplitRequests"]
                .map(|counter| sum(&town, member, RESOLVER, counter))
        });
        let moved = town.events_of(head, "MovingResolutionRange").len();
        println!("{counted:?}, {moved} ranges moved");
        let mut both = counted.iter();
        let shared = both.all(|[resolved, loads, _]| *resolved > 500 && *loads > 10);
        let split: i64 = counted.iter().map(|[_, _, splits]| splits).sum();
        (shared && split > 0 && moved > 0).then_some(())
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn clients_get_the_right_answers_from_a_resolver() {
    follow_the_rules(RESOLVER);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn clients_get_the_right_answers_with_a_sequencer() {
    follow_the_rules(SEQUENCER);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn clients_get_the_right_answers_with_a_grv_proxy() {
    follow_the_rules(READ_VERSIONS);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn clients_get_the_right_answers_with_a_commit_proxy() {
    follow_the_rules(COMMITS);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn the_cluster_survives_the_end_and_the_return_of_its_commit_proxy() {
    come_back(COMMITS);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn the_cluster_survives_the_end_and_the_return_of_its_grv_proxy() {
    come_back(READ_VERSIONS);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn the_cluster_survives_the_end_and_the_return_of_its_resolver() {
    come_back(RESOLVER);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn the_cluster_survives_the_end_and_the_return_of_its_sequencer() {
    come_back(SEQUENCER);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn original_resolvers_share_the_keys() {
    share_the_keys(Cast {
        sequencer: Program::Original,
        resolvers: [Program::Original; 2],
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn an_original_and_a_native_resolver_share_the_keys() {
    share_the_keys(Cast {
        sequencer: Program::Original,
        resolvers: [Program::Original, Program::Native],
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_native_sequencer_divides_the_keys_of_original_resolvers() {
    share_the_keys(Cast {
        sequencer: Program::Native,
        resolvers: [Program::Original; 2],
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_native_sequencer_divides_the_keys_of_native_resolvers() {
    share_the_keys(Cast {
        sequencer: Program::Native,
        resolvers: [Program::Native; 2],
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_read_version_covers_every_earlier_commit() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = Town::found(&["unset"]);
        let member = town.join(*program, READ_VERSIONS.class);
        eventually(60, "the recruitment", || {
            plays(&town, member, READ_VERSIONS)
        });
        let checked = visit(&town, async |database| {
            let clients = (0..CLIENTS).map(async |client| {
                let mut checked = 0;
                for round in 0..250 {
                    let writer = NativeTransaction::begin(&database, Dialect::Native);
                    let name = format!("later/{client:02}");
                    let value = round.to_string();
                    writer.set(name.as_bytes(), value.as_bytes()).unwrap();
                    writer.commit().await.unwrap();
                    let reader = NativeTransaction::begin(&database, Dialect::Native);
                    let version = reader.read_version().await.unwrap();
                    assert!(version >= writer.committed_version());
                    let found = reader.get(name.as_bytes()).await.unwrap();
                    assert_eq!(found.as_deref(), Some(value.as_bytes()));
                    checked += 1;
                }
                checked
            });
            join_all(clients).await.iter().sum::<usize>()
        });
        println!("{program:?}: {checked} read versions after commits");
        assert_eq!(checked, CLIENTS * 250);
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn reported_conflicts_reach_the_client() {
    let reports = PROGRAMS.map(|program| {
        let mut town = Town::found(&["unset"]);
        let member = town.join(program, RESOLVER.class);
        eventually(60, "the resolver's recruitment", || {
            plays(&town, member, RESOLVER)
        });
        visit(&town, async |database| {
            let mut chance = Rng::with_seed(9);
            let mut reports = Vec::new();
            for _ in 0..200 {
                let reader = NativeTransaction::begin(&database, Dialect::ReadsItsWrites);
                reader.option(712, None).unwrap();
                reader.read_version().await.unwrap();
                let ranges: Vec<KeyRange> = (0..4)
                    .map(|_| KeyRange::single(key(chance.usize(..12)).into()))
                    .collect();
                ranges
                    .iter()
                    .for_each(|range| reader.guard_reads(range).unwrap());
                reader.set(b"script/reader", b"was here").unwrap();
                let writer = NativeTransaction::begin(&database, Dialect::Native);
                (0..3).for_each(|_| writer.set(&key(chance.usize(..12)), b"new").unwrap());
                writer.commit().await.unwrap();
                let outcome = reader.commit().await.map_err(|fault| fault.code);
                let keys = KeyRange::new(
                    b"\xff\xff/transaction/conflicting_keys/".to_vec().into(),
                    b"\xff\xff/transaction/conflicting_keys/\xff\xff"
                        .to_vec()
                        .into(),
                );
                let found = reader
                    .select(&Selection {
                        isolation: Isolation::Snapshot,
                        ..Selection::from(&keys.unwrap())
                    })
                    .await
                    .unwrap();
                let rows = found.every().into_iter();
                let rows: Vec<(String, String)> = rows
                    .map(|row| {
                        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
                        (text(&row.key), text(&row.value))
                    })
                    .collect();
                reports.push((outcome, rows));
            }
            reports
        })
    });
    let conflicts = reports[0].iter().filter(|(outcome, _)| outcome.is_err());
    assert!(conflicts.count() > 50);
    assert_eq!(reports[0], reports[1]);
}
