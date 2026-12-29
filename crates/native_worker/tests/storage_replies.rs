mod load;
mod team;
#[allow(dead_code)]
mod town;
use std::{collections::BTreeMap, fmt::Debug, process::Command, thread, time::Duration};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Transaction, transact};
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    protocol::Continuation,
    selector::{Anchor, KeySelector},
    version::Version,
};
use crustacean_native_database::{
    database::NativeDatabase,
    listing::server,
    message::{NO_COMMITS, NO_SPAN, NOBODY},
};
use crustacean_native_network::service::Remote;
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use crustacean_wire::{
    address::RequestStream,
    domain::Flag,
    interface::{
        settings::StoreType,
        storage::{
            GetKeyReply, GetKeyRequest, GetKeyValuesReply, GetKeyValuesRequest, GetValueReply,
            GetValueRequest, SplitRangeRequest, StorageMetrics, StorageServerInterface,
            WaitMetricsRequest,
        },
        storage_state::{GetShardStateRequest, ShardWait},
    },
    reply::{ReplyPromise, Request},
};
use fastrand::Rng;
use futures::future::{join, join_all};
use load::{LIGHT, Load, progress, verified, visit};
use team::{alone, paired};
use town::Program;

const RAW: Dialect = Dialect::Native;
const LATER: i64 = 1_000_000_000;
const EARLIER: i64 = 20_000_000;

type Told<Q> = Result<<Q as Request>::Reply, ErrorCode>;

struct Duel {
    database: NativeDatabase,
    servers: Vec<StorageServerInterface>,
    keys: Vec<Bytes>,
    version: Version,
    chance: Rng,
    census: BTreeMap<String, usize>,
}

async fn interfaces(database: &NativeDatabase) -> Vec<StorageServerInterface> {
    let listed = KeyRange::starting_with(Bytes::from_static(b"\xff/serverList/"));
    let listed = transact(database, async |transaction| {
        transaction.claim(Privilege::ReadSystemKeys)?;
        Ok(transaction.scan(&listed, 100).await?.every())
    });
    let listed = listed.await.unwrap();
    listed
        .iter()
        .map(|row| server(&row.value).unwrap())
        .collect()
}

async fn keys(database: &NativeDatabase) -> Vec<Bytes> {
    let whole = KeyRange::until_key(Bytes::from_static(b"\xff\xff"));
    let rows = transact(database, async |transaction| {
        transaction.claim(Privilege::ReadSystemKeys)?;
        Ok(transaction.scan(&whole, 1_000_000).await?.every())
    });
    rows.await.unwrap().into_iter().map(|row| row.key).collect()
}

impl Duel {
    async fn between(database: NativeDatabase, seed: u64) -> Self {
        let servers = interfaces(&database).await;
        assert_eq!(servers.len(), 2);
        let mut duel = Self {
            keys: keys(&database).await,
            servers,
            database,
            version: Version(0),
            chance: Rng::with_seed(seed),
            census: BTreeMap::new(),
        };
        duel.catch_up().await;
        duel
    }

    async fn catch_up(&mut self) {
        let transaction = self.database.begin(RAW);
        self.version = transaction.read_version().await.unwrap();
    }

    async fn ask<Q: Request + 'static>(
        &self,
        door: impl Fn(&StorageServerInterface) -> RequestStream,
        draft: impl Fn(ReplyPromise<Q::Reply>) -> Q,
    ) -> [Told<Q>; 2]
    where
        Q::Reply: Clone + 'static,
    {
        let network = self.database.network();
        let places = [0, 1].map(|server| network.station().place(&door(&self.servers[server])));
        let [first, second] = places.map(|place| Remote::<Q>::at(network, place));
        let (first, second) = join(first.ask(&draft), second.ask(&draft)).await;
        [first, second].map(|told| told.map_err(|fault: Fault| fault.code))
    }

    fn note(&mut self, kind: &str, outcome: Option<ErrorCode>) {
        let outcome = outcome.map_or("answered", ErrorCode::name);
        *self.census.entry(format!("{kind}: {outcome}")).or_default() += 1;
    }

    fn judge<T: PartialEq + Debug>(
        &mut self,
        kind: &str,
        told: [Result<T, ErrorCode>; 2],
        error: impl Fn(&T) -> Option<ErrorCode>,
        question: impl Debug,
    ) {
        let [one, other] = told;
        assert_eq!(one, other, "{kind} {question:?}");
        let outcome = one.map_or_else(Some, |reply| error(&reply));
        self.note(kind, outcome);
    }

    fn key(&mut self) -> Bytes {
        let place = self.chance.usize(..self.keys.len());
        let known = self.keys[place].clone();
        let mut changed = known.to_vec();
        match self.chance.u8(..4) {
            0 => changed.push(self.chance.u8(..)),
            1 => drop(changed.pop()),
            _ => {}
        }
        match changed.starts_with(b"\xff\xff") {
            true => known,
            false => changed.into(),
        }
    }

    fn selector(&mut self) -> KeySelector {
        KeySelector {
            key: self.key(),
            anchor: match self.chance.bool() {
                true => Anchor::AfterKey,
                false => Anchor::BeforeKey,
            },
            offset: match self.chance.u8(..8) {
                0 => self.chance.i32(-9_000..9_000),
                1..=3 => self.chance.i32(-20..20),
                _ => 1,
            },
        }
    }

    fn moment(&mut self) -> Version {
        match self.chance.u8(..20) {
            0 => Version(1),
            1 => Version(self.version.0 - EARLIER),
            _ => self.version,
        }
    }

    async fn compare_values(&mut self, version: Version) {
        let key = self.key();
        let told = self.ask(
            |server| server.get_value.clone(),
            |reply| GetValueRequest {
                key: key.clone(),
                version,
                tags: None,
                reply,
                span: NO_SPAN,
                tenant: NOBODY,
                options: None,
                commit_versions: NO_COMMITS,
            },
        );
        let told = told.await;
        self.judge(
            "value",
            told,
            |reply: &GetValueReply| reply.error,
            (key, version),
        );
    }

    async fn compare_keys(&mut self, version: Version) {
        let selector = self.selector();
        let told = self.ask(StorageServerInterface::get_key, |reply| GetKeyRequest {
            selector: selector.clone(),
            version,
            tags: None,
            reply,
            span: NO_SPAN,
            tenant: NOBODY,
            options: None,
            commit_versions: NO_COMMITS,
        });
        let told = told.await;
        let error = |reply: &GetKeyReply| reply.error;
        self.judge("key", told, error, (selector, version));
    }

    async fn compare_ranges(&mut self, version: Version) {
        let (begin, end) = (self.selector(), self.selector());
        let rows = self.chance.i32(1..300);
        let limit = match self.chance.bool() {
            true => rows,
            false => -rows,
        };
        let byte_limit = self.chance.i32(1..100_000);
        let told = self.ask(StorageServerInterface::get_key_values, |reply| {
            GetKeyValuesRequest {
                begin: begin.clone(),
                end: end.clone(),
                version,
                limit,
                byte_limit,
                tags: None,
                reply,
                span: NO_SPAN,
                tenant: NOBODY,
                options: None,
                commit_versions: NO_COMMITS,
            }
        });
        let told = told.await;
        let error = |reply: &GetKeyValuesReply| reply.error;
        let question = (begin, end, version, limit, byte_limit);
        self.judge("range", told, error, question);
    }

    async fn compare_reads(&mut self, rounds: usize) {
        for round in 0..rounds {
            if round % 50 == 0 {
                self.catch_up().await;
            }
            let version = self.moment();
            match self.chance.u8(..3) {
                0 => self.compare_values(version).await,
                1 => self.compare_keys(version).await,
                _ => self.compare_ranges(version).await,
            }
        }
        let later = Version(self.version.0 + LATER);
        self.compare_values(later).await;
        self.compare_keys(later).await;
        self.compare_ranges(later).await;
    }

    async fn compare_everything(&mut self) -> usize {
        self.catch_up().await;
        let version = self.version;
        let end = KeySelector::first_at_or_after(Bytes::from_static(b"\xff\xff"));
        let mut begin = KeySelector::first_at_or_after(Bytes::new());
        let mut rows = 0;
        let mut is_over = false;
        while !is_over {
            let told = self.ask(StorageServerInterface::get_key_values, |reply| {
                GetKeyValuesRequest {
                    begin: begin.clone(),
                    end: end.clone(),
                    version,
                    limit: 10_000,
                    byte_limit: 500_000,
                    tags: None,
                    reply,
                    span: NO_SPAN,
                    tenant: NOBODY,
                    options: None,
                    commit_versions: NO_COMMITS,
                }
            });
            let [one, other] = told.await.map(Result::unwrap);
            assert_eq!(one.error, None);
            assert_eq!(one, other, "after {rows} rows at {version:?}");
            rows += one.rows.0.len();
            is_over = one.more == Continuation::Exhausted;
            let last = one.rows.0.last().map(|row| row.key.clone());
            begin = last.map_or(end.clone(), KeySelector::first_after);
        }
        rows
    }

    async fn compare_sizes(&mut self) {
        let range = {
            let (one, other) = (self.key(), self.key());
            KeyRange::new(one.clone().min(other.clone()), one.max(other)).unwrap()
        };
        let nothing = StorageMetrics {
            bytes: -1,
            bytes_written_per_ksecond: -1,
            ios_per_ksecond: -1,
            bytes_read_per_ksecond: -1,
            operations_read_per_ksecond: -1,
        };
        let told = self.ask(StorageServerInterface::wait_metrics, |reply| {
            WaitMetricsRequest {
                range: range.clone(),
                minimum: nothing.clone(),
                maximum: nothing.clone(),
                reply,
                tenant: NOBODY,
                minimum_version: Version(0),
            }
        });
        let bytes = told.await.map(|told| told.map(|metrics| metrics.bytes));
        self.judge("size", bytes, |_| None, &range);
        let chunk_size = self.chance.i64(10_000..1_000_000);
        let told = self.ask(StorageServerInterface::get_range_split_points, |reply| {
            SplitRangeRequest {
                range: range.clone(),
                chunk_size,
                reply,
                tenant: NOBODY,
            }
        });
        let told = told.await;
        self.judge("split points", told, |_| None, (range, chunk_size));
    }

    async fn compare_states(&mut self) {
        let told = self.ask(
            StorageServerInterface::get_store_type,
            |reply: ReplyPromise<StoreType>| reply,
        );
        let told = told.await;
        self.judge("engine", told, |_| None, ());
        for wait in [ShardWait::NoWait, ShardWait::Fetching, ShardWait::Readable] {
            let told = self.ask(StorageServerInterface::get_shard_state, |reply| {
                GetShardStateRequest {
                    range: KeyRange::until_key(Bytes::from_static(b"\xff\xff")),
                    wait,
                    reply,
                    include_physical_shard: Flag::Off,
                }
            });
            let told = told.await.map(|told| told.map(|state| state.shards));
            self.judge("shard state", told, |_| None, ());
        }
    }
}

fn dueled(second: Program) {
    let (mut town, storage) = paired([Program::Original, second]);
    let mut load = Load::begin(&town.folder, LIGHT);
    progress(&mut town, &storage, &load, 0, 1_500);
    verified(&mut town, &storage, &load);
    load.finish();
    let (rows, census) = visit(&town.folder, async |database| {
        let mut duel = Duel::between(database, 7).await;
        let rows = duel.compare_everything().await;
        duel.compare_reads(3_000).await;
        for _ in 0..200 {
            duel.compare_sizes().await;
        }
        duel.compare_states().await;
        let pause = duel.database.host().pause(8.0, Priority::DEFAULT_DELAY);
        pause.await.unwrap();
        duel.compare_everything().await;
        duel.compare_reads(3_000).await;
        (rows, duel.census)
    });
    println!("{second:?}: {rows} rows equal at one version, {census:#?}");
    assert!(rows > 1_000);
    ["value", "key", "range"].iter().for_each(|kind| {
        ["answered", "transaction_too_old", "future_version"]
            .iter()
            .for_each(|outcome| {
                let seen = census.get(&format!("{kind}: {outcome}"));
                assert!(seen.is_some(), "no {kind} was {outcome}");
            });
    });
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn two_originals_reply_alike() {
    dueled(Program::Original);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_native_server_replies_as_the_original() {
    dueled(Program::Native);
}

const EARLY_BRAKE: [&str; 4] = [
    "--knob_storage_hard_limit_bytes",
    "1000000",
    "--knob_storage_hard_limit_bytes_overage",
    "100000",
];

const USUAL_BRAKE: [&str; 4] = [
    "--knob_storage_hard_limit_bytes",
    "1500000000",
    "--knob_storage_hard_limit_bytes_overage",
    "5000000",
];

const ROUNDS: usize = 20;
const QUESTIONS: usize = 4;
const ROUND: f64 = 0.3;
const FROZEN: Duration = Duration::from_secs(8);
const QUIET: Duration = Duration::from_secs(8);

fn signal(processes: &[String], signal: &str) {
    let sent = Command::new("kill").arg(signal).args(processes).status();
    assert!(sent.unwrap().success());
}

type Codes = BTreeMap<&'static str, usize>;

impl Duel {
    async fn probe(&mut self, seen: &mut [Codes; 2]) {
        self.catch_up().await;
        let version = self.version;
        let keys: Vec<Bytes> = (0..QUESTIONS).map(|_| self.key()).collect();
        let duel = &*self;
        let asked = keys.iter().map(|key| {
            duel.ask(
                |server| server.get_value.clone(),
                move |reply| GetValueRequest {
                    key: key.clone(),
                    version,
                    tags: None,
                    reply,
                    span: NO_SPAN,
                    tenant: NOBODY,
                    options: None,
                    commit_versions: NO_COMMITS,
                },
            )
        });
        join_all(asked).await.into_iter().for_each(|told| {
            told.into_iter()
                .zip(seen.iter_mut())
                .for_each(|(told, seen)| {
                    let code = told.map_or_else(Some, |reply| reply.error);
                    let code = code.map_or("answered", ErrorCode::name);
                    *seen.entry(code).or_default() += 1;
                });
        });
    }
}

fn braked(programs: [Program; 2]) -> [Codes; 2] {
    let (mut town, storage) = paired(programs);
    let mut load = Load::begin(&town.folder, LIGHT);
    progress(&mut town, &storage, &load, 0, 200);
    load.hold();
    storage
        .iter()
        .for_each(|member| town.retune(*member, &EARLY_BRAKE));
    alone(&town, &storage);
    verified(&mut town, &storage, &load);
    load.hold();
    thread::sleep(QUIET);
    let burst = load.gate();
    let processes = storage.map(|member| town.process_id(member).to_string());
    let seen = visit(&town.folder, async move |database| {
        let mut duel = Duel::between(database, 11).await;
        let mut seen = [Codes::new(), Codes::new()];
        signal(&processes, "-STOP");
        burst.release();
        thread::sleep(FROZEN);
        signal(&processes, "-CONT");
        for _ in 0..ROUNDS {
            duel.probe(&mut seen).await;
            let pause = duel.database.host().pause(ROUND, Priority::DEFAULT_DELAY);
            pause.await.unwrap();
        }
        burst.hold();
        seen
    });
    storage
        .iter()
        .for_each(|member| town.retune(*member, &USUAL_BRAKE));
    alone(&town, &storage);
    let rows = verified(&mut town, &storage, &load);
    load.finish();
    println!("{programs:?} {seen:?}, then {rows} rows complete");
    seen
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_server_that_falls_behind_says_so_as_the_original() {
    let [original, control] = braked([Program::Original, Program::Original]);
    let [one, other] = braked([Program::Original, Program::Native]);
    [original, control, one, other].iter().for_each(|seen| {
        assert!(seen.contains_key("process_behind"), "{seen:?}");
        let expected = ["answered", "process_behind", "future_version"];
        assert!(seen.keys().all(|code| expected.contains(code)), "{seen:?}");
    });
}
