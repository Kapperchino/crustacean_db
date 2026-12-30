#![allow(dead_code)]

use std::{
    fmt::{Display, Formatter},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use crustacean_backup::database::{Database, Dialect, Privilege, Transaction, transact};
use crustacean_core::{address::Contact, key::KeyRange};
use crustacean_knobs::book::Knobs;
use crustacean_native_database::database::NativeDatabase;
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
use futures::future::join_all;

use crate::town::{Program, Town, eventually};

const CLEAR_EVERY: u64 = 16;
const PORTION: u64 = 32;
const LONGEST_WAIT: Duration = Duration::from_secs(300);
pub const LOSS: &str = "lost commits";
pub const REDWOOD_LOGS: &str = "single storage_engine=ssd-2 log_engine=ssd-redwood-1";
pub const LIGHT: Weight = Weight {
    clients: 16,
    rows: 4,
    row_bytes: 2000,
    kept: 48,
    rank: Rank::Usual,
};

pub const HEAVY: Weight = Weight {
    clients: 24,
    rows: 8,
    row_bytes: 20_000,
    kept: 32,
    rank: Rank::Usual,
};

pub struct Quiet;

impl Journal for Quiet {
    fn notices(&self, _severity: Severity) -> bool {
        false
    }

    fn write(&self, _time: f64, _event: Event) {}

    fn flush(&self, _time: f64) {}
}

pub fn visit<T: 'static>(
    folder: &Path,
    work: impl AsyncFnOnce(NativeDatabase) -> T + 'static,
) -> T {
    let reactor = Reactor::new(Pace::default(), Quiet).unwrap();
    let nowhere = Contact {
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
    let database = NativeDatabase::open(&network, folder.join("fdb.cluster")).unwrap();
    let visited = database.clone();
    let outcome = reactor.block_on(async move { Ok(work(visited).await) });
    database.close();
    network.station().close();
    outcome.unwrap().unwrap()
}

#[derive(Clone, Copy, Debug)]
pub struct Weight {
    pub clients: usize,
    pub rows: usize,
    pub row_bytes: usize,
    pub kept: u64,
    pub rank: Rank,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rank {
    Usual,
    Unthrottled,
}

impl Rank {
    fn claims(self) -> &'static [Privilege] {
        match self {
            Self::Usual => &[],
            Self::Unthrottled => &[Privilege::FirstInLine],
        }
    }
}

#[derive(Clone, Default)]
pub struct Gate(Arc<AtomicBool>);

impl Gate {
    pub fn hold(&self) {
        self.0.store(true, SeqCst);
    }

    pub fn release(&self) {
        self.0.store(false, SeqCst);
    }

    fn is_held(&self) -> bool {
        self.0.load(SeqCst)
    }
}

pub struct Load {
    folder: PathBuf,
    weight: Weight,
    acknowledged: Arc<Vec<AtomicU64>>,
    proven: Arc<Vec<AtomicU64>>,
    gate: Gate,
    parked: Arc<AtomicUsize>,
    over: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
    began: Instant,
}

impl Display for Findings {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        self.rows.fmt(formatter)
    }
}

fn content(client: usize, number: u64, row: usize, most: usize) -> Vec<u8> {
    let seed = (client as u64) << 48 | number << 8 | row as u64;
    let mut chance = Rng::with_seed(seed);
    let bytes = chance.usize(1..=most);
    (0..bytes).map(|_| chance.u8(..)).collect()
}

fn row_key(client: usize, number: u64, row: usize) -> Vec<u8> {
    format!("load/{client:02}/{number:08}/{row:02}").into_bytes()
}

fn rows_before(client: usize, number: u64) -> KeyRange {
    let begin = format!("load/{client:02}/").into_bytes();
    KeyRange::new(begin.into(), row_key(client, number, 0).into()).unwrap()
}

fn mark(name: &str, client: usize) -> Vec<u8> {
    format!("{name}/{client:02}").into_bytes()
}

async fn write(
    database: &NativeDatabase,
    client: usize,
    number: u64,
    proven: u64,
    weight: Weight,
) -> Result<(), Fault> {
    let floor = proven.saturating_sub(weight.kept);
    let clears = number.is_multiple_of(CLEAR_EVERY) && floor > 0;
    transact(database, async |transaction| {
        weight
            .rank
            .claims()
            .iter()
            .try_for_each(|claim| transaction.claim(*claim))?;
        (0..weight.rows).try_for_each(|row| {
            let value = content(client, number, row, weight.row_bytes);
            transaction.set(&row_key(client, number, row), &value)
        })?;
        transaction.set(&mark("head", client), number.to_string().as_bytes())?;
        match clears {
            true => {
                transaction.clear(&rows_before(client, floor))?;
                transaction.set(&mark("floor", client), floor.to_string().as_bytes())
            }
            false => Ok(()),
        }
    })
    .await
}

fn number(value: Option<impl AsRef<[u8]>>, absent: u64) -> u64 {
    value.map_or(absent, |value| {
        String::from_utf8_lossy(value.as_ref()).parse().unwrap()
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Span {
    floor: u64,
    head: u64,
}

fn between(client: usize, first: u64, last: u64) -> KeyRange {
    KeyRange::new(
        row_key(client, first, 0).into(),
        row_key(client, last, 0).into(),
    )
    .unwrap()
}

async fn span(database: &NativeDatabase, client: usize, weight: Weight) -> Result<Span, String> {
    let marks = transact(database, async |transaction| {
        let mut claims = weight.rank.claims().iter();
        claims.try_for_each(|claim| transaction.claim(*claim))?;
        Ok(Span {
            head: number(transaction.get(&mark("head", client)).await?, 0),
            floor: number(transaction.get(&mark("floor", client)).await?, 1),
        })
    });
    marks.await.map_err(|fault| format!("{fault:?}"))
}

async fn compare(
    database: &NativeDatabase,
    client: usize,
    range: KeyRange,
    numbers: std::ops::Range<u64>,
    weight: Weight,
) -> Result<usize, String> {
    let rows = transact(database, async |transaction| {
        let mut claims = weight.rank.claims().iter();
        claims.try_for_each(|claim| transaction.claim(*claim))?;
        transaction.scan(&range, 1_000_000).await?.complete()
    });
    let rows = rows.await.map_err(|fault| format!("{fault:?}"))?;
    let expected: Vec<(Vec<u8>, Vec<u8>)> = numbers
        .flat_map(|number| (0..weight.rows).map(move |row| (number, row)))
        .map(|(number, row)| {
            let value = content(client, number, row, weight.row_bytes);
            (row_key(client, number, row), value)
        })
        .collect();
    let mut pairs = expected.iter().zip(&rows);
    let wrong = pairs.find(|((key, value), row)| {
        let is_right = row.key == key.as_slice() && row.value == value.as_slice();
        !is_right
    });
    let wrong = wrong.map(|((key, _), row)| {
        let [wanted, found] = [key.as_slice(), &row.key].map(String::from_utf8_lossy);
        format!("wanted {wanted}, found {found}")
    });
    match (wrong, rows.len() == expected.len()) {
        (None, true) => Ok(rows.len()),
        (wrong, _) => Err(format!(
            "{} rows of {}, first difference: {wrong:?}",
            rows.len(),
            expected.len()
        )),
    }
}

async fn check(
    database: &NativeDatabase,
    client: usize,
    least: u64,
    weight: Weight,
) -> Result<Checked, String> {
    let Span { floor, head } = span(database, client, weight).await?;
    let told = |found: String| {
        format!(
            "{LOSS}: client {client}, {least} acknowledged, {floor}..={head} in the database: \
             {found}"
        )
    };
    let is_held = (least..=least + 1).contains(&head);
    is_held
        .then_some(())
        .ok_or_else(|| told("another number of commits".to_owned()))?;
    let below = between(client, 0, floor);
    let above = between(client, head + 1, 99_999_999);
    let mut rows = 0;
    for range in [below, above] {
        rows += compare(database, client, range, 0..0, weight)
            .await
            .map_err(told)?;
    }
    for first in (floor..=head).step_by(PORTION as usize) {
        let last = (first + PORTION - 1).min(head);
        let range = between(client, first, last + 1);
        rows += compare(database, client, range, first..last + 1, weight)
            .await
            .map_err(told)?;
    }
    Ok(Checked { rows, head })
}

#[derive(Clone, Copy, Debug)]
struct Checked {
    rows: usize,
    head: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Findings {
    pub rows: usize,
    pub commits: u64,
}

impl Load {
    pub fn begin(folder: &Path, weight: Weight) -> Self {
        Self::resumed(folder, weight, &vec![0; weight.clients])
    }

    pub fn resumed(folder: &Path, weight: Weight, reached: &[u64]) -> Self {
        let counters = |numbers: &[u64]| -> Arc<Vec<AtomicU64>> {
            Arc::new(numbers.iter().copied().map(AtomicU64::new).collect())
        };
        let acknowledged = counters(reached);
        let proven = counters(&vec![0; weight.clients]);
        let checked = proven.clone();
        let over = Arc::new(AtomicBool::new(false));
        let (held, parked) = <(Gate, Arc<AtomicUsize>)>::default();
        let (place, counters, ending) = (folder.to_owned(), acknowledged.clone(), over.clone());
        let (gate, waiting) = (held.clone(), parked.clone());
        let thread = thread::spawn(move || {
            visit(&place, async move |database| {
                let clients = (0..weight.clients).map(async |client| {
                    while !ending.load(SeqCst) {
                        waiting.fetch_add(1, SeqCst);
                        while gate.is_held() {
                            let pause = database.host().pause(0.005, Priority::DEFAULT_DELAY);
                            pause.await.unwrap();
                        }
                        waiting.fetch_sub(1, SeqCst);
                        let number = counters[client].load(SeqCst) + 1;
                        let proven = checked[client].load(SeqCst);
                        write(&database, client, number, proven, weight)
                            .await
                            .unwrap();
                        counters[client].store(number, SeqCst);
                    }
                });
                join_all(clients).await;
            });
        });
        Self {
            folder: folder.to_owned(),
            weight,
            acknowledged,
            proven,
            gate: held,
            parked,
            over,
            thread: Some(thread),
            began: Instant::now(),
        }
    }

    pub fn acknowledged(&self) -> Vec<u64> {
        let counters = self.acknowledged.iter();
        counters.map(|counter| counter.load(SeqCst)).collect()
    }

    pub fn commits(&self) -> u64 {
        self.acknowledged().iter().sum()
    }

    pub fn pace(&self) -> f64 {
        self.commits() as f64 / self.began.elapsed().as_secs_f64()
    }

    pub fn gate(&self) -> Gate {
        self.gate.clone()
    }

    pub fn hold(&self) {
        self.gate.hold();
    }

    pub fn is_parked(&self) -> bool {
        self.parked.load(SeqCst) == self.weight.clients
    }

    pub fn release(&self) {
        self.gate.release();
    }

    pub fn proven(&self) -> u64 {
        let counters = self.proven.iter();
        counters.map(|counter| counter.load(SeqCst)).sum()
    }

    fn unread(&self) -> u64 {
        let acknowledged = self.acknowledged().into_iter();
        let missing = acknowledged.zip(self.proven.iter());
        missing
            .map(|(acknowledged, proven)| acknowledged.saturating_sub(proven.load(SeqCst)))
            .sum()
    }

    pub fn verification(&self) -> JoinHandle<Result<Findings, String>> {
        let least = self.acknowledged();
        let (weight, folder, proven) = (self.weight, self.folder.clone(), self.proven.clone());
        thread::spawn(move || {
            visit(&folder, async move |database| {
                let checks = least
                    .iter()
                    .enumerate()
                    .map(|(client, least)| check(&database, client, *least, weight));
                let checked: Result<Vec<Checked>, String> =
                    join_all(checks).await.into_iter().collect();
                checked.map(|checked| {
                    let found = checked.iter().zip(proven.iter());
                    found.fold(Findings::default(), |sum, (checked, proven)| Findings {
                        rows: sum.rows + checked.rows,
                        commits: sum.commits + checked.head - proven.swap(checked.head, SeqCst),
                    })
                })
            })
        })
    }

    pub fn abandon(&mut self) {
        self.over.store(true, SeqCst);
        drop(self.thread.take());
    }

    pub fn finish(&mut self) {
        self.over.store(true, SeqCst);
        self.release();
        self.thread.take().unwrap().join().unwrap();
    }
}

pub fn recruited(town: &Town, member: usize) {
    eventually(90, "a log on the process", || {
        let status = town.status();
        town.roles(&status, member).contains("log").then_some(())
    });
}

pub fn settled(town: &Town) {
    eventually(LONGEST_WAIT.as_secs(), "a full recovery", || {
        let status = town.status();
        let state = status.pointer("/cluster/recovery_state/name")?;
        (state == "fully_recovered").then_some(())
    });
}

pub fn awaited<T>(
    town: &mut Town,
    alive: &[usize],
    what: &str,
    mut attempt: impl FnMut() -> Option<T>,
) -> T {
    let end = Instant::now() + LONGEST_WAIT;
    let mut found = attempt();
    while found.is_none() {
        let gone = alive.iter().copied().find(|log| town.ended(*log).is_some());
        if let Some(gone) = gone {
            panic!("no {what}: {}", town.portrait(gone));
        }
        assert!(Instant::now() < end, "waited for {what}: {}", town.mood());
        thread::sleep(Duration::from_millis(100));
        found = attempt();
    }
    found.unwrap()
}

pub fn progress(town: &mut Town, alive: &[usize], load: &Load, from: u64, commits: u64) {
    awaited(town, alive, "commits", || {
        (load.commits() >= from + commits).then_some(())
    });
}

pub fn examined(town: &mut Town, alive: &[usize], load: &Load) -> Result<Findings, String> {
    load.hold();
    awaited(town, alive, "end of the last commits", || {
        load.is_parked().then_some(())
    });
    let verification = load.verification();
    awaited(town, alive, "answer to the check", || {
        verification.is_finished().then_some(())
    });
    let findings = verification.join().unwrap();
    let findings = findings.and_then(|found| match load.unread() {
        0 => Ok(found),
        unread => Err(format!("{unread} acknowledged commits were not read back")),
    });
    load.release();
    findings
}

pub fn verified(town: &mut Town, alive: &[usize], load: &Load) -> Findings {
    examined(town, alive, load).unwrap_or_else(|complaint| panic!("{complaint}"))
}

pub fn founded() -> (Town, usize) {
    founded_with(Program::Native)
}

pub fn founded_with(program: Program) -> (Town, usize) {
    let mut town = Town::configured(&["unset", "unset"], &[], REDWOOD_LOGS);
    let log = town.join(program, "log");
    recruited(&town, log);
    (town, log)
}

#[derive(Clone, Copy, Debug)]
pub struct Speed {
    pub per_second: f64,
    pub median: f64,
    pub slowest_percent: f64,
}

impl Speed {
    pub fn of(mut times: Vec<f64>, seconds: f64) -> Self {
        times.sort_by(f64::total_cmp);
        let at = |share: f64| times[((times.len() - 1) as f64 * share) as usize];
        Self {
            per_second: times.len() as f64 / seconds,
            median: at(0.5),
            slowest_percent: at(0.99),
        }
    }
}

impl Display for Speed {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let Self {
            per_second,
            median,
            slowest_percent,
        } = self;
        write!(
            formatter,
            "{per_second:.0} per second, latency p50 {:.2} ms, p99 {:.2} ms",
            1000.0 * median,
            1000.0 * slowest_percent
        )
    }
}

pub fn measured(folder: &Path, clients: usize, bytes: usize, warming: f64, seconds: f64) -> Speed {
    let times = visit(folder, async move |database| {
        let began = Instant::now();
        let clients = (0..clients).map(async |client| {
            let mut times = Vec::new();
            let mut number = 0;
            while began.elapsed().as_secs_f64() < warming + seconds {
                number += 1;
                let transaction = database.begin(Dialect::ReadsItsWrites);
                let key = format!("speed/{client:03}/{:03}", number % 100);
                let value = content(client, number, 0, bytes);
                transaction.set(key.as_bytes(), &value).unwrap();
                let asked = Instant::now();
                transaction.commit().await.unwrap();
                let is_warm = began.elapsed().as_secs_f64() > warming;
                times.extend(is_warm.then(|| asked.elapsed().as_secs_f64()));
            }
            times
        });
        join_all(clients).await.concat()
    });
    Speed::of(times, seconds)
}
