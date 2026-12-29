#![allow(dead_code)]

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst},
    },
    thread::{self, JoinHandle},
    time::Instant,
};

use crustacean_backup::database::{Transaction, transact};
use crustacean_core::{address::Contact, key::KeyRange};
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_network::{rules::USUAL, station::Native};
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
pub const REDWOOD_LOGS: &str = "single storage_engine=ssd-2 log_engine=ssd-redwood-1";
pub const LIGHT: Weight = Weight {
    clients: 16,
    rows: 4,
    row_bytes: 2000,
    kept: 48,
};

pub const HEAVY: Weight = Weight {
    clients: 24,
    rows: 8,
    row_bytes: 20_000,
    kept: 32,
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
        USUAL,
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
    gate: Gate,
    parked: Arc<AtomicUsize>,
    over: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
    began: Instant,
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
    weight: Weight,
) -> Result<(), Fault> {
    transact(database, async |transaction| {
        (0..weight.rows).try_for_each(|row| {
            let value = content(client, number, row, weight.row_bytes);
            transaction.set(&row_key(client, number, row), &value)
        })?;
        transaction.set(&mark("head", client), number.to_string().as_bytes())?;
        match number.is_multiple_of(CLEAR_EVERY) && number > weight.kept {
            true => {
                let floor = number - weight.kept;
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

async fn check(
    database: &NativeDatabase,
    client: usize,
    least: u64,
    weight: Weight,
) -> Result<usize, String> {
    let seen = transact(database, async |transaction| {
        let head = number(transaction.get(&mark("head", client)).await?, 0);
        let floor = number(transaction.get(&mark("floor", client)).await?, 1);
        let range = rows_before(client, 99_999_999);
        let rows = transaction.scan(&range, 1_000_000).await?.complete()?;
        Ok((head, floor, rows))
    });
    let (head, floor, rows) = seen.await.map_err(|fault| format!("{fault:?}"))?;
    let held = format!("client {client}: {least} acknowledged, {floor}..={head} in the database");
    let is_held = (least..=least + 1).contains(&head);
    let numbers = floor..=head;
    let expected: Vec<(Vec<u8>, Vec<u8>)> = numbers
        .flat_map(|number| (0..weight.rows).map(move |row| (number, row)))
        .map(|(number, row)| {
            let value = content(client, number, row, weight.row_bytes);
            (row_key(client, number, row), value)
        })
        .collect();
    let wrong = expected.iter().zip(&rows).find(|((key, value), row)| {
        let is_right = row.key == key.as_slice() && row.value == value.as_slice();
        !is_right
    });
    let wrong = wrong.map(|((key, _), row)| {
        let [wanted, found] = [key.as_slice(), &row.key].map(String::from_utf8_lossy);
        format!("wanted {wanted}, found {found}")
    });
    let is_whole = rows.len() == expected.len();
    match (is_held, wrong, is_whole) {
        (true, None, true) => Ok(rows.len()),
        (_, wrong, _) => Err(format!(
            "lost commits: {held}, {} rows of {}, first difference: {wrong:?}",
            rows.len(),
            expected.len()
        )),
    }
}

impl Load {
    pub fn begin(folder: &Path, weight: Weight) -> Self {
        Self::resumed(folder, weight, &vec![0; weight.clients])
    }

    pub fn resumed(folder: &Path, weight: Weight, reached: &[u64]) -> Self {
        let counters = reached.iter().map(|number| AtomicU64::new(*number));
        let acknowledged: Arc<Vec<AtomicU64>> = Arc::new(counters.collect());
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
                        write(&database, client, number, weight).await.unwrap();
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

    pub fn verification(&self) -> JoinHandle<Result<usize, String>> {
        let least = self.acknowledged();
        let (weight, folder) = (self.weight, self.folder.clone());
        thread::spawn(move || {
            visit(&folder, async move |database| {
                let checks = least
                    .iter()
                    .enumerate()
                    .map(|(client, least)| check(&database, client, *least, weight));
                join_all(checks).await.into_iter().sum()
            })
        })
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

pub fn awaited<T>(
    town: &mut Town,
    alive: &[usize],
    what: &str,
    mut attempt: impl FnMut() -> Option<T>,
) -> T {
    let mut gone = None;
    let found = eventually(120, what, || {
        gone = alive.iter().copied().find(|log| town.ended(*log).is_some());
        match (attempt(), gone) {
            (Some(found), _) => Some(Some(found)),
            (None, Some(_)) => Some(None),
            (None, None) => None,
        }
    });
    found.unwrap_or_else(|| panic!("no {what}: {}", town.portrait(gone.unwrap())))
}

pub fn progress(town: &mut Town, alive: &[usize], load: &Load, from: u64, commits: u64) {
    awaited(town, alive, "commits", || {
        (load.commits() >= from + commits).then_some(())
    });
}

pub fn verified(town: &mut Town, alive: &[usize], load: &Load) -> usize {
    load.hold();
    awaited(town, alive, "end of the last commits", || {
        load.is_parked().then_some(())
    });
    let verification = load.verification();
    awaited(town, alive, "answer to the check", || {
        verification.is_finished().then_some(())
    });
    let rows = verification
        .join()
        .unwrap()
        .unwrap_or_else(|complaint| panic!("{complaint}"));
    load.release();
    rows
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
