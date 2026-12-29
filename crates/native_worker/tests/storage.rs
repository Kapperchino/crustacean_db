mod load;
mod team;
#[allow(dead_code)]
mod town;

use std::{
    env, fs,
    process::{Child, Command, Stdio},
    thread,
    time::Duration,
};

use bytes::Bytes;
use crustacean_backup::database::{Transaction, transact};
use crustacean_core::key::KeyRange;
use crustacean_log::storage::Storage;
use crustacean_native_files::disk::Disk;
use crustacean_native_redwood::store::{Pantry, Sizes};
use crustacean_native_worker::log::engine::{Engine, Redwood};
use crustacean_reactor::reactor::{Pace, Reactor};
use crustacean_storage::{
    ring::Disposal,
    table::{Limits, Order, Row},
};
use fastrand::Rng;
use load::{LIGHT, Load, Quiet, progress, verified, visit};
use team::{alone, paired, seeded};
use town::{Program, Town, eventually};

const REDWOOD: &str = "single ssd-redwood-1";
const DURABILITY_LAG: Duration = Duration::from_secs(8);

struct Verdict {
    bytes: u64,
    complaints: Vec<String>,
}

fn field(line: &str, name: &str) -> Option<String> {
    let (_, rest) = line.split_once(&format!(" {name}=\""))?;
    Some(rest.split_once('"')?.0.to_owned())
}

fn users() -> KeyRange {
    KeyRange::until_key(Bytes::from_static(b"\xff"))
}

fn weighed(town: &Town) -> u64 {
    visit(&town.folder, async |database| {
        let sizes = transact(&database, async |transaction| {
            let rows = transaction.scan(&users(), 1_000_000).await?.every();
            let sizes = rows.iter().map(|row| row.key.len() + row.value.len());
            Ok(sizes.sum::<usize>())
        });
        sizes.await.unwrap() as u64
    })
}

#[derive(Clone, Copy, Debug)]
enum Damage {
    LostRow,
    ChangedValue,
}

fn damage(town: &Town, member: usize, damage: Damage) -> String {
    let folder = town
        .folder
        .join(format!("data-{}", town.members[member].port));
    let files = fs::read_dir(folder).unwrap().flatten();
    let mut stores = files.map(|file| file.path()).filter(|path| {
        path.extension()
            .is_some_and(|extension| extension == "redwood-v1")
    });
    let store = stores.next().unwrap().to_string_lossy().into_owned();
    let reactor = Reactor::new(Pace::default(), Quiet).unwrap();
    let disk = Disk::new(reactor.clone()).unwrap();
    let pantry = Pantry::for_the_process(64 << 20);
    let engine = Redwood::open(disk, store, pantry, Sizes::USUAL);
    let limits = Limits {
        rows: 1,
        bytes: 1 << 30,
    };
    let damaged = reactor.block_on(async move {
        engine.opened().await?;
        let last = engine.page(&users(), limits, Order::Descending);
        let Row { key, value } = last.await?.rows.remove(0);
        match damage {
            Damage::LostRow => engine.clear(&KeyRange::single(key.clone())),
            Damage::ChangedValue => {
                let mut changed = value.to_vec();
                changed.push(b'!');
                engine.set(&key, &changed);
            }
        }
        engine.commit().await?;
        engine.close(Disposal::Keep).await?;
        Ok(String::from_utf8_lossy(&key).into_owned())
    });
    damaged.unwrap().unwrap()
}

struct Checker(Child);

impl Checker {
    fn begin(town: &Town) -> Self {
        let checker = Command::new(env::var("CRUSTACEAN_REFERENCE_SERVER").unwrap())
            .current_dir(&town.folder)
            .args(["-r", "consistencycheck", "-C", "fdb.cluster", "-L", "."])
            .stdout(Stdio::null())
            .spawn();
        Self(checker.unwrap())
    }
}

impl Drop for Checker {
    fn drop(&mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

fn checked(town: &Town) -> Verdict {
    let checker = Checker::begin(town);
    let mark = format!(".{}.", checker.0.id() as u16);
    let lines = eventually(120, "a finished round of the original's check", || {
        let files = fs::read_dir(&town.folder).unwrap().flatten();
        let mut traces = files.filter(|file| file.file_name().to_string_lossy().contains(&mark));
        let text = fs::read(traces.next()?.path()).unwrap();
        let text = String::from_utf8_lossy(&text).into_owned();
        let rounds = text
            .matches("\"ConsistencyCheck_StartingOrResuming\"")
            .count();
        (rounds > 1).then(|| text.lines().map(str::to_owned).collect::<Vec<_>>())
    });
    drop(checker);
    let read = lines
        .iter()
        .filter_map(|line| field(line, "BytesReadInthisRound"));
    let is_complaint =
        |line: &&String| line.contains("nconsistent") || line.contains("Severity=\"40\"");
    Verdict {
        bytes: read.map(|bytes| bytes.parse().unwrap()).max().unwrap_or(0),
        complaints: lines.iter().filter(is_complaint).cloned().collect(),
    }
}

fn compared(tampering: Option<Damage>) -> Verdict {
    let (mut town, storage) = paired([Program::Original, Program::Native]);
    let mut load = Load::begin(&town.folder, LIGHT);
    progress(&mut town, &storage, &load, 0, 2_000);
    let rows = verified(&mut town, &storage, &load);
    load.finish();
    let stored = weighed(&town);
    let damaged = tampering.map(|tampering| {
        thread::sleep(DURABILITY_LAG);
        let [_, native] = storage;
        town.strike(&[native]);
        let key = damage(&town, native, tampering);
        town.resume(native);
        alone(&town, &storage);
        key
    });
    let verdict = checked(&town);
    println!(
        "{rows} rows, {stored} bytes, damaged {damaged:?}, the original compared {} bytes of both \
         copies and complained {} times",
        verdict.bytes,
        verdict.complaints.len()
    );
    assert!(verdict.bytes >= 2 * stored);
    verdict
}

fn killed(program: Program, victims: impl Fn(usize) -> Vec<usize>, rounds: usize) {
    let (mut town, storage) = seeded(program, REDWOOD);
    let mut chance = Rng::with_seed(rounds as u64);
    let mut load = Load::begin(&town.folder, LIGHT);
    (0..rounds).for_each(|round| {
        let before = load.commits();
        progress(&mut town, &[storage], &load, before, 200);
        thread::sleep(Duration::from_millis(chance.u64(..1500)));
        let struck = victims(storage);
        town.strike(&struck);
        load.hold();
        struck.iter().for_each(|member| town.resume(*member));
        let rows = verified(&mut town, &[storage], &load);
        println!(
            "{program:?} round {round}: {rows} rows, {} commits",
            load.commits()
        );
        alone(&town, &[storage]);
        load.release();
    });
    load.finish();
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_database_lives_in_one_storage_server() {
    let (town, storage) = seeded(Program::Native, REDWOOD);
    let written = town.console("writemode on; set apple red; set pear green; clear apple");
    println!("{written}");
    let read = town.console("get apple; get pear; getrange a z");
    assert!(read.contains("`apple': not found"), "{read}");
    assert!(read.contains("`pear' is `green'"), "{read}");
    alone(&town, &[storage]);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_killed_storage_server_keeps_every_commit() {
    killed(Program::Native, |storage| vec![storage], 8);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_cluster_killed_at_once_keeps_every_commit() {
    killed(Program::Native, |storage| (0..=storage).collect(), 6);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_lost_commit_does_not_go_unnoticed() {
    let (mut town, storage) = seeded(Program::Native, REDWOOD);
    let mut load = Load::begin(&town.folder, LIGHT);
    progress(&mut town, &[storage], &load, 0, 500);
    let rows = verified(&mut town, &[storage], &load);
    load.finish();
    thread::sleep(DURABILITY_LAG);
    town.strike(&[storage]);
    let lost = damage(&town, storage, Damage::LostRow);
    town.resume(storage);
    alone(&town, &[storage]);
    let complaint = load.verification().join().unwrap().unwrap_err();
    println!("{rows} rows before, {lost} removed: {complaint}");
    assert!(complaint.contains("lost commits"), "{complaint}");
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn the_original_finds_two_equal_copies() {
    let Verdict { complaints, .. } = compared(None);
    assert!(complaints.is_empty(), "{complaints:?}");
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn the_original_notices_a_changed_value_on_the_native_server() {
    let Verdict { complaints, .. } = compared(Some(Damage::ChangedValue));
    let is_told = complaints
        .iter()
        .any(|complaint| complaint.contains("ConsistencyCheck_DataInconsistent"));
    assert!(is_told, "{complaints:?}");
}
