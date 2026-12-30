#![allow(dead_code)]

use std::{
    env, fs,
    process::{Child, Command, Stdio},
};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Transaction, transact};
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

use crate::{
    load::{Quiet, visit},
    town::{Town, eventually},
};

pub struct Verdict {
    pub bytes: u64,
    pub complaints: Vec<String>,
}

fn field(line: &str, name: &str) -> Option<String> {
    let (_, rest) = line.split_once(&format!(" {name}=\""))?;
    Some(rest.split_once('"')?.0.to_owned())
}

fn users() -> KeyRange {
    KeyRange::until_key(Bytes::from_static(b"\xff"))
}

pub fn weighed(town: &Town) -> u64 {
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
pub enum Damage {
    LostRow,
    ChangedValue,
}

pub fn damage(town: &Town, member: usize, damage: Damage) -> String {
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

pub fn await_disk(town: &Town, member: usize) {
    let newest = visit(&town.folder, async |database| {
        let transaction = database.begin(Dialect::Native);
        transaction.read_version().await.unwrap()
    });
    eventually(120, "everything written on disk", || {
        let metrics = town.events_of(member, "StorageMetrics");
        let versions = metrics
            .iter()
            .filter_map(|event| event.get("DurableVersion"));
        let durable = versions
            .filter_map(|version| version.parse::<i64>().ok())
            .max()?;
        (durable >= newest.0).then_some(())
    });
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

pub fn checked(town: &Town) -> Verdict {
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
