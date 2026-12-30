#![allow(dead_code)]

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
};

use crustacean_backup::database::{Dialect, Transaction};
use crustacean_core::key::KeyRange;
use crustacean_native_database::{database::NativeDatabase, transaction::NativeTransaction};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use fastrand::Rng;

const SET: u8 = 0;
const CLEAR: u8 = 1;
const ROWS: u64 = 1_000;

pub type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub kind: u8,
    pub first: Vec<u8>,
    pub second: Vec<u8>,
}

impl Change {
    pub fn numbered(number: u64, chance: &mut Rng) -> Self {
        let pick = chance.u64(..ROWS);
        let key = |pick: u64| format!("crop/{pick:05}").into_bytes();
        match number.is_multiple_of(9) {
            true => Self {
                kind: CLEAR,
                first: key(pick),
                second: key(pick + 5),
            },
            false => Self {
                kind: SET,
                first: key(pick),
                second: format!("{number}-{}", "x".repeat(chance.usize(..300))).into_bytes(),
            },
        }
    }

    pub fn logged(body: &[u8]) -> Self {
        let (kind, rest) = body.split_first().unwrap();
        let (first, rest) = measured(rest);
        let (second, _) = measured(rest);
        Self {
            kind: *kind,
            first: first.to_vec(),
            second: second.to_vec(),
        }
    }

    fn apply(&self, transaction: &NativeTransaction) -> Result<(), Fault> {
        match self.kind {
            SET => transaction.set(&self.first, &self.second),
            _ => {
                let [begin, end] = [&self.first, &self.second].map(|key| key.clone().into());
                transaction.clear(&KeyRange::new(begin, end).unwrap())
            }
        }
    }

    pub fn replay(&self, rows: &mut Rows) {
        match self.kind {
            SET => drop(rows.insert(self.first.clone(), self.second.clone())),
            _ => rows.retain(|key, _| !(&self.first..&self.second).contains(&key)),
        }
    }
}

fn measured(text: &[u8]) -> (&[u8], &[u8]) {
    let (length, rest) = text.split_first_chunk().unwrap();
    rest.split_at(u32::from_le_bytes(*length) as usize)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fate {
    Confirmed { version: i64 },
    Doubtful,
}

#[derive(Debug)]
pub struct Asked {
    pub change: Change,
    pub fate: Fate,
}

async fn attempted(database: &NativeDatabase, change: &Change) -> Fate {
    let transaction = NativeTransaction::begin(database, Dialect::Native);
    change.apply(&transaction).unwrap();
    let stamp = transaction.versionstamp();
    match transaction.commit().await {
        Ok(()) => {
            let stamp = stamp.await.unwrap();
            let (version, _) = stamp.split_first_chunk().unwrap();
            Fate::Confirmed {
                version: i64::from_be_bytes(*version),
            }
        }
        Err(_) => Fate::Doubtful,
    }
}

async fn insisted(database: &NativeDatabase, change: &Change) -> Fate {
    let mut fate = attempted(database, change).await;
    while fate == Fate::Doubtful {
        let pause = database.host().pause(0.1, Priority::DEFAULT_DELAY);
        pause.await.unwrap();
        fate = attempted(database, change).await;
    }
    fate
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effort {
    Once,
    UntilConfirmed,
}

pub async fn write(
    database: NativeDatabase,
    over: Arc<AtomicBool>,
    seed: u64,
    effort: Effort,
) -> Vec<Asked> {
    let mut chance = Rng::with_seed(seed);
    let mut asked: Vec<Asked> = Vec::new();
    while !over.load(SeqCst) {
        let change = Change::numbered(asked.len() as u64 + 1, &mut chance);
        let fate = match effort {
            Effort::Once => attempted(&database, &change).await,
            Effort::UntilConfirmed => insisted(&database, &change).await,
        };
        asked.push(Asked { change, fate });
        let pause = database.host().pause(0.003, Priority::DEFAULT_DELAY);
        pause.await.unwrap();
    }
    asked
}
