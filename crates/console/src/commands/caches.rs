use bytes::Bytes;
use crustacean_backup::{
    database::{Privilege, Selection, Transaction},
    wire::{Reader, Writer},
};
use crustacean_core::{
    key::{KeyRange, successor},
    protocol::Direction,
};
use crustacean_runtime::fault::Fault;

use crate::{
    commands::attempts::attempt,
    desk::{Desk, Verdict},
};

const CACHED: &[u8] = b"\xff/storageCache/";
const CACHED_END: &[u8] = b"\xff/storageCache0";
const OWNED: &[u8] = b"\xff\x02/cacheKeys/\0\0/";
const PROTOCOL: u64 = 0x0FDB_00B0_6301_0000;
const FIRST_CACHE: &[u8] = &[0, 0];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Caching {
    On,
    Off,
}

impl Caching {
    fn read(stored: Option<&Bytes>) -> Result<Option<Self>, Fault> {
        let read = |stored: &Bytes| match stored.is_empty() {
            true => Ok(Self::Off),
            false => Reader::versioned(stored)?.i32().map(|caches| match caches {
                0 => Self::Off,
                _ => Self::On,
            }),
        };
        stored.map(read).transpose()
    }

    fn reversed(self) -> Self {
        match self {
            Self::On => Self::Off,
            Self::Off => Self::On,
        }
    }

    fn announce(self, transaction: &impl Transaction, key: &[u8]) -> Result<(), Fault> {
        let versioned = Writer::default().u64(PROTOCOL);
        let (caches, owned): (_, &[u8]) = match self {
            Self::On => (versioned.i32(1).bytes(FIRST_CACHE), b"1"),
            Self::Off => (versioned.i32(0), b""),
        };
        transaction.set(&[CACHED, key].concat(), &caches.finish())?;
        transaction.set(&[OWNED, key].concat(), owned)
    }
}

fn below(root: &[u8], key: &[u8]) -> Bytes {
    [root, key].concat().into()
}

fn between(begin: Bytes, end: Bytes) -> Result<KeyRange, Fault> {
    KeyRange::new(begin, end).map_err(Fault::genuine)
}

async fn nearest(
    transaction: &impl Transaction,
    range: &KeyRange,
    direction: Direction,
) -> Result<Option<Caching>, Fault> {
    let selection = Selection {
        rows: Some(1),
        direction,
        ..range.into()
    };
    let rows = transaction.select(&selection).await?.every();
    Caching::read(rows.first().map(|row| &row.value))
}

async fn change(
    transaction: &impl Transaction,
    range: &KeyRange,
    wanted: Caching,
) -> Result<(), Fault> {
    let [begin, end] = [range.begin(), range.end()].map(|key| below(CACHED, key));
    let owned = between(below(OWNED, range.begin()), below(OWNED, range.end()))?;
    transaction.clear(&between(begin.clone(), successor(&end))?)?;
    transaction.clear(&owned)?;
    transaction.guard_reads(&owned)?;
    let before = between(CACHED.into(), begin)?;
    let before = nearest(transaction, &before, Direction::Reverse).await?;
    if before.unwrap_or(Caching::Off) != wanted {
        wanted.announce(transaction, range.begin())?;
    }
    let after = between(end, CACHED_END.into())?;
    let after = nearest(transaction, &after, Direction::Forward).await?;
    let ending = wanted.reversed();
    if after.unwrap_or(Caching::On) != ending {
        ending.announce(transaction, range.end())?;
    }
    transaction.commit().await
}

pub async fn run<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [_, action, begin, end] => {
            let range = between(begin.clone(), end.clone())?;
            let wanted = match &action[..] {
                b"set" => Some(Caching::On),
                b"clear" => Some(Caching::Off),
                _ => None,
            };
            match wanted {
                None => Ok(Verdict::Misused),
                Some(wanted) => {
                    let privileges = [Privilege::LockAware, Privilege::SystemKeys];
                    attempt(desk, &privileges, async |transaction| {
                        change(transaction, &range, wanted).await
                    })
                    .await?;
                    Ok(Verdict::Done)
                }
            }
        }
        _ => Ok(Verdict::Misused),
    }
}
