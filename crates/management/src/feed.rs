use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Transaction, persevere},
    wire::{Reader, Writer},
};
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    version::Version,
};
use crustacean_runtime::fault::Fault;

use crate::office::Office;

const PREFIX: &[u8] = b"\xff\x02/feed/";
const PROTOCOL: u64 = 0x0FDB_00B0_7101_0000;
const UNPOPPED: Version = Version(-1);
const UNSUPPORTED: Fault = Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Change {
    Create = 0,
    Stop = 1,
    Destroy = 2,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Registration {
    range: KeyRange,
    popped: Version,
}

fn text<'a>(reader: &mut Reader<'a>) -> Result<&'a [u8], Fault> {
    let length = reader.i32()?;
    reader.bytes(length as usize)
}

impl Registration {
    fn read(stored: &[u8]) -> Result<Self, Fault> {
        let mut reader = Reader::versioned(stored)?;
        let begin = Bytes::copy_from_slice(text(&mut reader)?);
        let end = Bytes::copy_from_slice(text(&mut reader)?);
        let range = match end.is_empty() && !begin.is_empty() {
            true => KeyRange::single(begin.slice(..begin.len() - 1)),
            false => KeyRange::new(begin, end).map_err(Fault::genuine)?,
        };
        Ok(Self {
            range,
            popped: reader.version()?,
        })
    }

    fn write(&self, change: Change) -> Bytes {
        let writer = Writer::default().u64(PROTOCOL);
        let (first, second) = match *self.range.end() == successor(self.range.begin()) {
            true => (self.range.end(), &Bytes::new()),
            false => (self.range.begin(), self.range.end()),
        };
        writer
            .text(first)
            .text(second)
            .version(self.popped)
            .i32(change as i32)
            .finish()
    }
}

pub async fn update(
    office: &impl Office,
    transaction: &impl Transaction,
    id: &[u8],
    change: Change,
    range: &KeyRange,
) -> Result<(), Fault> {
    let key = [PREFIX, id].concat();
    transaction.claim(Privilege::SystemKeys)?;
    let stored = transaction.get(&key).await?;
    let stored = stored.as_deref().map(Registration::read).transpose();
    match (change, stored?) {
        (Change::Create, None) => {
            let registration = Registration {
                range: range.clone(),
                popped: UNPOPPED,
            };
            transaction.set(&key, &registration.write(change))
        }
        (Change::Create, Some(registration)) => (registration.range == *range)
            .then_some(())
            .ok_or(UNSUPPORTED),
        (Change::Stop, Some(registration)) => transaction.set(&key, &registration.write(change)),
        (Change::Stop, None) => Err(UNSUPPORTED),
        (Change::Destroy, Some(registration)) => {
            office.forget_feed(id);
            transaction.set(&key, &registration.write(change))?;
            transaction.clear(&KeyRange::single(key.into()))
        }
        (Change::Destroy, None) => Ok(()),
    }
}

pub async fn update_database(
    office: impl Office,
    database: impl Database,
    id: Bytes,
    change: Change,
    range: KeyRange,
) -> Result<(), Fault> {
    let transaction = database.begin(Dialect::Native);
    persevere(&transaction, &[], async |transaction| {
        update(&office, transaction, &id, change, &range).await?;
        transaction.commit().await
    })
    .await
}
