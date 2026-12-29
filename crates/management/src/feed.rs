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

impl Change {
    fn of_code(code: i32) -> Result<Self, Fault> {
        match code {
            0 => Ok(Self::Create),
            1 => Ok(Self::Stop),
            2 => Ok(Self::Destroy),
            _ => Err(Fault::genuine(ErrorCode::SERIALIZATION_FAILED)),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Registration {
    pub range: KeyRange,
    pub popped: Version,
    pub latest: Change,
}

fn text<'a>(reader: &mut Reader<'a>) -> Result<&'a [u8], Fault> {
    let length = reader.i32()?;
    reader.bytes(length as usize)
}

impl Registration {
    pub fn read(stored: &[u8]) -> Result<Self, Fault> {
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
            latest: Change::of_code(reader.i32()?)?,
        })
    }

    pub fn changed(self, latest: Change) -> Self {
        Self { latest, ..self }
    }

    pub fn encoded(&self) -> Bytes {
        let writer = Writer::default().u64(PROTOCOL);
        let (first, second) = match *self.range.end() == successor(self.range.begin()) {
            true => (self.range.end(), &Bytes::new()),
            false => (self.range.begin(), self.range.end()),
        };
        writer
            .text(first)
            .text(second)
            .version(self.popped)
            .i32(self.latest as i32)
            .finish()
    }
}

pub fn place(id: &[u8]) -> Vec<u8> {
    [PREFIX, id].concat()
}

pub async fn update(
    office: &impl Office,
    transaction: &impl Transaction,
    id: &[u8],
    change: Change,
    range: &KeyRange,
) -> Result<(), Fault> {
    let key = place(id);
    transaction.claim(Privilege::SystemKeys)?;
    let stored = transaction.get(&key).await?;
    let stored = stored.as_deref().map(Registration::read).transpose();
    match (change, stored?) {
        (Change::Create, None) => {
            let registration = Registration {
                range: range.clone(),
                popped: UNPOPPED,
                latest: change,
            };
            transaction.set(&key, &registration.encoded())
        }
        (Change::Create, Some(registration)) => (registration.range == *range)
            .then_some(())
            .ok_or(UNSUPPORTED),
        (Change::Stop, Some(registration)) => {
            transaction.set(&key, &registration.changed(change).encoded())
        }
        (Change::Stop, None) => Err(UNSUPPORTED),
        (Change::Destroy, Some(registration)) => {
            office.forget_feed(id);
            transaction.set(&key, &registration.changed(change).encoded())?;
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
