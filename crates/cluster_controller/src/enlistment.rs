use std::cell::RefCell;

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Row, Transaction, persevere},
    uid::Uid,
    wire::{Reader, Writer},
};
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::Host,
};

use crate::{
    class::ProcessClass,
    records::{Connection, Records, Whole, suffix},
    refusal::Refusal,
    registration::{Acquaintance, ClassChoice, ClassDirectory, ClassSource},
    vigil::{Renewal, Vigil},
};

const CLASSES: &[u8] = b"\xff/processClass/";
const CHANGES: &[u8] = b"\xff/processClassChanges";
const FORMAT: &[u8] = b"\xff/processClassChangesVersion";
const CURRENT_FORMAT: &[u8] = b"1";
const PRIVILEGES: &[Privilege] = &[Privilege::SystemKeys, Privilege::FirstInLine];
const COMMAND_LINE: i16 = 0;
const DATABASE: i16 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Assignment {
    pub class: i16,
    pub source: i16,
}

impl Assignment {
    pub fn source(self) -> ClassSource {
        match self.source {
            DATABASE => ClassSource::Database,
            _ => ClassSource::Process,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listing {
    pub process: Bytes,
    pub assignment: Assignment,
}

impl TryFrom<&Row> for Listing {
    type Error = Fault;

    fn try_from(row: &Row) -> Result<Self, Fault> {
        let mut key = Reader::new(suffix(&row.key, CLASSES)?);
        let length = key.i32()?;
        let process = Bytes::copy_from_slice(key.bytes(length as usize)?);
        let mut value = Reader::versioned(&row.value)?;
        let assignment = Assignment {
            class: value.array().map(i16::from_le_bytes)?,
            source: value.array().map(i16::from_le_bytes)?,
        };
        match assignment.source {
            COMMAND_LINE => Err(Refusal::contradiction(
                "a stored process class does not come from the command line",
            ))?,
            _ => Ok(Self {
                process,
                assignment,
            }),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Enlisted {
    pub process: Option<Bytes>,
    pub initial: Assignment,
    pub current: Assignment,
}

impl Enlisted {
    fn assignment(&self, listings: &[Listing]) -> Assignment {
        let listing = listings
            .iter()
            .find(|listing| Some(&listing.process) == self.process.as_ref());
        let listed = listing.map(|listing| listing.assignment);
        let directory = listed.map_or(ClassDirectory::Unlisted, |listed| {
            ClassDirectory::Listed(listed.source())
        });
        let initial = ProcessClass::from(i32::from(self.initial.class));
        match (directory.choice(Acquaintance::Current, initial), listed) {
            (ClassChoice::Listed, Some(listed)) => listed,
            _ => self.initial,
        }
    }
}

pub trait Roll: Records {
    fn list(&self, listings: &[Listing]);
    fn enlisted(&self) -> Vec<Enlisted>;
    fn reassign(&self, process: Option<&Bytes>, assignment: Assignment);
    fn reconsider(&self) -> Result<(), Fault>;
}

async fn stored_classes(
    transaction: &impl Transaction,
    row_limit: usize,
) -> Result<Vec<Row>, Fault> {
    let classes = KeyRange::starting_with(Bytes::from_static(CLASSES));
    let rows = transaction.scan(&classes, row_limit).await?;
    let Whole(rows) = Whole::new(rows, row_limit)?;
    Ok(rows)
}

pub async fn watch_classes(roll: impl Roll) -> Result<(), Fault> {
    let _upgraded = upgrade(&roll).await?;
    let known = RefCell::new(None);
    let vigil = Vigil {
        keys: vec![Bytes::from_static(CHANGES)],
        privileges: PRIVILEGES,
        renewal: Renewal::Replacement,
    };
    vigil
        .keep(
            &roll.database(Connection::Broadcast),
            async |transaction| {
                let rows = stored_classes(transaction, roll.row_limit()).await?;
                let repeated = known.borrow().as_ref() == Some(&rows);
                match repeated {
                    true => Ok(()),
                    false => {
                        adopt(&roll, &rows)?;
                        known.replace(Some(rows));
                        roll.reconsider()
                    }
                }
            },
            |()| {},
        )
        .await
}

fn adopt(roll: &impl Roll, rows: &[Row]) -> Result<(), Fault> {
    let listings: Vec<Listing> = rows
        .iter()
        .map(Listing::try_from)
        .collect::<Result<_, _>>()?;
    roll.list(&listings);
    roll.enlisted().iter().for_each(|enlisted| {
        let assignment = enlisted.assignment(&listings);
        if assignment != enlisted.current {
            roll.reassign(enlisted.process.as_ref(), assignment);
        }
    });
    Ok(())
}

async fn upgrade<R: Roll>(roll: &R) -> Result<<R::Database as Database>::Transaction, Fault> {
    let database = roll.database(Connection::Broadcast);
    let transaction = database.begin(Dialect::ReadsItsWrites);
    database.discard_unbound(Dialect::ReadsItsWrites);
    persevere(
        &transaction,
        PRIVILEGES,
        async |transaction| match transaction.get(FORMAT).await? {
            Some(_) => Ok(()),
            None => {
                let rows = stored_classes(transaction, roll.row_limit()).await?;
                transaction.clear(&KeyRange::starting_with(Bytes::from_static(CLASSES)))?;
                transaction.set(FORMAT, CURRENT_FORMAT)?;
                rows.iter()
                    .try_for_each(|row| transaction.set(&renamed(&row.key)?, &row.value))?;
                transaction.commit().await?;
                let event = Event::info(c"ProcessClassUpgrade").by(Reporter::Nobody);
                roll.host().report(event);
                Ok(())
            }
        },
    )
    .await?;
    Ok(transaction)
}

fn renamed(key: &Bytes) -> Result<Bytes, Fault> {
    let process = Uid::read(&mut Reader::new(suffix(key, CLASSES)?))?;
    let key = Writer::starting_with(CLASSES).text(process.to_string().as_bytes());
    Ok(key.finish())
}
