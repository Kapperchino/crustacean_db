use bytes::Bytes;
use crustacean_backup::{
    change::NORMAL_END,
    database::{Database, Dialect, Privilege, Transaction, persevere_unless},
    uid::Uid,
    wire::{Reader, Writer},
};
use crustacean_core::{error::ErrorCode, key::KeyRange, system::DATABASE_LOCKED};
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
};

use crate::office::Office;

const STAMP: &[u8] = b"0123456789";
const OFFSET: &[u8] = &[0; 4];
pub const LOCKED: Fault = Fault::genuine(ErrorCode::DATABASE_LOCKED);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Holder {
    Nobody,
    Asker,
    Another,
}

impl Holder {
    async fn read(transaction: &impl Transaction, asker: Uid) -> Result<Self, Fault> {
        transaction.claim(Privilege::SystemKeys)?;
        transaction.claim(Privilege::LockAware)?;
        Ok(Self::of(owner(transaction).await?, asker))
    }

    pub fn of(owner: Option<Uid>, asker: Uid) -> Self {
        match owner {
            None => Self::Nobody,
            Some(owner) if owner == asker => Self::Asker,
            Some(_) => Self::Another,
        }
    }
}

pub async fn owner(transaction: &impl Transaction) -> Result<Option<Uid>, Fault> {
    let stored = transaction.get(DATABASE_LOCKED).await?;
    let read = |stored: Bytes| {
        let mut reader = Reader::new(&stored);
        reader.bytes(STAMP.len())?;
        Uid::read(&mut reader)
    };
    stored.map(read).transpose()
}

pub fn sign(transaction: &impl Transaction, asker: Uid) -> Result<(), Fault> {
    let value = asker.write(Writer::starting_with(STAMP)).bytes(OFFSET);
    transaction.stamp(DATABASE_LOCKED, &value.finish())
}

pub fn seize(transaction: &impl Transaction, asker: Uid) -> Result<(), Fault> {
    sign(transaction, asker)?;
    transaction.guard_writes(&KeyRange::until_key(NORMAL_END.into()))
}

pub async fn lock(transaction: &impl Transaction, asker: Uid) -> Result<(), Fault> {
    match Holder::read(transaction, asker).await? {
        Holder::Asker => Ok(()),
        Holder::Another => Err(LOCKED),
        Holder::Nobody => seize(transaction, asker),
    }
}

pub async fn unlock(transaction: &impl Transaction, asker: Uid) -> Result<(), Fault> {
    match Holder::read(transaction, asker).await? {
        Holder::Nobody => Ok(()),
        Holder::Another => Err(LOCKED),
        Holder::Asker => transaction.clear(&KeyRange::single(DATABASE_LOCKED.into())),
    }
}

pub async fn check(transaction: &impl Transaction, asker: Uid) -> Result<(), Fault> {
    match Holder::read(transaction, asker).await? {
        Holder::Nobody | Holder::Asker => Ok(()),
        Holder::Another => Err(LOCKED),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Change {
    Lock,
    Unlock,
    Check,
}

pub async fn change(
    transaction: &impl Transaction,
    asker: Uid,
    change: Change,
) -> Result<(), Fault> {
    match change {
        Change::Lock => lock(transaction, asker).await,
        Change::Unlock => unlock(transaction, asker).await,
        Change::Check => check(transaction, asker).await,
    }
}

fn is_locked(fault: &Fault) -> bool {
    fault.code == ErrorCode::DATABASE_LOCKED
}

pub async fn lock_database<D: Database>(
    office: impl Office<Transaction = D::Transaction>,
    database: D,
    asker: Uid,
) -> Result<(), Fault> {
    let transaction = database.begin(Dialect::Native);
    let id = office.unique_id();
    office.report(
        Event::info(c"LockDatabaseTransaction")
            .by(Reporter::Nobody)
            .about(id.0),
    );
    office.follow(&transaction, id);
    persevere_unless(&transaction, &[], is_locked, async |transaction| {
        lock(transaction, asker).await?;
        transaction.commit().await
    })
    .await
}

pub async fn unlock_database(database: impl Database, asker: Uid) -> Result<(), Fault> {
    let transaction = database.begin(Dialect::Native);
    persevere_unless(&transaction, &[], is_locked, async |transaction| {
        unlock(transaction, asker).await?;
        transaction.commit().await
    })
    .await
}
