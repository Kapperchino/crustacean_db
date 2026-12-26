use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Setting},
};

use crate::{
    database::{Database, Dialect, Privilege, Transaction, persist},
    identity::Id,
    keyspace::{LEASE_OWNER, LEASE_WRITE},
    mover::Mover,
    reasons::MOVE_KEYS_CONFLICT,
    wire::Reader,
};

const CONFLICT: Fault = Fault::genuine(MOVE_KEYS_CONFLICT);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Lease {
    pub previous_owner: Id,
    pub owner: Id,
    pub previous_write: Id,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Intent {
    Observe,
    Change,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Untouched,
    Held,
    Disturbed { writer: Id },
    Lost { owner: Id },
}

fn stored(value: Option<Bytes>) -> Id {
    value.map_or(Id::NONE, |value| Reader::new(&value).id())
}

fn written(id: Id) -> Bytes {
    Bytes::copy_from_slice(&id.encoded())
}

pub async fn read_id(transaction: &impl Transaction, key: &'static [u8]) -> Result<Id, Fault> {
    let value = transaction.get(&Bytes::from_static(key)).await?;
    Ok(stored(value))
}

fn write_id(transaction: &impl Transaction, key: &'static [u8], id: Id) {
    transaction.set(&Bytes::from_static(key), &written(id));
}

impl Lease {
    async fn found(transaction: &impl Transaction) -> Result<Self, Fault> {
        Ok(Self {
            previous_owner: read_id(transaction, LEASE_OWNER).await?,
            previous_write: read_id(transaction, LEASE_WRITE).await?,
            owner: Id::NONE,
        })
    }

    async fn observed(transaction: &impl Transaction) -> Result<Self, Fault> {
        transaction.claim(Privilege::FirstInLine);
        transaction.claim(Privilege::ChangeSystemKeys);
        Self::found(transaction).await
    }

    pub async fn read(mover: impl Mover) -> Result<Self, Fault> {
        let transaction = mover.database().begin(Dialect::Native);
        persist(&transaction, Self::observed).await
    }

    async fn claimed<M: Mover>(mover: &M, transaction: &impl Transaction) -> Result<Self, Fault> {
        transaction.claim(Privilege::FirstInLine);
        transaction.claim(Privilege::ChangeSystemKeys);
        transaction.claim(Privilege::ChangeLockedDatabase);
        let trace = match mover.setting() {
            Setting::Simulated => Id::NONE,
            Setting::Real => {
                let trace = mover.random_id();
                transaction.trace(trace);
                trace
            }
        };
        let found = Self::found(transaction).await?;
        let lease = Self {
            owner: mover.random_id(),
            ..found
        };
        write_id(transaction, LEASE_OWNER, lease.owner);
        transaction.commit().await?;
        mover.report(
            Event::info(c"TakeMoveKeysLockTransaction")
                .detail(c"TransactionUID", trace)
                .detail(c"PrevOwner", lease.previous_owner.to_string())
                .detail(c"PrevWrite", lease.previous_write.to_string())
                .detail(c"MyOwner", lease.owner.to_string()),
        );
        Ok(lease)
    }

    pub async fn take(mover: impl Mover) -> Result<Self, Fault> {
        let transaction = mover.database().begin(Dialect::Native);
        persist(&transaction, async |transaction| {
            Self::claimed(&mover, transaction).await
        })
        .await
    }

    fn conflict(&self, kind: &'static std::ffi::CStr, owner: Id) -> Event {
        Event::new(Severity::Debug, kind)
            .unnamed()
            .because(CONFLICT)
            .detail(c"PrevOwner", self.previous_owner.to_string())
            .detail(c"PrevWrite", self.previous_write.to_string())
            .detail(c"MyOwner", self.owner.to_string())
            .detail(c"CurrentOwner", owner.to_string())
    }

    pub async fn hold<M: Mover>(
        &self,
        mover: &M,
        transaction: &impl Transaction,
        intent: Intent,
    ) -> Result<(), Fault> {
        let transaction = transaction.direct();
        transaction.claim(Privilege::ReadSystemKeys);
        match mover.is_enabled() {
            true => self.held(mover, &transaction, intent).await,
            false => {
                let kind = c"DDDisabledByInMemoryCheck";
                mover.report(Event::new(Severity::Debug, kind).unnamed());
                Err(CONFLICT)
            }
        }
    }

    pub async fn standing(&self, transaction: &impl Transaction) -> Result<Standing, Fault> {
        match read_id(transaction, LEASE_OWNER).await? {
            owner if owner == self.previous_owner => {
                let writer = read_id(transaction, LEASE_WRITE).await?;
                Ok(match writer == self.previous_write {
                    true => Standing::Untouched,
                    false => Standing::Disturbed { writer },
                })
            }
            owner if owner == self.owner => Ok(Standing::Held),
            owner => Ok(Standing::Lost { owner }),
        }
    }

    pub fn seize(&self, transaction: &impl Transaction, writer: Id) {
        write_id(transaction, LEASE_OWNER, self.owner);
        write_id(transaction, LEASE_WRITE, writer);
    }

    pub fn renew(&self, transaction: &impl Transaction, writer: Id) {
        write_id(transaction, LEASE_WRITE, writer);
        transaction.conflict_with_itself();
    }

    async fn held<M: Mover>(
        &self,
        mover: &M,
        transaction: &impl Transaction,
        intent: Intent,
    ) -> Result<(), Fault> {
        match (self.standing(transaction).await?, intent) {
            (Standing::Untouched | Standing::Held, Intent::Observe) => Ok(()),
            (Standing::Untouched, Intent::Change) => {
                let writer = mover.random_id();
                self.seize(transaction, writer);
                mover.report(
                    Event::info(c"CheckMoveKeysLock")
                        .unnamed()
                        .detail(c"PrevOwner", self.previous_owner.to_string())
                        .detail(c"PrevWrite", self.previous_write.to_string())
                        .detail(c"MyOwner", self.owner.to_string())
                        .detail(c"Writer", writer.to_string()),
                );
                Ok(())
            }
            (Standing::Held, Intent::Change) => {
                self.renew(transaction, mover.random_id());
                Ok(())
            }
            (Standing::Disturbed { writer }, _) => {
                let kind = c"CheckPersistentMoveKeysWritterConflict";
                let conflict = self.conflict(kind, self.previous_owner);
                mover.report(conflict.detail(c"Writer", writer.to_string()));
                Err(CONFLICT)
            }
            (Standing::Lost { owner }, _) => {
                mover.report(self.conflict(c"CheckPersistentMoveKeysLockOwnerConflict", owner));
                Err(CONFLICT)
            }
        }
    }
}

pub const fn is_conflict(code: ErrorCode) -> bool {
    code.0 == MOVE_KEYS_CONFLICT.0
}
