use std::{cell::Cell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{Isolation, Privilege, Rows, Selection, Transaction};
use crustacean_console::{desk::Draft, switches::Chosen};
use crustacean_core::{key::KeyRange, selector::KeySelector, version::Version};
use crustacean_management::idempotency::Estimating;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, future::ready};

use crate::dealing::Dealing;

#[derive(Clone)]
pub struct NativeDraft {
    transaction: Dealing,
    deferred: Rc<Cell<Option<Fault>>>,
}

impl<T: Into<Dealing>> From<T> for NativeDraft {
    fn from(transaction: T) -> Self {
        Self {
            transaction: transaction.into(),
            deferred: Rc::default(),
        }
    }
}

impl NativeDraft {
    fn note(&self, change: impl FnOnce(&Dealing) -> Result<(), Fault>) -> Result<(), Fault> {
        if self.deferred.get().is_none() {
            self.deferred.set(change(&self.transaction).err());
        }
        Ok(())
    }

    fn ask<T: 'static>(&self, question: impl FnOnce(&Dealing) -> Operation<T>) -> Operation<T> {
        match self.deferred.get() {
            Some(fault) => ready(Err(fault)).boxed_local(),
            None => question(&self.transaction),
        }
    }
}

impl Transaction for NativeDraft {
    fn claim(&self, privilege: Privilege) -> Result<(), Fault> {
        self.note(|transaction| transaction.claim(privilege))
    }

    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.ask(|transaction| transaction.get(key))
    }

    fn property(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.ask(|transaction| transaction.property(key))
    }

    fn glance(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.ask(|transaction| transaction.glance(key))
    }

    fn scan(&self, range: &KeyRange, rows: usize) -> Operation<Rows> {
        self.ask(|transaction| transaction.scan(range, rows))
    }

    fn select(&self, selection: &Selection) -> Operation<Rows> {
        self.ask(|transaction| transaction.select(selection))
    }

    fn resolve(&self, selector: &KeySelector, isolation: Isolation) -> Operation<Bytes> {
        self.ask(|transaction| transaction.resolve(selector, isolation))
    }

    fn read_version(&self) -> Operation<Version> {
        self.ask(|transaction| transaction.read_version())
    }

    fn watch(&self, key: &[u8]) -> Operation<()> {
        self.ask(|transaction| transaction.watch(key))
    }

    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.note(|transaction| transaction.set(key, value))
    }

    fn add(&self, key: &[u8], amount: i64) -> Result<(), Fault> {
        self.note(|transaction| transaction.add(key, amount))
    }

    fn stamp(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.note(|transaction| transaction.stamp(key, value))
    }

    fn clear(&self, range: &KeyRange) -> Result<(), Fault> {
        self.note(|transaction| transaction.clear(range))
    }

    fn guard_reads(&self, range: &KeyRange) -> Result<(), Fault> {
        self.note(|transaction| transaction.guard_reads(range))
    }

    fn guard_writes(&self, range: &KeyRange) -> Result<(), Fault> {
        self.note(|transaction| transaction.guard_writes(range))
    }

    fn commit(&self) -> Operation<()> {
        self.ask(|transaction| transaction.commit())
    }

    fn committed_version(&self) -> Version {
        self.transaction.committed_version()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.deferred.set(None);
        self.transaction.recover(fault)
    }

    fn reset(&self) -> Result<(), Fault> {
        self.deferred.set(None);
        self.transaction.reset()
    }

    fn renew(&self) -> Result<(), Fault> {
        self.deferred.set(None);
        self.transaction.renew()
    }
}

impl Draft for NativeDraft {
    fn choose(&self, chosen: &Chosen) -> Result<(), Fault> {
        self.note(|transaction| transaction.choose(chosen))
    }

    fn erase(&self, key: &[u8]) -> Result<(), Fault> {
        self.note(|transaction| transaction.erase(key))
    }
}

impl Estimating for NativeDraft {
    fn estimated_bytes(&self, range: &KeyRange) -> Operation<i64> {
        self.ask(|transaction| transaction.estimated_bytes(range))
    }
}
