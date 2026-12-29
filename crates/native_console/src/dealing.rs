use std::rc::Rc;

use bytes::Bytes;
use crustacean_backup::database::{Isolation, Privilege, Row, Rows, Selection, Transaction};
use crustacean_configuration::client::ConfigTransaction;
use crustacean_console::switches::Chosen;
use crustacean_core::{error::ErrorCode, key::KeyRange, selector::KeySelector, version::Version};
use crustacean_native_database::{
    configuring::NativeConfiguration, errands::estimated_bytes, transaction::NativeTransaction,
};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt, future::ready};

const UNFIT: Fault = Fault::genuine(ErrorCode::CLIENT_INVALID_OPERATION);

#[derive(Clone)]
pub enum Dealing {
    Data(NativeTransaction),
    Knobs(NativeConfiguration),
}

impl From<NativeTransaction> for Dealing {
    fn from(transaction: NativeTransaction) -> Self {
        Self::Data(transaction)
    }
}

impl From<NativeConfiguration> for Dealing {
    fn from(transaction: NativeConfiguration) -> Self {
        Self::Knobs(transaction)
    }
}

fn unfit<T: 'static>() -> Operation<T> {
    ready(Err(UNFIT)).boxed_local()
}

fn named(name: Bytes) -> Row {
    Row {
        key: name,
        value: Bytes::new(),
    }
}

impl Dealing {
    fn data(&self) -> Result<&NativeTransaction, Fault> {
        match self {
            Self::Data(transaction) => Ok(transaction),
            Self::Knobs(_) => Err(UNFIT),
        }
    }

    fn read<T: 'static>(
        &self,
        question: impl FnOnce(&NativeTransaction) -> Operation<T>,
    ) -> Operation<T> {
        self.data().map_or_else(|_| unfit(), question)
    }

    pub fn claim(&self, privilege: Privilege) -> Result<(), Fault> {
        match self {
            Self::Data(transaction) => transaction.claim(privilege),
            Self::Knobs(_) => Ok(()),
        }
    }

    pub fn choose(&self, chosen: &Chosen) -> Result<(), Fault> {
        match self {
            Self::Data(transaction) => transaction.option(chosen.code, chosen.value.as_deref()),
            Self::Knobs(_) => Ok(()),
        }
    }

    pub fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        match self {
            Self::Data(transaction) => transaction.get(key),
            Self::Knobs(transaction) => Rc::clone(transaction).value(Bytes::copy_from_slice(key)),
        }
    }

    pub fn property(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.get(key)
    }

    pub fn glance(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        match self {
            Self::Data(transaction) => transaction.glance(key),
            Self::Knobs(_) => self.get(key),
        }
    }

    pub fn scan(&self, range: &KeyRange, rows: usize) -> Operation<Rows> {
        match self {
            Self::Data(transaction) => transaction.scan(range, rows),
            Self::Knobs(transaction) => Rc::clone(transaction)
                .names(range.begin().clone(), range.end().clone())
                .map_ok(|names| Rows::Complete(names.into_iter().map(named).collect()))
                .boxed_local(),
        }
    }

    pub fn select(&self, selection: &Selection) -> Operation<Rows> {
        self.read(|transaction| transaction.select(selection))
    }

    pub fn resolve(&self, selector: &KeySelector, isolation: Isolation) -> Operation<Bytes> {
        self.read(|transaction| transaction.resolve(selector, isolation))
    }

    pub fn read_version(&self) -> Operation<Version> {
        match self {
            Self::Data(transaction) => transaction.read_version(),
            Self::Knobs(transaction) => Rc::clone(transaction).read_version(),
        }
    }

    pub fn watch(&self, key: &[u8]) -> Operation<()> {
        self.read(|transaction| transaction.watch(key))
    }

    pub fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        match self {
            Self::Data(transaction) => transaction.set(key, value),
            Self::Knobs(transaction) => {
                let [key, value] = [key, value].map(Bytes::copy_from_slice);
                transaction.set(&key, &value)
            }
        }
    }

    pub fn erase(&self, key: &[u8]) -> Result<(), Fault> {
        match self {
            Self::Data(transaction) => transaction.erase(key),
            Self::Knobs(transaction) => transaction.clear(&Bytes::copy_from_slice(key)),
        }
    }

    pub fn add(&self, key: &[u8], amount: i64) -> Result<(), Fault> {
        self.data()?.add(key, amount)
    }

    pub fn stamp(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.data()?.stamp(key, value)
    }

    pub fn clear(&self, range: &KeyRange) -> Result<(), Fault> {
        self.data()?.clear(range)
    }

    pub fn guard_reads(&self, range: &KeyRange) -> Result<(), Fault> {
        self.data()?.guard_reads(range)
    }

    pub fn guard_writes(&self, range: &KeyRange) -> Result<(), Fault> {
        self.data()?.guard_writes(range)
    }

    pub fn commit(&self) -> Operation<()> {
        match self {
            Self::Data(transaction) => transaction.commit(),
            Self::Knobs(transaction) => Rc::clone(transaction).commit(),
        }
    }

    pub fn committed_version(&self) -> Version {
        match self {
            Self::Data(transaction) => transaction.committed_version(),
            Self::Knobs(transaction) => transaction.committed_version().unwrap_or(Version::NONE),
        }
    }

    pub fn recover(&self, fault: Fault) -> Operation<()> {
        match self {
            Self::Data(transaction) => transaction.recover(fault),
            Self::Knobs(transaction) => Rc::clone(transaction).recover(fault),
        }
    }

    pub fn reset(&self) -> Result<(), Fault> {
        match self {
            Self::Data(transaction) => transaction.reset(),
            Self::Knobs(transaction) => {
                transaction.start_over();
                Ok(())
            }
        }
    }

    pub fn renew(&self) -> Result<(), Fault> {
        match self {
            Self::Data(transaction) => transaction.renew(),
            Self::Knobs(_) => self.reset(),
        }
    }

    pub fn estimated_bytes(&self, range: &KeyRange) -> Operation<i64> {
        self.read(|transaction| {
            estimated_bytes(transaction.database().clone(), range.clone()).boxed_local()
        })
    }
}
