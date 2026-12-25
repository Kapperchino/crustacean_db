use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Row, Rows, Transaction};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawOperation, finished, sought, started},
    memory::{Items, Span},
};

type RawDatabase = c_void;
type RawTransaction = c_void;
type RawRows = c_void;

#[repr(C)]
struct RawRow {
    key: Items<u8>,
    value: Items<u8>,
}

unsafe extern "C-unwind" {
    fn crustacean_database_retain(database: *mut RawDatabase);
    fn crustacean_database_release(database: *mut RawDatabase);
    fn crustacean_transaction_begin(
        database: *mut RawDatabase,
        dialect: Dialect,
    ) -> *mut RawTransaction;
    fn crustacean_transaction_discard_unbound();
    fn crustacean_transaction_end(transaction: *mut RawTransaction);
    fn crustacean_transaction_claim(
        transaction: *mut RawTransaction,
        privilege: Privilege,
    ) -> Outcome;
    fn crustacean_transaction_get(
        transaction: *mut RawTransaction,
        key: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_transaction_property(
        transaction: *mut RawTransaction,
        key: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_transaction_scan(
        transaction: *mut RawTransaction,
        span: Span,
        rows: i32,
    ) -> *mut RawOperation;
    fn crustacean_transaction_read_version(transaction: *mut RawTransaction) -> *mut RawOperation;
    fn crustacean_transaction_watch(
        transaction: *mut RawTransaction,
        key: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_transaction_set(
        transaction: *mut RawTransaction,
        key: Items<u8>,
        value: Items<u8>,
    ) -> Outcome;
    fn crustacean_transaction_add(
        transaction: *mut RawTransaction,
        key: Items<u8>,
        amount: i64,
    ) -> Outcome;
    fn crustacean_transaction_clear(transaction: *mut RawTransaction, span: Span) -> Outcome;
    fn crustacean_transaction_guard_reads(transaction: *mut RawTransaction, span: Span) -> Outcome;
    fn crustacean_transaction_guard_writes(transaction: *mut RawTransaction, span: Span)
    -> Outcome;
    fn crustacean_transaction_commit(transaction: *mut RawTransaction) -> *mut RawOperation;
    fn crustacean_transaction_recover(
        transaction: *mut RawTransaction,
        outcome: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_transaction_reset(transaction: *mut RawTransaction) -> Outcome;
    fn crustacean_rows_count(rows: *const RawRows) -> usize;
    fn crustacean_rows_more(rows: *const RawRows) -> i32;
    fn crustacean_rows_at(rows: *const RawRows, index: usize) -> RawRow;
    fn crustacean_rows_drop(rows: *mut RawRows);
}

struct Retained(NonNull<RawDatabase>);

impl Drop for Retained {
    fn drop(&mut self) {
        unsafe { crustacean_database_release(self.0.as_ptr()) };
    }
}

#[derive(Clone)]
pub struct FlowDatabase(Rc<Retained>);

impl FlowDatabase {
    pub unsafe fn retained(database: NonNull<RawDatabase>) -> Self {
        unsafe { crustacean_database_retain(database.as_ptr()) };
        Self(Rc::new(Retained(database)))
    }
}

impl Database for FlowDatabase {
    type Transaction = FlowTransaction;

    fn begin(&self, dialect: Dialect) -> FlowTransaction {
        let Retained(database) = self.0.as_ref();
        let begun = unsafe { crustacean_transaction_begin(database.as_ptr(), dialect) };
        FlowTransaction(Rc::new(Begun(begun)))
    }

    fn discard_unbound(&self) {
        unsafe { crustacean_transaction_discard_unbound() };
    }
}

struct Begun(*mut RawTransaction);

impl Drop for Begun {
    fn drop(&mut self) {
        unsafe { crustacean_transaction_end(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowTransaction(Rc<Begun>);

impl FlowTransaction {
    fn raw(&self) -> *mut RawTransaction {
        self.0.0
    }
}

struct Fetched(*mut RawRows);

impl From<Fetched> for Rows {
    fn from(fetched: Fetched) -> Self {
        let rows = (0..unsafe { crustacean_rows_count(fetched.0) })
            .map(|index| unsafe {
                let row = crustacean_rows_at(fetched.0, index);
                Row {
                    key: row.key.to_bytes(),
                    value: row.value.to_bytes(),
                }
            })
            .collect();
        match unsafe { crustacean_rows_more(fetched.0) } {
            0 => Self::Complete(rows),
            _ => Self::Limited(rows),
        }
    }
}

impl Drop for Fetched {
    fn drop(&mut self) {
        unsafe { crustacean_rows_drop(self.0) };
    }
}

pub fn scanned(operation: *mut RawOperation) -> Operation<Rows> {
    started(operation)
        .map_ok(|rows| Rows::from(Fetched(rows as *mut RawRows)))
        .boxed_local()
}

impl Transaction for FlowTransaction {
    fn claim(&self, privilege: Privilege) -> Result<(), Fault> {
        unsafe { crustacean_transaction_claim(self.raw(), privilege) }.finished()
    }

    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        sought(unsafe { crustacean_transaction_get(self.raw(), key.into()) })
            .map_ok(|value| value.map(Bytes::from))
            .boxed_local()
    }

    fn property(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        sought(unsafe { crustacean_transaction_property(self.raw(), key.into()) })
            .map_ok(|value| value.map(Bytes::from))
            .boxed_local()
    }

    fn scan(&self, range: &KeyRange, rows: usize) -> Operation<Rows> {
        scanned(unsafe { crustacean_transaction_scan(self.raw(), range.into(), rows as i32) })
    }

    fn read_version(&self) -> Operation<Version> {
        started(unsafe { crustacean_transaction_read_version(self.raw()) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn watch(&self, key: &[u8]) -> Operation<()> {
        finished(unsafe { crustacean_transaction_watch(self.raw(), key.into()) })
    }

    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        unsafe { crustacean_transaction_set(self.raw(), key.into(), value.into()) }.finished()
    }

    fn add(&self, key: &[u8], amount: i64) -> Result<(), Fault> {
        unsafe { crustacean_transaction_add(self.raw(), key.into(), amount) }.finished()
    }

    fn clear(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_transaction_clear(self.raw(), range.into()) }.finished()
    }

    fn guard_reads(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_transaction_guard_reads(self.raw(), range.into()) }.finished()
    }

    fn guard_writes(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_transaction_guard_writes(self.raw(), range.into()) }.finished()
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_transaction_commit(self.raw()) })
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_transaction_recover(self.raw(), fault.into()) })
    }

    fn reset(&self) -> Result<(), Fault> {
        unsafe { crustacean_transaction_reset(self.raw()) }.finished()
    }
}
