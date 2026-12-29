use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Isolation, Privilege, Row, Rows, Selection, Transaction},
    uid::Uid,
};
use crustacean_console::{desk::Draft, switches::Chosen};
use crustacean_core::{
    key::KeyRange,
    protocol::Direction,
    selector::{Anchor, KeySelector},
    version::Version,
};
use crustacean_management::idempotency::Estimating;
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_telemetry::logbook::Appending;
use crustacean_tenancy::deed::{Candour, Deed, Deferred};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawOperation, fetched, finished, sought, started},
    host::FlowHost,
    memory::{Items, Span},
};

pub type RawDatabase = c_void;
pub type RawTransaction = c_void;
type RawRows = c_void;
type RawDeferred = c_void;
type RawDeferredRows = c_void;

#[repr(C)]
pub struct RawRow {
    key: Items<u8>,
    value: Items<u8>,
}

impl From<&Row> for RawRow {
    fn from(row: &Row) -> Self {
        Self {
            key: Items::from(row.key.as_ref()),
            value: Items::from(row.value.as_ref()),
        }
    }
}

impl From<&RawRow> for Row {
    fn from(row: &RawRow) -> Self {
        Self {
            key: unsafe { row.key.to_bytes() },
            value: unsafe { row.value.to_bytes() },
        }
    }
}

#[repr(C)]
struct OperationPair {
    first: *mut RawOperation,
    second: *mut RawOperation,
}

#[repr(C)]
struct RawSelector {
    key: Items<u8>,
    after: i32,
    offset: i32,
}

impl From<&KeySelector> for RawSelector {
    fn from(selector: &KeySelector) -> Self {
        Self {
            key: Items::from(selector.key.as_ref()),
            after: match selector.anchor {
                Anchor::BeforeKey => 0,
                Anchor::AfterKey => 1,
            },
            offset: selector.offset,
        }
    }
}

const UNLIMITED: i32 = -1;

#[repr(C)]
struct RawSelection {
    begin: RawSelector,
    end: RawSelector,
    rows: i32,
    bytes: i32,
    least_rows: i32,
    isolation: Isolation,
    reverse: i32,
}

impl From<&Selection> for RawSelection {
    fn from(selection: &Selection) -> Self {
        Self {
            begin: RawSelector::from(&selection.begin),
            end: RawSelector::from(&selection.end),
            rows: selection.rows.unwrap_or(UNLIMITED),
            bytes: selection.bytes.unwrap_or(UNLIMITED),
            least_rows: selection.least_rows,
            isolation: selection.isolation,
            reverse: match selection.direction {
                Direction::Forward => 0,
                Direction::Reverse => 1,
            },
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_database_retain(database: *mut RawDatabase);
    fn crustacean_database_release(database: *mut RawDatabase);
    fn crustacean_transaction_begin(
        database: *mut RawDatabase,
        dialect: Dialect,
    ) -> *mut RawTransaction;
    fn crustacean_transaction_discard_unbound(dialect: Dialect);
    fn crustacean_transaction_end(transaction: *mut RawTransaction);
    fn crustacean_transaction_end_span(transaction: *mut RawTransaction);
    fn crustacean_transaction_claim(
        transaction: *mut RawTransaction,
        privilege: Privilege,
    ) -> Outcome;
    fn crustacean_transaction_choose(
        transaction: *mut RawTransaction,
        option: i32,
        value: *const Items<u8>,
    ) -> Outcome;
    fn crustacean_transaction_erase(transaction: *mut RawTransaction, key: Items<u8>) -> Outcome;
    fn crustacean_transaction_trace(transaction: *mut RawTransaction, id: Uid) -> Outcome;
    fn crustacean_transaction_get(
        transaction: *mut RawTransaction,
        key: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_transaction_property(
        transaction: *mut RawTransaction,
        key: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_transaction_glance(
        transaction: *mut RawTransaction,
        key: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_transaction_scan(
        transaction: *mut RawTransaction,
        span: Span,
        rows: i32,
    ) -> *mut RawOperation;
    fn crustacean_transaction_properties(
        transaction: *mut RawTransaction,
        span: Span,
        rows: i32,
    ) -> *mut RawOperation;
    fn crustacean_transaction_paired_properties(
        transaction: *mut RawTransaction,
        first: Span,
        second: Span,
        rows: i32,
    ) -> OperationPair;
    fn crustacean_transaction_select(
        transaction: *mut RawTransaction,
        selection: *const RawSelection,
    ) -> *mut RawOperation;
    fn crustacean_transaction_select_properties(
        transaction: *mut RawTransaction,
        selection: *const RawSelection,
    ) -> *mut RawOperation;
    fn crustacean_transaction_resolve(
        transaction: *mut RawTransaction,
        selector: RawSelector,
        isolation: Isolation,
    ) -> *mut RawOperation;
    fn crustacean_transaction_estimate(
        transaction: *mut RawTransaction,
        range: Span,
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
    fn crustacean_transaction_stamp(
        transaction: *mut RawTransaction,
        key: Items<u8>,
        value: Items<u8>,
    ) -> Outcome;
    fn crustacean_transaction_append(
        transaction: *mut RawTransaction,
        key: Items<u8>,
        value: Items<u8>,
    ) -> Outcome;
    fn crustacean_transaction_clear(transaction: *mut RawTransaction, span: Span) -> Outcome;
    fn crustacean_transaction_guard_reads(transaction: *mut RawTransaction, span: Span) -> Outcome;
    fn crustacean_transaction_guard_writes(transaction: *mut RawTransaction, span: Span)
    -> Outcome;
    fn crustacean_transaction_commit(transaction: *mut RawTransaction) -> *mut RawOperation;
    fn crustacean_transaction_commit_with(
        transaction: *mut RawTransaction,
        candour: Candour,
    ) -> *mut RawOperation;
    fn crustacean_transaction_defer(
        transaction: *mut RawTransaction,
        key: Items<u8>,
    ) -> *mut RawDeferred;
    fn crustacean_deferred_claim(deferred: *mut RawDeferred) -> *mut RawOperation;
    fn crustacean_deferred_drop(deferred: *mut RawDeferred);
    fn crustacean_transaction_defer_rows(
        transaction: *mut RawTransaction,
        span: Span,
        rows: i32,
    ) -> *mut RawDeferredRows;
    fn crustacean_deferred_rows_claim(deferred: *mut RawDeferredRows) -> *mut RawOperation;
    fn crustacean_deferred_rows_drop(deferred: *mut RawDeferredRows);
    fn crustacean_transaction_committed_version(transaction: *mut RawTransaction) -> i64;
    fn crustacean_transaction_recover(
        transaction: *mut RawTransaction,
        outcome: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_transaction_reset(transaction: *mut RawTransaction) -> Outcome;
    fn crustacean_transaction_renew(transaction: *mut RawTransaction) -> Outcome;
    fn crustacean_rows_count(rows: *const RawRows) -> usize;
    fn crustacean_rows_more(rows: *const RawRows) -> i32;
    fn crustacean_rows_at(rows: *const RawRows, index: usize) -> RawRow;
    fn crustacean_rows_drop(rows: *mut RawRows);
}

pub fn discard_unbound(dialect: Dialect) {
    unsafe { crustacean_transaction_discard_unbound(dialect) };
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
        unsafe { Self::adopted(database) }
    }

    pub unsafe fn adopted(database: NonNull<RawDatabase>) -> Self {
        Self(Rc::new(Retained(database)))
    }

    pub fn raw(&self) -> *mut RawDatabase {
        self.0.0.as_ptr()
    }
}

impl Database for FlowDatabase {
    type Transaction = FlowTransaction;

    fn begin(&self, dialect: Dialect) -> FlowTransaction {
        let begun = unsafe { crustacean_transaction_begin(self.raw(), dialect) };
        FlowTransaction::received(begun)
    }

    fn begin_untraced(&self, dialect: Dialect) -> FlowTransaction {
        self.begin(dialect).untraced()
    }

    fn discard_unbound(&self, dialect: Dialect) {
        discard_unbound(dialect);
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
    pub fn received(begun: *mut RawTransaction) -> Self {
        Self(Rc::new(Begun(begun)))
    }

    pub fn raw(&self) -> *mut RawTransaction {
        self.0.0
    }

    pub fn untraced(self) -> Self {
        unsafe { crustacean_transaction_end_span(self.raw()) };
        self
    }

    pub fn trace(&self, id: Uid) -> Result<(), Fault> {
        unsafe { crustacean_transaction_trace(self.raw(), id) }.finished()
    }
}

impl Appending for FlowTransaction {
    fn append_if_fits(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        unsafe { crustacean_transaction_append(self.raw(), key.into(), value.into()) }.finished()
    }
}

impl Estimating for FlowTransaction {
    fn estimated_bytes(&self, range: &KeyRange) -> Operation<i64> {
        started(unsafe { crustacean_transaction_estimate(self.raw(), range.into()) })
            .map_ok(|bytes| bytes as i64)
            .boxed_local()
    }
}

struct Unclaimed(*mut RawDeferred);

impl Unclaimed {
    fn claim(self) -> Operation<Option<Bytes>> {
        sought(unsafe { crustacean_deferred_claim(self.0) })
            .map_ok(|value| value.map(Bytes::from))
            .boxed_local()
    }
}

impl Drop for Unclaimed {
    fn drop(&mut self) {
        unsafe { crustacean_deferred_drop(self.0) };
    }
}

struct UnclaimedRows(*mut RawDeferredRows);

impl UnclaimedRows {
    fn claim(self) -> Operation<Rows> {
        scanned(unsafe { crustacean_deferred_rows_claim(self.0) })
    }
}

impl Drop for UnclaimedRows {
    fn drop(&mut self) {
        unsafe { crustacean_deferred_rows_drop(self.0) };
    }
}

impl Deed for FlowTransaction {
    fn span(&self, begin: Bytes, end: Bytes) -> Result<KeyRange, Fault> {
        KeyRange::new(begin.clone(), end.clone()).map_err(|code| {
            let inverted = Event::info(c"InvertedRange").by(Reporter::Nobody);
            let inverted = inverted.detail(c"Begin", &begin).detail(c"End", &end);
            FlowHost { id: [0; 2] }.report(inverted);
            Fault::genuine(code)
        })
    }

    fn defer(&self, key: &[u8]) -> Deferred<Option<Bytes>> {
        let deferred = unsafe { crustacean_transaction_defer(self.raw(), key.into()) };
        let unclaimed = Unclaimed(deferred);
        Box::new(move || unclaimed.claim())
    }

    fn defer_rows(&self, range: &KeyRange, rows: usize) -> Deferred<Rows> {
        let deferred =
            unsafe { crustacean_transaction_defer_rows(self.raw(), range.into(), rows as i32) };
        let unclaimed = UnclaimedRows(deferred);
        Box::new(move || unclaimed.claim())
    }

    fn erase(&self, key: &[u8]) -> Result<(), Fault> {
        unsafe { crustacean_transaction_erase(self.raw(), key.into()) }.finished()
    }

    fn commit_with(&self, candour: Candour) -> Operation<()> {
        finished(unsafe { crustacean_transaction_commit_with(self.raw(), candour) })
    }
}

impl Draft for FlowTransaction {
    fn choose(&self, chosen: &Chosen) -> Result<(), Fault> {
        let value = chosen.value.as_ref().map(|value| Items::from(&value[..]));
        let value = value.as_ref().map_or(std::ptr::null(), std::ptr::from_ref);
        unsafe { crustacean_transaction_choose(self.raw(), chosen.code, value) }.finished()
    }

    fn erase(&self, key: &[u8]) -> Result<(), Fault> {
        Deed::erase(self, key)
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

    fn glance(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        sought(unsafe { crustacean_transaction_glance(self.raw(), key.into()) })
            .map_ok(|value| value.map(Bytes::from))
            .boxed_local()
    }

    fn scan(&self, range: &KeyRange, rows: usize) -> Operation<Rows> {
        scanned(unsafe { crustacean_transaction_scan(self.raw(), range.into(), rows as i32) })
    }

    fn properties(&self, range: &KeyRange, rows: usize) -> Operation<Rows> {
        scanned(unsafe { crustacean_transaction_properties(self.raw(), range.into(), rows as i32) })
    }

    fn paired_properties(&self, ranges: &[KeyRange; 2], rows: usize) -> [Operation<Rows>; 2] {
        let [first, second] = ranges.each_ref().map(Span::from);
        let started = unsafe {
            crustacean_transaction_paired_properties(self.raw(), first, second, rows as i32)
        };
        [started.first, started.second].map(scanned)
    }

    fn select(&self, selection: &Selection) -> Operation<Rows> {
        let selection = RawSelection::from(selection);
        scanned(unsafe { crustacean_transaction_select(self.raw(), &selection) })
    }

    fn select_properties(&self, selection: &Selection) -> Operation<Rows> {
        let selection = RawSelection::from(selection);
        scanned(unsafe { crustacean_transaction_select_properties(self.raw(), &selection) })
    }

    fn follow(&self, id: Uid) -> Result<(), Fault> {
        self.trace(id)
    }

    fn resolve(&self, selector: &KeySelector, isolation: Isolation) -> Operation<Bytes> {
        fetched(unsafe { crustacean_transaction_resolve(self.raw(), selector.into(), isolation) })
            .map_ok(Bytes::from)
            .boxed_local()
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

    fn stamp(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        unsafe { crustacean_transaction_stamp(self.raw(), key.into(), value.into()) }.finished()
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

    fn committed_version(&self) -> Version {
        Version(unsafe { crustacean_transaction_committed_version(self.raw()) })
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_transaction_recover(self.raw(), fault.into()) })
    }

    fn reset(&self) -> Result<(), Fault> {
        unsafe { crustacean_transaction_reset(self.raw()) }.finished()
    }

    fn renew(&self) -> Result<(), Fault> {
        unsafe { crustacean_transaction_renew(self.raw()) }.finished()
    }
}
