use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_core::{
    key::KeyRange,
    selector::{Anchor, KeySelector},
    version::Version,
};
use crustacean_runtime::{fault::Fault, host::Operation, priority::Priority};
use crustacean_shard_movement::{
    database::{Blank, Database, Dialect, Direction, Isolation, Privilege, Selection, Transaction},
    identity::Id,
    region_map::{Boundary, Rows},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawOperation, Text, finished, started},
    memory::{Items, Span},
};

pub type RawDatabase = c_void;
type RawRows = c_void;

#[repr(C)]
pub struct RawTransaction {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawRow {
    key: Items<u8>,
    value: Items<u8>,
}

#[repr(C)]
struct RawSelector {
    key: Items<u8>,
    after: i32,
    offset: i32,
}

#[repr(C)]
struct RawSelection {
    begin: RawSelector,
    end: RawSelector,
    rows: i32,
    bytes: i32,
    least_rows: i32,
    isolation: Isolation,
    direction: Direction,
}

unsafe extern "C-unwind" {
    fn crustacean_database_retain(database: *mut RawDatabase);
    fn crustacean_database_release(database: *mut RawDatabase);
    fn crustacean_move_transaction_begin(
        database: *mut RawDatabase,
        dialect: Dialect,
    ) -> *mut RawTransaction;
    fn crustacean_move_transaction_direct(transaction: *mut RawTransaction) -> *mut RawTransaction;
    fn crustacean_blank_spend(blank: Blank);
    fn crustacean_move_transaction_end(transaction: *mut RawTransaction);
    fn crustacean_move_transaction_end_span(transaction: *mut RawTransaction);
    fn crustacean_move_transaction_claim(transaction: *mut RawTransaction, privilege: Privilege);
    fn crustacean_move_transaction_hurry(transaction: *mut RawTransaction, priority: i32);
    fn crustacean_move_transaction_trace(transaction: *mut RawTransaction, id: Id);
    fn crustacean_move_transaction_get(
        transaction: *mut RawTransaction,
        key: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_move_transaction_select(
        transaction: *mut RawTransaction,
        selection: *const RawSelection,
    ) -> *mut RawOperation;
    fn crustacean_move_transaction_properties(
        transaction: *mut RawTransaction,
        selection: *const RawSelection,
    ) -> *mut RawOperation;
    fn crustacean_move_transaction_read_version(
        transaction: *mut RawTransaction,
    ) -> *mut RawOperation;
    fn crustacean_move_transaction_set(
        transaction: *mut RawTransaction,
        key: Items<u8>,
        value: Items<u8>,
    );
    fn crustacean_move_transaction_clear(transaction: *mut RawTransaction, span: Span);
    fn crustacean_move_transaction_guard_reads(transaction: *mut RawTransaction, span: Span);
    fn crustacean_move_transaction_guard_writes(transaction: *mut RawTransaction, span: Span);
    fn crustacean_move_transaction_conflict(transaction: *mut RawTransaction);
    fn crustacean_move_transaction_commit(transaction: *mut RawTransaction) -> *mut RawOperation;
    fn crustacean_move_transaction_committed(transaction: *mut RawTransaction) -> i64;
    fn crustacean_move_transaction_recover(
        transaction: *mut RawTransaction,
        outcome: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_move_transaction_reset(transaction: *mut RawTransaction);
    fn crustacean_move_transaction_watch(
        transaction: *mut RawTransaction,
        key: Items<u8>,
    ) -> *mut RawOperation;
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
    pub unsafe fn received(database: NonNull<RawDatabase>) -> Self {
        Self(Rc::new(Retained(database)))
    }

    pub unsafe fn retained(database: NonNull<RawDatabase>) -> Self {
        unsafe { crustacean_database_retain(database.as_ptr()) };
        Self(Rc::new(Retained(database)))
    }
}

impl Database for FlowDatabase {
    type Transaction = FlowTransaction;

    fn begin(&self, dialect: Dialect) -> FlowTransaction {
        let Retained(database) = self.0.as_ref();
        FlowTransaction::received(unsafe {
            crustacean_move_transaction_begin(database.as_ptr(), dialect)
        })
    }

    fn begin_untraced(&self, dialect: Dialect) -> FlowTransaction {
        self.begin(dialect).untraced()
    }

    fn spend(&self, blank: Blank) {
        unsafe { crustacean_blank_spend(blank) };
    }
}

struct Begun {
    raw: *mut RawTransaction,
    _above: Option<Rc<Begun>>,
}

impl Drop for Begun {
    fn drop(&mut self) {
        unsafe { crustacean_move_transaction_end(self.raw) };
    }
}

#[derive(Clone)]
pub struct FlowTransaction(Rc<Begun>);

impl FlowTransaction {
    pub fn received(raw: *mut RawTransaction) -> Self {
        Self(Rc::new(Begun { raw, _above: None }))
    }

    pub fn raw(&self) -> *mut RawTransaction {
        self.0.raw
    }

    fn untraced(self) -> Self {
        unsafe { crustacean_move_transaction_end_span(self.raw()) };
        self
    }
}

struct Fetched(*mut RawRows);

impl From<Fetched> for Rows {
    fn from(fetched: Fetched) -> Self {
        let rows = (0..unsafe { crustacean_rows_count(fetched.0) })
            .map(|index| unsafe {
                let row = crustacean_rows_at(fetched.0, index);
                Boundary {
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

impl From<&Selection> for RawSelection {
    fn from(selection: &Selection) -> Self {
        Self {
            begin: RawSelector::from(&selection.begin),
            end: RawSelector::from(&selection.end),
            rows: selection.rows.unwrap_or_default(),
            bytes: selection.bytes.unwrap_or(-1),
            least_rows: selection.bytes.map_or(1, |_| 2),
            isolation: selection.isolation,
            direction: selection.direction,
        }
    }
}

pub fn text(text: *mut c_void) -> Bytes {
    Text::received(text).to_vec().into()
}

impl Transaction for FlowTransaction {
    fn direct(&self) -> Self {
        Self(Rc::new(Begun {
            raw: unsafe { crustacean_move_transaction_direct(self.raw()) },
            _above: Some(self.0.clone()),
        }))
    }

    fn claim(&self, privilege: Privilege) {
        unsafe { crustacean_move_transaction_claim(self.raw(), privilege) };
    }

    fn hurry(&self, priority: Priority) {
        unsafe { crustacean_move_transaction_hurry(self.raw(), priority.0) };
    }

    fn trace(&self, id: Id) {
        unsafe { crustacean_move_transaction_trace(self.raw(), id) };
    }

    fn get(&self, key: &Bytes) -> Operation<Option<Bytes>> {
        started(unsafe { crustacean_move_transaction_get(self.raw(), Items::from(key.as_ref())) })
            .map_ok(|value| (value != 0).then(|| text(value as *mut c_void)))
            .boxed_local()
    }

    fn select(&self, selection: &Selection) -> Operation<Rows> {
        let selection = RawSelection::from(selection);
        started(unsafe { crustacean_move_transaction_select(self.raw(), &selection) })
            .map_ok(|rows| Rows::from(Fetched(rows as *mut RawRows)))
            .boxed_local()
    }

    fn properties(&self, selection: &Selection) -> Operation<Rows> {
        let selection = RawSelection::from(selection);
        started(unsafe { crustacean_move_transaction_properties(self.raw(), &selection) })
            .map_ok(|rows| Rows::from(Fetched(rows as *mut RawRows)))
            .boxed_local()
    }

    fn read_version(&self) -> Operation<Version> {
        started(unsafe { crustacean_move_transaction_read_version(self.raw()) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn set(&self, key: &Bytes, value: &Bytes) {
        let (key, value) = (Items::from(key.as_ref()), Items::from(value.as_ref()));
        unsafe { crustacean_move_transaction_set(self.raw(), key, value) };
    }

    fn clear(&self, range: &KeyRange) {
        unsafe { crustacean_move_transaction_clear(self.raw(), Span::from(range)) };
    }

    fn guard_reads(&self, range: &KeyRange) {
        unsafe { crustacean_move_transaction_guard_reads(self.raw(), Span::from(range)) };
    }

    fn guard_writes(&self, range: &KeyRange) {
        unsafe { crustacean_move_transaction_guard_writes(self.raw(), Span::from(range)) };
    }

    fn conflict_with_itself(&self) {
        unsafe { crustacean_move_transaction_conflict(self.raw()) };
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_move_transaction_commit(self.raw()) })
    }

    fn committed_version(&self) -> Version {
        Version(unsafe { crustacean_move_transaction_committed(self.raw()) })
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_move_transaction_recover(self.raw(), Outcome::from(fault)) })
    }

    fn reset(&self) {
        unsafe { crustacean_move_transaction_reset(self.raw()) };
    }

    fn watch(&self, key: &Bytes) -> Operation<()> {
        finished(unsafe {
            crustacean_move_transaction_watch(self.raw(), Items::from(key.as_ref()))
        })
    }
}
