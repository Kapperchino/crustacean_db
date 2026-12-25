use std::{
    cell::Cell,
    ffi::{c_char, c_void},
};

use bytes::Bytes;
use crustacean_backup::database;
use crustacean_core::key::KeyRange;
use crustacean_log::storage::{Deadline, Storage};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage::table::{Limits, Row};
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::{
    flow::{Outcome, RawOperation, Text, finished, started},
    memory::{Items, Span},
};

#[repr(C)]
pub struct RawRow {
    key: Items<u8>,
    value: Items<u8>,
}

impl From<&database::Row> for RawRow {
    fn from(row: &database::Row) -> Self {
        Self {
            key: Items::from(row.key.as_ref()),
            value: Items::from(row.value.as_ref()),
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_rows_set(store: *mut c_void, key: Items<u8>, value: Items<u8>) -> Outcome;
    fn crustacean_rows_clear(store: *mut c_void, range: Span) -> Outcome;
    fn crustacean_rows_commit(store: *mut c_void) -> *mut RawOperation;
    fn crustacean_rows_commit_within(
        store: *mut c_void,
        seconds: f64,
        activity: *const c_char,
    ) -> *mut RawOperation;
    fn crustacean_rows_read(store: *mut c_void, key: Items<u8>) -> *mut RawOperation;
    fn crustacean_rows_scan(
        store: *mut c_void,
        range: Span,
        rows: i32,
        bytes: i32,
    ) -> *mut RawOperation;
}

fn found(operation: *mut RawOperation) -> Operation<Vec<Row>> {
    started(operation)
        .map_ok(|text| {
            let text = Text::received(text as *mut c_void);
            unsafe { text.unpacked::<RawRow>() }
                .map(|row| Row {
                    key: unsafe { row.key.to_bytes() },
                    value: unsafe { row.value.to_bytes() },
                })
                .collect()
        })
        .boxed_local()
}

pub struct FlowRows {
    store: *mut c_void,
    refused: Cell<Option<Fault>>,
}

impl FlowRows {
    pub fn new(store: *mut c_void) -> Self {
        Self {
            store,
            refused: Cell::new(None),
        }
    }

    fn note(&self, written: Outcome) {
        self.refused
            .set(self.refused.get().or(written.result().err()));
    }

    fn commit_unless_refused(&self, commit: impl FnOnce() -> *mut RawOperation) -> Operation<()> {
        match self.refused.get() {
            Some(fault) => ready(Err(fault)).boxed_local(),
            None => finished(commit()),
        }
    }
}

impl Storage for FlowRows {
    fn set(&self, key: &[u8], value: &[u8]) {
        self.note(unsafe { crustacean_rows_set(self.store, Items::from(key), Items::from(value)) });
    }

    fn clear(&self, range: &KeyRange) {
        self.note(unsafe { crustacean_rows_clear(self.store, Span::from(range)) });
    }

    fn commit(&self) -> Operation<()> {
        self.commit_unless_refused(|| unsafe { crustacean_rows_commit(self.store) })
    }

    fn commit_within(&self, deadline: Deadline) -> Operation<()> {
        self.commit_unless_refused(|| unsafe {
            crustacean_rows_commit_within(self.store, deadline.seconds, deadline.activity.as_ptr())
        })
    }

    fn read(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        found(unsafe { crustacean_rows_read(self.store, Items::from(key)) })
            .map_ok(|rows| rows.into_iter().next().map(|row| row.value))
            .boxed_local()
    }

    fn scan(&self, range: &KeyRange, limits: Limits) -> Operation<Vec<Row>> {
        let operation = unsafe {
            crustacean_rows_scan(
                self.store,
                Span::from(range),
                limits.rows as i32,
                limits.bytes as i32,
            )
        };
        found(operation)
    }
}
