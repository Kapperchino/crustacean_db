use std::ffi::c_void;

use crustacean_core::{
    conflict::{Claims, ConflictHistory, Verdict, Window},
    version::Version,
};
use crustacean_exported::exported;

use crate::memory::{Items, Span};

#[repr(C)]
pub struct Transaction {
    read_version: i64,
    reads: Items<Span>,
    writes: Items<Span>,
}

impl Transaction {
    unsafe fn claims(&self) -> Claims<'_> {
        Claims {
            read_version: Version(self.read_version),
            reads: unsafe { self.reads.intervals() },
            writes: unsafe { self.writes.intervals() },
        }
    }
}

#[repr(C)]
pub struct Observer {
    context: *mut c_void,
    committed: extern "C-unwind" fn(*mut c_void, usize),
    too_old: extern "C-unwind" fn(*mut c_void, usize),
    conflicted: extern "C-unwind" fn(*mut c_void, usize, usize),
}

impl Observer {
    fn observe(&self, transaction: usize, verdict: &Verdict) {
        match verdict {
            Verdict::Commit => (self.committed)(self.context, transaction),
            Verdict::TooOld => (self.too_old)(self.context, transaction),
            Verdict::Conflict(reads) => reads
                .iter()
                .for_each(|read| (self.conflicted)(self.context, transaction, *read)),
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_conflicts_create() -> *mut ConflictHistory {
    Box::into_raw(Box::new(ConflictHistory::starting_at(Version(i64::MIN))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_conflicts_destroy(history: *mut ConflictHistory) {
    drop(unsafe { Box::from_raw(history) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_conflicts_count(
    history: *const ConflictHistory,
) -> usize {
    unsafe { &*history }.boundaries()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_conflicts_resolve(
    history: *mut ConflictHistory,
    version: i64,
    horizon: i64,
    batch: Items<Transaction>,
    observer: Observer,
) {
    let window = Window {
        horizon: Version(horizon),
        version: Version(version),
    };
    let claims: Vec<Claims> = unsafe { batch.as_slice() }
        .iter()
        .map(|transaction| unsafe { transaction.claims() })
        .collect();
    unsafe { &mut *history }
        .resolve(window, &claims)
        .iter()
        .enumerate()
        .for_each(|(transaction, verdict)| observer.observe(transaction, verdict));
}
