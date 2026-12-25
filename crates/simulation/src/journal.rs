use crustacean_exported::exported;
use std::ffi::c_void;

use crustacean_core::version::Version;
use crustacean_storage_server::{
    journal::{Journal, Page, Written},
    window::{Placement, Window},
};

use crate::memory::{Items, Span};

const ABSENT: i64 = -1;

#[repr(C)]
pub struct RawWritten {
    first: Items<u8>,
    second: Items<u8>,
    code: u8,
}

impl From<&Written> for RawWritten {
    fn from(written: &Written) -> Self {
        match written {
            Written::Set { key, value } => Self {
                first: Items::from(key.as_ref()),
                second: Items::from(value.as_ref()),
                code: 0,
            },
            Written::Clear(range) => Self {
                first: Items::from(range.begin().as_ref()),
                second: Items::from(range.end().as_ref()),
                code: 1,
            },
        }
    }
}

#[repr(C)]
pub struct RawRetired {
    writes: usize,
    payload: usize,
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_journal_create() -> *mut Journal {
    Box::into_raw(Box::new(Journal::default()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_journal_destroy(journal: *mut Journal) {
    drop(unsafe { Box::from_raw(journal) });
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_journal_open(
    journal: &mut Journal,
    version: i64,
) -> u32 {
    match journal.open(Version(version)) {
        Page::Continued => 0,
        Page::Fresh => 1,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_journal_set(
    journal: &mut Journal,
    version: i64,
    key: Items<u8>,
    value: Items<u8>,
) -> RawWritten {
    let (key, value) = unsafe { (key.as_slice(), value.as_slice()) };
    journal.set(Version(version), key, value).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_journal_clear(
    journal: &mut Journal,
    version: i64,
    span: Span,
) -> RawWritten {
    let (begin, end) = unsafe { (span.begin.as_slice(), span.end.as_slice()) };
    journal.clear(Version(version), begin, end).into()
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_journal_apply_last(
    journal: &Journal,
    window: &mut Window,
    version: i64,
) -> u32 {
    let written = journal
        .last_written(Version(version))
        .expect("a change is recorded before it is applied");
    match written.apply(window) {
        Placement::Beside => 0,
        Placement::Splitting => 1,
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_journal_first_version(journal: &Journal) -> i64 {
    journal
        .first_version()
        .map_or(ABSENT, |Version(version)| version)
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_journal_next_version(
    journal: &Journal,
    after: i64,
) -> i64 {
    journal
        .next_version(Version(after))
        .map_or(ABSENT, |Version(version)| version)
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_journal_read(
    journal: &Journal,
    version: i64,
    context: *mut c_void,
    receive: extern "C-unwind" fn(*mut c_void, RawWritten),
) {
    journal
        .written(Version(version))
        .iter()
        .for_each(|written| receive(context, written.into()));
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_journal_retire_first(
    journal: &mut Journal,
    window: &mut Window,
) -> RawRetired {
    let retired = journal.retire_first(window);
    RawRetired {
        writes: retired.writes,
        payload: retired.payload,
    }
}
