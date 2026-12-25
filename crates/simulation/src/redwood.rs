use crustacean_exported::exported;
use std::{cell::Cell, rc::Rc};

use crustacean_redwood_tree::{
    cursor::{Cursor, Placement, Seek},
    decoded::DecodeCache,
    record::Record,
    tree::{Bounds, Tree, TreeMut},
};

use crate::memory::Items;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
#[allow(dead_code)]
enum Contents {
    KeyOnly,
    KeyAndValue,
}

#[repr(C)]
pub struct RawRecord {
    key: Items<u8>,
    value: Items<u8>,
    contents: Contents,
}

impl RawRecord {
    unsafe fn as_record(&self) -> Record<'_> {
        let value = match self.contents {
            Contents::KeyOnly => None,
            Contents::KeyAndValue => Some(unsafe { self.value.as_slice() }),
        };
        Record {
            key: unsafe { self.key.as_slice() },
            value,
        }
    }
}

#[derive(Clone, Copy)]
#[repr(u32)]
#[allow(dead_code)]
pub enum RawSeek {
    LessThan,
    AtMost,
    GreaterThan,
    AtLeast,
}

impl From<RawSeek> for Seek {
    fn from(seek: RawSeek) -> Self {
        match seek {
            RawSeek::LessThan => Self::LessThan,
            RawSeek::AtMost => Self::AtMost,
            RawSeek::GreaterThan => Self::GreaterThan,
            RawSeek::AtLeast => Self::AtLeast,
        }
    }
}

#[repr(C)]
pub struct Region {
    first: *mut u8,
    count: usize,
}

impl Region {
    unsafe fn tree(&mut self) -> TreeMut<'_> {
        TreeMut::new(unsafe { self.bytes() })
    }

    unsafe fn bytes(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.first, self.count) }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_redwood_build(
    mut space: Region,
    records: Items<RawRecord>,
    lower: &RawRecord,
    upper: &RawRecord,
) -> usize {
    let (records, bounds) = unsafe {
        let records: Vec<_> = records
            .as_slice()
            .iter()
            .map(|record| record.as_record())
            .collect();
        let bounds = Bounds {
            lower: lower.as_record(),
            upper: upper.as_record(),
        };
        (records, bounds)
    };
    TreeMut::build(unsafe { space.bytes() }, &records, bounds)
        .map_or_else(|overflow| overflow.needed, |tree| tree.view().size())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_redwood_cursor_open(
    lower: &RawRecord,
    upper: &RawRecord,
    meter: &'static Cell<i64>,
) -> *mut Cursor {
    let cache = unsafe { DecodeCache::new(lower.as_record(), upper.as_record(), Some(meter)) };
    Box::into_raw(Box::new(Cursor::new(Rc::new(cache))))
}

#[exported]
pub extern "C-unwind" fn crustacean_redwood_cursor_clone(cursor: &Cursor) -> *mut Cursor {
    Box::into_raw(Box::new(cursor.clone()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_redwood_cursor_close(cursor: *mut Cursor) {
    drop(unsafe { Box::from_raw(cursor) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_redwood_cursor_insert(
    cursor: &Cursor,
    mut space: Region,
    record: &RawRecord,
    skipped: usize,
    max_height: usize,
) -> i32 {
    let placement =
        unsafe { cursor.insert(&mut space.tree(), record.as_record(), skipped, max_height) };
    match placement {
        Placement::Placed => 1,
        Placement::Refused => 0,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_redwood_cursor_erase(
    cursor: &mut Cursor,
    mut space: Region,
) {
    cursor.erase(&mut unsafe { space.tree() });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_redwood_cursor_seek(
    cursor: &mut Cursor,
    space: Items<u8>,
    seek: RawSeek,
    record: &RawRecord,
    skipped: usize,
) {
    unsafe {
        cursor.seek_to(
            Tree::new(space.as_slice()),
            seek.into(),
            record.as_record(),
            skipped,
        );
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_redwood_cursor_matches(
    cursor: &Cursor,
    space: Items<u8>,
    expected: Option<&RawRecord>,
) -> i32 {
    let item = cursor.item(Tree::new(unsafe { space.as_slice() }));
    let expected = expected.map(|record| unsafe { record.as_record() });
    i32::from(item.as_ref().map(|item| item.record()) == expected)
}
