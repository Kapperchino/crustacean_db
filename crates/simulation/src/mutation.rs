use crustacean_commit_proxy::{change::Change, stamp};
use crustacean_core::{
    interval::Interval,
    version::{Version, Versionstamp},
};
use crustacean_exported::exported;
use crustacean_native_client::commit::Operands;

const SET: u8 = 0;
const CLEAR: u8 = 1;
const STAMP_KEY: u8 = 14;

#[derive(Clone, Copy)]
#[repr(C, packed(4))]
pub struct RawText {
    first: *const u8,
    length: i32,
}

impl RawText {
    pub unsafe fn as_slice<'a>(&self) -> &'a [u8] {
        match usize::try_from(self.length).expect("text has a length") {
            0 => &[],
            length => unsafe { std::slice::from_raw_parts(self.first, length) },
        }
    }
}

impl From<&[u8]> for RawText {
    fn from(text: &[u8]) -> Self {
        Self {
            first: text.as_ptr(),
            length: i32::try_from(text.len()).expect("text fits a mutation"),
        }
    }
}

#[repr(C)]
pub struct RawRange {
    begin: RawText,
    end: RawText,
}

impl RawRange {
    pub unsafe fn as_interval<'a>(&self) -> Interval<'a> {
        let (begin, end) = unsafe { (self.begin.as_slice(), self.end.as_slice()) };
        Interval::new(begin, end).expect("ranges are ordered")
    }
}

#[repr(C)]
pub struct RawMutation {
    kind: u8,
    first: RawText,
    second: RawText,
    checksums: [u32; 4],
}

impl From<&crustacean_backup::change::Change> for RawMutation {
    fn from(change: &crustacean_backup::change::Change) -> Self {
        Self {
            kind: change.kind.0,
            first: change.first.as_ref().into(),
            second: change.second.as_ref().into(),
            checksums: [0; 4],
        }
    }
}

impl RawMutation {
    pub fn set(key: &[u8], value: &[u8]) -> Self {
        Self {
            kind: SET,
            first: key.into(),
            second: value.into(),
            checksums: [0; 4],
        }
    }

    pub unsafe fn as_operands<'a>(&self) -> Operands<'a> {
        Operands {
            kind: self.kind,
            first: unsafe { self.first.as_slice() },
            second: unsafe { self.second.as_slice() },
        }
    }

    pub unsafe fn as_change<'a>(&self) -> Change<'a> {
        let (key, operand) = unsafe { (self.first.as_slice(), self.second.as_slice()) };
        match self.kind {
            SET => Change::Set {
                key,
                value: operand,
            },
            CLEAR => Change::clear(key, operand),
            STAMP_KEY => Change::StampKey {
                key,
                value: operand,
            },
            2 | 6..=9 | 12..=20 => Change::Update { key, operand },
            _ => Change::Other { key },
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_stamp(
    text: *mut u8,
    length: usize,
    version: i64,
    batch: u16,
) -> usize {
    let stamp = Versionstamp {
        version: Version(version),
        batch,
    };
    match length {
        0 => 0,
        _ => stamp::fill(
            unsafe { std::slice::from_raw_parts_mut(text, length) },
            stamp,
        ),
    }
}
