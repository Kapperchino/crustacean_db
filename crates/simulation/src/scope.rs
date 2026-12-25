use crustacean_commit_proxy::scope::{Breach, Scope};
use crustacean_core::interval::Interval;
use crustacean_exported::exported;

use crate::{
    memory::{Items, Span},
    mutation::{RawMutation, RawRange},
};

const NONE: i32 = 0;
const KEY: i32 = 1;
const CLEAR_END: i32 = 2;
const STAMP: i32 = 3;
const READ: i32 = 4;
const WRITE: i32 = 5;

#[repr(C)]
pub struct RawBreach {
    kind: i32,
    offset: i32,
    keys: Span,
}

impl RawBreach {
    fn new(kind: i32, keys: Interval) -> Self {
        Self {
            kind,
            offset: 0,
            keys: keys.into(),
        }
    }

    fn at_key(kind: i32, key: &[u8]) -> Self {
        let keys = Interval::new(key, key).expect("a key does not precede itself");
        Self::new(kind, keys)
    }
}

impl From<Option<Breach<'_>>> for RawBreach {
    fn from(breach: Option<Breach>) -> Self {
        match breach {
            None => Self::at_key(NONE, &[]),
            Some(Breach::Key(key)) => Self::at_key(KEY, key),
            Some(Breach::ClearEnd(key)) => Self::at_key(CLEAR_END, key),
            Some(Breach::Stamp { key, offset }) => Self {
                offset,
                ..Self::at_key(STAMP, key)
            },
            Some(Breach::Read(keys)) => Self::new(READ, keys),
            Some(Breach::Write(keys)) => Self::new(WRITE, keys),
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_scope_breach(
    prefix: Items<u8>,
    mutations: Items<RawMutation>,
    reads: Items<RawRange>,
    writes: Items<RawRange>,
) -> RawBreach {
    let (mutations, reads, writes) =
        unsafe { (mutations.as_slice(), reads.as_slice(), writes.as_slice()) };
    let interval = |range: &RawRange| unsafe { range.as_interval() };
    Scope::new(unsafe { prefix.as_slice() })
        .breach(
            mutations
                .iter()
                .map(|mutation| unsafe { mutation.as_change() }),
            reads.iter().map(interval),
            writes.iter().map(interval),
        )
        .into()
}
