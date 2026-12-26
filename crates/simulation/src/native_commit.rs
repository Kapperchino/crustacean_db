use crustacean_exported::exported;
use crustacean_native_client::{
    commit::{Placed, TenantSpace, first_overlap},
    write_check::{Content, expected},
};

use crate::{
    memory::{Collector, Items},
    mutation::{RawMutation, RawRange},
};

#[repr(C)]
pub struct RawPlaced {
    first: Items<u8>,
    second: Items<u8>,
}

impl From<&Placed<'_>> for RawPlaced {
    fn from(placed: &Placed<'_>) -> Self {
        Self {
            first: Items::from(placed.first.as_ref()),
            second: Items::from(placed.second.as_ref()),
        }
    }
}

#[repr(C)]
pub struct RawExpected {
    begin: Items<u8>,
    end: Items<u8>,
    value: Items<u8>,
    cleared: i32,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_commit_overlap(
    writes: Items<RawRange>,
    reads: Items<RawRange>,
) -> Items<u8> {
    let intervals = |ranges: &Items<RawRange>| {
        unsafe { ranges.as_slice() }
            .iter()
            .map(|range| unsafe { range.as_interval() })
            .collect::<Vec<_>>()
    };
    Items::from(first_overlap(&intervals(&writes), &intervals(&reads)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_commit_place_mutations(
    prefix: Items<u8>,
    mutations: Items<RawMutation>,
    receiver: Collector<RawPlaced>,
) {
    let space = TenantSpace(unsafe { prefix.as_slice() });
    for mutation in unsafe { mutations.as_slice() } {
        let placed = space.mutation(unsafe { mutation.as_operands() });
        receiver.extend([RawPlaced::from(&placed)]);
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_commit_place_conflicts(
    prefix: Items<u8>,
    ranges: Items<RawRange>,
    receiver: Collector<RawPlaced>,
) {
    let space = TenantSpace(unsafe { prefix.as_slice() });
    for range in unsafe { ranges.as_slice() } {
        let placed = space.conflict(unsafe { range.as_interval() });
        receiver.extend([RawPlaced::from(&placed)]);
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_commit_reported(
    prefix: Items<u8>,
    key: Items<u8>,
    receiver: Collector<Items<u8>>,
) {
    let space = TenantSpace(unsafe { prefix.as_slice() });
    let key = space.reported(unsafe { key.as_slice() });
    receiver.extend([Items::from(key.as_slice())]);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_commit_expected(
    mutations: Items<RawMutation>,
    receiver: Collector<RawExpected>,
) {
    let mutations = unsafe { mutations.as_slice() }
        .iter()
        .map(|mutation| unsafe { mutation.as_operands() });
    for piece in expected(mutations) {
        let (value, cleared): (&[u8], _) = match piece.content {
            Content::Value(value) => (value, 0),
            Content::Nothing => (&[], 1),
        };
        receiver.extend([RawExpected {
            begin: Items::from(piece.begin.as_slice()),
            end: Items::from(piece.end.as_slice()),
            value: Items::from(value),
            cleared,
        }]);
    }
}
