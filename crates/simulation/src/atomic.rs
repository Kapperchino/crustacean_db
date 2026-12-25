use std::ffi::c_void;

use crustacean_core::atomic::AtomicOp;
use crustacean_exported::exported;

use crate::memory::Items;

fn operation(code: u8) -> Option<AtomicOp> {
    match code {
        2 => Some(AtomicOp::Add),
        6 => Some(AtomicOp::LegacyAnd),
        7 => Some(AtomicOp::Or),
        8 => Some(AtomicOp::Xor),
        9 => Some(AtomicOp::AppendIfFits),
        12 => Some(AtomicOp::Max),
        13 => Some(AtomicOp::LegacyMin),
        16 => Some(AtomicOp::ByteMin),
        17 => Some(AtomicOp::ByteMax),
        18 => Some(AtomicOp::Min),
        19 => Some(AtomicOp::And),
        _ => None,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_atomic_apply(
    code: u8,
    existing: Option<&Items<u8>>,
    operand: Items<u8>,
    context: *mut c_void,
    emit: extern "C-unwind" fn(*mut c_void, Items<u8>),
) {
    let existing = existing.map(|value| unsafe { value.to_bytes() });
    let value = operation(code)
        .expect("the storage server applies known operations")
        .apply(existing.as_ref(), &unsafe { operand.to_bytes() })
        .expect("these operations always leave a value");
    emit(context, Items::from(value.as_ref()));
}
