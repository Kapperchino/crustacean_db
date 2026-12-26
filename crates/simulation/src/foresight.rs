use crustacean_exported::exported;
use std::ffi::c_void;

use bytes::Bytes;
use crustacean_core::{atomic::AtomicOp, key::KeyRange, mutation::Mutation};
use crustacean_runtime::fault::Fault;
use crustacean_storage_server::{
    foresight::{Backing, ClearPolicy, Effect, Foresight, Wishes},
    window::Window,
};

use crate::{
    flow::Outcome,
    memory::{Items, Span},
};

pub fn operation(code: u8) -> Option<AtomicOp> {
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
        20 => Some(AtomicOp::CompareAndClear),
        _ => None,
    }
}

#[repr(C)]
pub struct RawMutation {
    first: Items<u8>,
    second: Items<u8>,
    code: u8,
}

pub(crate) enum Request {
    Known(Mutation),
    Unknown { key: Bytes, operand: Bytes },
    Inverted,
}

impl RawMutation {
    const SET: u8 = 0;
    const CLEAR_RANGE: u8 = 1;

    pub(crate) unsafe fn to_request(&self) -> Request {
        let (first, second) = unsafe { (self.first.to_bytes(), self.second.to_bytes()) };
        match (self.code, operation(self.code)) {
            (Self::SET, _) => Request::Known(Mutation::Set {
                key: first,
                value: second,
            }),
            (Self::CLEAR_RANGE, _) => KeyRange::new(first, second)
                .map_or(Request::Inverted, |range| {
                    Request::Known(Mutation::ClearRange(range))
                }),
            (_, Some(op)) => Request::Known(Mutation::Atomic {
                op,
                key: first,
                operand: second,
            }),
            (_, None) => Request::Unknown {
                key: first,
                operand: second,
            },
        }
    }
}

#[repr(C)]
pub struct RawGlimpse {
    key: Items<u8>,
    prefix: usize,
}

#[repr(C)]
pub struct RawReceiver {
    context: *mut c_void,
    set: extern "C-unwind" fn(*mut c_void, key: Items<u8>, value: Items<u8>),
    clear: extern "C-unwind" fn(*mut c_void, requested: Span, widened: Span),
}

impl RawReceiver {
    pub(crate) fn receive(&self, effect: &Effect) {
        match effect {
            Effect::Nothing => {}
            Effect::Set { key, value } => (self.set)(
                self.context,
                Items::from(key.as_ref()),
                Items::from(value.as_ref()),
            ),
            Effect::Clear { requested, widened } => {
                (self.clear)(self.context, Span::from(requested), Span::from(widened));
            }
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_wishes_open(
    widening: i32,
    longest_value: usize,
) -> *mut Wishes {
    let policy = match widening {
        0 => ClearPolicy::Exact,
        _ => ClearPolicy::Widening,
    };
    Box::into_raw(Box::new(Wishes::new(policy, longest_value)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_wishes_close(wishes: *mut Wishes) {
    drop(unsafe { Box::from_raw(wishes) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_wishes_expect(
    wishes: &mut Wishes,
    mutation: RawMutation,
) {
    match unsafe { mutation.to_request() } {
        Request::Known(mutation) => wishes.expect(&mutation),
        Request::Unknown { key, operand } => wishes.wish_for_value(key, operand.len()),
        Request::Inverted => {}
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_wishes_settle(wishes: *mut Wishes) -> *mut Foresight {
    let wishes = *unsafe { Box::from_raw(wishes) };
    Box::into_raw(Box::new(wishes.settle()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_foresight_close(foresight: *mut Foresight) {
    drop(unsafe { Box::from_raw(foresight) });
}

#[exported]
pub extern "C-unwind" fn crustacean_foresight_ends(foresight: &Foresight) -> usize {
    foresight.ends().len()
}

#[exported]
pub extern "C-unwind" fn crustacean_foresight_end(
    foresight: &Foresight,
    index: usize,
) -> Items<u8> {
    Items::from(foresight.ends()[index].as_ref())
}

#[exported]
pub extern "C-unwind" fn crustacean_foresight_glimpses(foresight: &Foresight) -> usize {
    foresight.glimpses().len()
}

#[exported]
pub extern "C-unwind" fn crustacean_foresight_glimpse(
    foresight: &Foresight,
    index: usize,
) -> RawGlimpse {
    let glimpse = &foresight.glimpses()[index];
    RawGlimpse {
        key: Items::from(glimpse.key.as_ref()),
        prefix: glimpse.prefix,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_foresight_learn_next_key(
    foresight: &mut Foresight,
    key: Items<u8>,
) {
    foresight.learn_next_key(unsafe { key.to_bytes() });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_foresight_learn_value(
    foresight: &mut Foresight,
    value: Option<&Items<u8>>,
) {
    foresight.learn_value(value.map(|value| unsafe { value.to_bytes() }));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_foresight_effect(
    foresight: &Foresight,
    window: &Window,
    mutation: RawMutation,
    trusted_end: Items<u8>,
    receiver: RawReceiver,
) -> Outcome {
    let effect = match unsafe { mutation.to_request() } {
        Request::Known(mutation) => {
            foresight.effect(mutation, window, &unsafe { trusted_end.to_bytes() })
        }
        Request::Unknown { key, operand } => foresight.unknown_effect(key, operand, window),
        Request::Inverted => Err(Fault::violated("a cleared range is ordered")),
    };
    Outcome::from(effect.map(|effect| receiver.receive(&effect)))
}
