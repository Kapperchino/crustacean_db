use std::ffi::c_void;

use crustacean_core::error::ErrorCode;
use crustacean_exported::exported;
use crustacean_native_client::wishes::{
    Grant, Parameter, Question, Refusal, Right, Standing, Wish,
};
use crustacean_runtime::fault::Fault;

use crate::{flow::Outcome, memory::Items};

#[repr(C)]
pub struct RawStanding {
    transaction: *mut c_void,
    holds: unsafe extern "C-unwind" fn(*mut c_void, Question) -> i32,
}

impl Standing for RawStanding {
    fn holds(&self, question: Question) -> bool {
        unsafe { (self.holds)(self.transaction, question) != 0 }
    }
}

#[repr(C)]
pub struct RawParameter {
    is_present: i32,
    value: Items<u8>,
}

impl RawParameter {
    pub unsafe fn parameter(&self) -> Parameter<'_> {
        Parameter((self.is_present != 0).then(|| unsafe { self.value.as_slice() }))
    }
}

#[repr(C)]
pub struct RawVerdict {
    grant: Grant,
    refusal: i32,
    outcome: Outcome,
}

const NOT_REFUSED: i32 = -1;

impl From<Result<Grant, Refusal>> for RawVerdict {
    fn from(verdict: Result<Grant, Refusal>) -> Self {
        match verdict {
            Ok(grant) => Self {
                grant,
                refusal: NOT_REFUSED,
                outcome: Ok(()).into(),
            },
            Err(refusal) => Self {
                grant: Right::Nothing.into(),
                refusal: refusal as i32,
                outcome: Fault::genuine(ErrorCode::from(refusal)).into(),
            },
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_wish_granted(
    option: i32,
    parameter: RawParameter,
    standing: RawStanding,
    largest_size: i64,
) -> RawVerdict {
    let parameter = unsafe { parameter.parameter() };
    Wish::from(option)
        .granted(parameter, &standing, largest_size)
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_wish_number(
    parameter: RawParameter,
    least: i64,
    most: i64,
) -> Outcome {
    let parameter = unsafe { parameter.parameter() };
    let number = parameter.number(least..=most);
    Outcome::from(
        number
            .map(|number| number as u64)
            .map_err(|refusal| Fault::genuine(refusal.into())),
    )
}
