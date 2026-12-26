use crustacean_core::error::ErrorCode;
use crustacean_exported::exported;
use crustacean_native_client::{
    admission::{Addressing, Atomic, Limits, Writer},
    multi_version::EnvironmentNumber,
    network_wishes::{NetworkGrant, Progress, Setup, Versions},
    own_wishes::{Denial, History, OwnGrant},
};
use crustacean_runtime::fault::Fault;

use crate::{
    flow::Outcome,
    memory::{Items, flagged},
    native_wishes::RawParameter,
};

#[repr(C)]
pub struct RawWriter {
    api_version: i32,
    addressing: Addressing,
    first_forbidden_key: Items<u8>,
    limits: Limits,
}

impl RawWriter {
    pub unsafe fn to_writer(&self) -> Writer<'_> {
        Writer {
            api_version: self.api_version,
            addressing: self.addressing,
            first_forbidden_key: unsafe { self.first_forbidden_key.as_slice() },
            limits: self.limits,
        }
    }
}

fn outcome(result: Result<(), ErrorCode>) -> Outcome {
    result.map_err(Fault::genuine).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_admission_atomic(
    writer: &RawWriter,
    operation: u32,
    key: Items<u8>,
    operand: Items<u8>,
    atomic: *mut Atomic,
) -> Outcome {
    let (key, operand) = unsafe { (key.as_slice(), operand.as_slice()) };
    let admitted = unsafe { writer.to_writer() }.admit(operation, key, operand);
    outcome(admitted.map(|admitted| unsafe { atomic.write(admitted) }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_admission_set(
    limits: Limits,
    addressing: Addressing,
    key: Items<u8>,
    value: Items<u8>,
) -> Outcome {
    let (key, value) = unsafe { (key.as_slice(), value.as_slice()) };
    outcome(limits.admit(key, value, addressing))
}

fn refused(denial: Denial, used: ErrorCode) -> ErrorCode {
    match denial {
        Denial::BadValue => ErrorCode::INVALID_OPTION_VALUE,
        Denial::AlreadyUsed => used,
    }
}

#[repr(C)]
pub struct RawExtent {
    is_present: i32,
    begin: usize,
    end: usize,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_admission_shortened(
    limits: Limits,
    begin: Items<u8>,
    end: Items<u8>,
) -> RawExtent {
    let (begin, end) = unsafe { (begin.as_slice(), end.as_slice()) };
    match limits.shortened(begin, end) {
        Some((begin, end)) => RawExtent {
            is_present: 1,
            begin: begin.len(),
            end: end.len(),
        },
        None => RawExtent {
            is_present: 0,
            begin: 0,
            end: 0,
        },
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_wish_granted(
    option: i32,
    parameter: RawParameter,
    is_used: i32,
    grant: *mut OwnGrant,
) -> Outcome {
    let history = flagged(is_used, History::Used, History::Untouched);
    let asked = OwnGrant::asked(option, unsafe { parameter.parameter() }, history);
    outcome(
        asked
            .map(|granted| unsafe { grant.write(granted) })
            .map_err(|denial| refused(denial, ErrorCode::CLIENT_INVALID_OPERATION)),
    )
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_network_wish_granted(
    option: i32,
    parameter: RawParameter,
    serves_one_version: i32,
    is_setup_begun: i32,
    grant: *mut NetworkGrant,
) -> Outcome {
    let progress = Progress {
        versions: flagged(serves_one_version, Versions::One, Versions::Many),
        setup: flagged(is_setup_begun, Setup::Begun, Setup::Ahead),
    };
    let asked = NetworkGrant::asked(option, unsafe { parameter.parameter() }, progress);
    outcome(
        asked
            .map(|granted| unsafe { grant.write(granted) })
            .map_err(|denial| refused(denial, ErrorCode::INVALID_OPTION)),
    )
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_environment_number(
    text: Items<u8>,
    number: *mut i64,
    is_readable: *mut bool,
) -> Outcome {
    let read = EnvironmentNumber::from(unsafe { text.as_slice() });
    unsafe { is_readable.write(read != EnvironmentNumber::Unreadable) };
    outcome(match read {
        EnvironmentNumber::Whole(whole) => {
            unsafe { number.write(whole) };
            Ok(())
        }
        EnvironmentNumber::Unreadable => Ok(()),
        EnvironmentNumber::Followed => Err(ErrorCode::INVALID_OPTION_VALUE),
    })
}
