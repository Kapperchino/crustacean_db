use std::panic::Location;

use crustacean_core::error::ErrorCode;

use crate::assertion::witness;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Genuine,
    Injected,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fault {
    pub code: ErrorCode,
    pub origin: Origin,
}

impl Fault {
    pub const CANCELLED: Self = Self::genuine(ErrorCode::OPERATION_CANCELLED);
    pub const IO: Self = Self::genuine(ErrorCode::IO_ERROR);
    pub const INTERNAL: Self = Self::genuine(ErrorCode::INTERNAL_ERROR);
    pub const MISSING: Self = Self::genuine(ErrorCode::FILE_NOT_FOUND);
    pub const ABANDONED: Self = Self::genuine(ErrorCode::BROKEN_PROMISE);

    pub const fn genuine(code: ErrorCode) -> Self {
        Self {
            code,
            origin: Origin::Genuine,
        }
    }

    #[track_caller]
    pub fn violated(expectation: &str) -> Self {
        witness(expectation, Location::caller());
        Self::INTERNAL
    }

    pub fn is_missing_file(&self) -> bool {
        self.code == ErrorCode::FILE_NOT_FOUND
    }
}
