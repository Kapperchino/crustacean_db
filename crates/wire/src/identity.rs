use crustacean_core::error::ErrorCode;

const FIRST_COMPOSITION: u32 = 24;
const SECOND_COMPOSITION: u32 = 28;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wrapper {
    Reply = 1,
    ErrorOr = 2,
    VectorRef = 3,
    Optional = 4,
    Vector = 5,
    UnorderedSet = 6,
}

impl Wrapper {
    pub const fn around(self, inner: u32) -> u32 {
        match inner >> FIRST_COMPOSITION {
            0 => (self as u32) << FIRST_COMPOSITION | inner,
            _ => (self as u32) << SECOND_COMPOSITION | inner,
        }
    }
}

pub trait Identified {
    const IDENTIFIER: u32;
}

impl<T: Identified> Identified for Result<T, ErrorCode> {
    const IDENTIFIER: u32 = Wrapper::ErrorOr.around(T::IDENTIFIER);
}
