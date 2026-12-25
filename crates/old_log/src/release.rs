use crustacean_log::edition::Edition;
use crustacean_runtime::host::Host;

use crate::{six_two, six_zero};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Release {
    SixZero,
    SixTwo,
}

impl Release {
    pub fn edition<H: Host>(self) -> Edition<H> {
        match self {
            Self::SixZero => six_zero::edition(),
            Self::SixTwo => six_two::edition(),
        }
    }
}
