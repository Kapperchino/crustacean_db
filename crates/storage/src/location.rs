use crustacean_runtime::event::Value;

use crate::page::PAGE_SIZE;

const PAGE: i64 = PAGE_SIZE as i64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Location(pub i64);

impl Location {
    pub const START: Self = Self(0);
    pub const UNKNOWN: Self = Self(-1);

    pub fn in_epoch_zero(self) -> String {
        format!("0.{}", self.0)
    }

    pub fn page_start(self) -> Self {
        Self(self.0 / PAGE * PAGE)
    }

    pub fn page_end(self) -> Self {
        self.plus(PAGE - 1).page_start()
    }

    pub fn page_number(self) -> i64 {
        self.0 / PAGE
    }

    pub fn within_page(self) -> usize {
        (self.0 % PAGE) as usize
    }

    pub fn next_page(self) -> Self {
        self.plus(PAGE)
    }

    pub fn plus(self, bytes: i64) -> Self {
        Self(self.0 + bytes)
    }

    pub fn pages_since(self, earlier: Self) -> i64 {
        (self.0 - earlier.0) / PAGE
    }
}

impl From<Location> for Value {
    fn from(location: Location) -> Self {
        Self::Number(location.0)
    }
}
