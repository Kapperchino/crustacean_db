use crustacean_runtime::coded;

use crate::chart::Direction;

const UNLIMITED: i32 = -1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub rows: i32,
    pub least_rows: i32,
    pub bytes: i32,
}

coded!(Limits {
    rows,
    least_rows,
    bytes
});

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Quota {
    pub rows: i32,
    pub bytes: i32,
}

coded!(Quota { rows, bytes });

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Amount {
    pub rows: i32,
    pub bytes: i32,
}

coded!(Amount { rows, bytes });

impl Limits {
    pub fn has_row_limit(&self) -> bool {
        self.rows != UNLIMITED
    }

    pub fn has_byte_limit(&self) -> bool {
        self.bytes != UNLIMITED
    }

    pub fn is_reached(&self) -> bool {
        self.rows == 0 || (self.bytes == 0 && self.least_rows == 0)
    }

    pub fn has_satisfied_least_rows(&self) -> bool {
        self.has_byte_limit() && self.least_rows == 0
    }

    pub fn admits(&self, amount: &Amount) -> bool {
        !self.has_row_limit() || amount.rows <= self.rows
    }

    pub fn after(&self, amount: &Amount) -> Self {
        Self {
            rows: match self.has_row_limit() {
                true => self.rows - amount.rows,
                false => UNLIMITED,
            },
            least_rows: (self.least_rows - amount.rows).max(0),
            bytes: match self.has_byte_limit() {
                true => self.bytes.wrapping_sub(amount.bytes).max(0),
                false => UNLIMITED,
            },
        }
    }

    pub fn quota(&self, direction: Direction, most: i32) -> Quota {
        let bounded = |limited: bool, limit: i32| match limited {
            true => most.min(limit),
            false => most,
        };
        let quota = match self.bytes {
            0 => Quota {
                rows: self.least_rows,
                bytes: most,
            },
            bytes => Quota {
                rows: bounded(self.has_row_limit(), self.rows),
                bytes: bounded(self.has_byte_limit(), bytes),
            },
        };
        match direction {
            Direction::Forward => quota,
            Direction::Backward => Quota {
                rows: -quota.rows,
                ..quota
            },
        }
    }
}
