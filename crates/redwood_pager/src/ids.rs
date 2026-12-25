#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PageId(pub u32);

impl PageId {
    pub const NONE: Self = Self(u32::MAX);
    pub const PRIMARY_HEADER: Self = Self(0);
    pub const BACKUP_HEADER: Self = Self(1);

    pub fn plus(self, pages: u32) -> Self {
        Self(self.0.wrapping_add(pages))
    }

    pub fn minus(self, pages: u32) -> Self {
        Self(self.0.wrapping_sub(pages))
    }

    pub fn distance_from(self, start: Self) -> u32 {
        self.0.wrapping_sub(start.0)
    }

    pub fn exists(self) -> bool {
        self != Self::NONE
    }

    pub fn holds_data(self) -> bool {
        !matches!(
            self,
            Self::PRIMARY_HEADER | Self::BACKUP_HEADER | Self::NONE
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct QueueId(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Version(pub i64);

impl Version {
    pub const INVALID: Self = Self(-1);
    pub const ZERO: Self = Self(0);

    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}
