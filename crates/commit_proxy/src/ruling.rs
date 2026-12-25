#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Ruling {
    Conflict,
    TooOld,
    TenantFailure,
    Committed,
}

impl Ruling {
    pub fn code(self) -> u8 {
        self as u8
    }

    pub fn from_code(code: u8) -> Option<Self> {
        [
            Self::Conflict,
            Self::TooOld,
            Self::TenantFailure,
            Self::Committed,
        ]
        .into_iter()
        .find(|ruling| ruling.code() == code)
    }
}
