use crustacean_core::error::ErrorCode;

use crate::wishes::{Parameter, Refusal};

const LIMIT_TIME: i32 = 500;
const LARGEST_NUMBER: i64 = i32::MAX as i64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum OwnRight {
    Nothing,
    IgnoreOwnWrites,
    ReadWithoutAhead,
    WriteWithoutConflict,
    AccessSystemKeys,
    ReadSystemKeys,
    LimitTime,
    LimitRetries,
    LogRetries,
    ShowOwnWritesInSnapshots,
    HideOwnWritesInSnapshots,
    UseDuringCommit,
    RelaxSpecialKeys,
    ChangeSpecialKeys,
    ReadUnreadable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct OwnGrant {
    pub right: OwnRight,
    pub amount: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum History {
    Untouched,
    Used,
}

impl From<OwnRight> for OwnGrant {
    fn from(right: OwnRight) -> Self {
        Self { right, amount: 0 }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Denial {
    BadValue,
    AlreadyUsed,
}

impl From<Denial> for ErrorCode {
    fn from(denial: Denial) -> Self {
        match denial {
            Denial::BadValue => Self::INVALID_OPTION_VALUE,
            Denial::AlreadyUsed => Self::INVALID_OPTION,
        }
    }
}

impl From<Refusal> for Denial {
    fn from(_: Refusal) -> Self {
        Self::BadValue
    }
}

pub fn replayed(options: &[i32]) -> Vec<usize> {
    let places = |chosen: fn(&i32) -> bool| {
        options
            .iter()
            .enumerate()
            .filter(move |(_, option)| chosen(option))
            .map(|(place, _)| place)
    };
    places(|option| *option != LIMIT_TIME)
        .chain(places(|option| *option == LIMIT_TIME).next_back())
        .collect()
}

impl OwnGrant {
    pub fn asked(option: i32, parameter: Parameter<'_>, history: History) -> Result<Self, Denial> {
        let plainly = |right: OwnRight| Ok(parameter.absent().map(|()| right.into())?);
        match (option, history) {
            (30, _) => plainly(OwnRight::WriteWithoutConflict),
            (51, History::Untouched) => plainly(OwnRight::IgnoreOwnWrites),
            (51, History::Used) => {
                parameter.absent()?;
                Err(Denial::AlreadyUsed)
            }
            (52, _) => plainly(OwnRight::ReadWithoutAhead),
            (301, _) => plainly(OwnRight::AccessSystemKeys),
            (302, _) => plainly(OwnRight::ReadSystemKeys),
            (401, _) => Ok(OwnRight::LogRetries.into()),
            (LIMIT_TIME, _) => Ok(Self {
                right: OwnRight::LimitTime,
                amount: parameter.number(0..=LARGEST_NUMBER)?,
            }),
            (501, _) => Ok(Self {
                right: OwnRight::LimitRetries,
                amount: parameter.number(-1..=LARGEST_NUMBER)?,
            }),
            (600, _) => plainly(OwnRight::ShowOwnWritesInSnapshots),
            (601, _) => plainly(OwnRight::HideOwnWritesInSnapshots),
            (701, _) => plainly(OwnRight::UseDuringCommit),
            (713, _) => plainly(OwnRight::RelaxSpecialKeys),
            (714, _) => plainly(OwnRight::ChangeSpecialKeys),
            (1100, _) => plainly(OwnRight::ReadUnreadable),
            _ => Ok(OwnRight::Nothing.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_last_time_limit_is_replayed_and_it_comes_last() {
        assert_eq!(replayed(&[500, 301, 500, 501]), [1, 3, 2]);
        assert_eq!(replayed(&[30, 51]), [0, 1]);
        assert!(replayed(&[]).is_empty());
    }
}
