use crustacean_core::error::ErrorCode;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Distributor {
    Present,
    Absent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Changed(Distributor),
    Due(Distributor),
    Measured,
    Failed(ErrorCode),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Move {
    Idle,
    AskAtOnce,
    Ask,
    AskLater,
    Fail,
}

impl Move {
    pub fn at_start(distributor: Distributor) -> Self {
        match distributor {
            Distributor::Present => Self::AskAtOnce,
            Distributor::Absent => Self::Idle,
        }
    }

    pub fn after(event: Event) -> Self {
        match event {
            Event::Changed(distributor) => Self::at_start(distributor),
            Event::Due(Distributor::Present) => Self::Ask,
            Event::Due(Distributor::Absent) => Self::Idle,
            Event::Measured | Event::Failed(ErrorCode::TIMED_OUT | ErrorCode::DD_NOT_FOUND) => {
                Self::AskLater
            }
            Event::Failed(_) => Self::Fail,
        }
    }
}
