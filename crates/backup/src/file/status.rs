use bytes::Bytes;
use crustacean_runtime::fault::Fault;

use crate::file::schema::Stored;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackupState {
    Errored,
    Submitted,
    Running,
    Differential,
    Completed,
    NeverRan,
    Aborted,
    PartiallyAborted,
}

const STATES: [BackupState; 8] = [
    BackupState::Errored,
    BackupState::Submitted,
    BackupState::Running,
    BackupState::Differential,
    BackupState::Completed,
    BackupState::NeverRan,
    BackupState::Aborted,
    BackupState::PartiallyAborted,
];

impl BackupState {
    pub fn text(self) -> &'static str {
        match self {
            Self::Errored => "has errored",
            Self::NeverRan => "has never been started",
            Self::Submitted => "has been submitted",
            Self::Running => "has been started",
            Self::Differential => "is differential",
            Self::Completed => "has been completed",
            Self::Aborted => "has been aborted",
            Self::PartiallyAborted => "has been partially aborted",
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Errored => "Errored",
            Self::NeverRan => "NeverRan",
            Self::Submitted => "Submitted",
            Self::Running => "Running",
            Self::Differential => "RunningDifferentially",
            Self::Completed => "Completed",
            Self::Aborted => "Aborted",
            Self::PartiallyAborted => "Aborting",
        }
    }

    pub fn told(text: &[u8]) -> Self {
        match text {
            b"" => Self::NeverRan,
            _ => STATES
                .into_iter()
                .find(|state| state.text().as_bytes() == text)
                .unwrap_or(Self::Errored),
        }
    }

    pub fn is_runnable(self) -> bool {
        match self {
            Self::Submitted | Self::Running | Self::Differential | Self::PartiallyAborted => true,
            Self::Errored | Self::Completed | Self::NeverRan | Self::Aborted => false,
        }
    }
}

impl Stored for BackupState {
    fn packed(&self) -> Bytes {
        (*self as i64).packed()
    }

    fn unpacked(value: &Bytes) -> Result<Self, Fault> {
        let number = i64::unpacked(value)?;
        STATES
            .into_iter()
            .find(|state| *state as i64 == number)
            .ok_or_else(|| Fault::violated("a backup state is known"))
    }
}
