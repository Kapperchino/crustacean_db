use crate::refusal::Refusal;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Announcement {
    State,
    CommittedLogs,
    Duration,
    Generations,
    InitialStorage,
    InvalidConfiguration,
    Recovering,
    RecoveredConfiguration,
    SnapshotCheck,
    PausedBackupAgents,
    Commit,
    Available,
    Metrics,
}

impl Announcement {
    const ALL: [Self; 13] = [
        Self::State,
        Self::CommittedLogs,
        Self::Duration,
        Self::Generations,
        Self::InitialStorage,
        Self::InvalidConfiguration,
        Self::Recovering,
        Self::RecoveredConfiguration,
        Self::SnapshotCheck,
        Self::PausedBackupAgents,
        Self::Commit,
        Self::Available,
        Self::Metrics,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Self::State => "RecoveryState",
            Self::CommittedLogs => "RecoveryCommittedTLogs",
            Self::Duration => "RecoveryDuration",
            Self::Generations => "RecoveryGenerations",
            Self::InitialStorage => "RecoveryRecruitingInitialStorageServer",
            Self::InvalidConfiguration => "RecoveryInvalidConfiguration",
            Self::Recovering => "Recovering",
            Self::RecoveredConfiguration => "RecoveredConfig",
            Self::SnapshotCheck => "RecoverySnapshotCheck",
            Self::PausedBackupAgents => "RecoveryPauseBackupAgents",
            Self::Commit => "RecoveryCommit",
            Self::Available => "RecoveryAvailable",
            Self::Metrics => "RecoveryMetrics",
        }
    }
}

impl TryFrom<i32> for Announcement {
    type Error = Refusal;

    fn try_from(code: i32) -> Result<Self, Refusal> {
        usize::try_from(code)
            .ok()
            .and_then(|index| Self::ALL.get(index).copied())
            .ok_or_else(|| Refusal::contradiction("every kind of recovery event has a name"))
    }
}
