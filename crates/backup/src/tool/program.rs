#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Program {
    BackupAgent,
    Backup,
    Restore,
    ParallelRestore,
    ReplicaAgent,
    Replica,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackupAction {
    Start,
    Modify,
    Status,
    Abort,
    Wait,
    Discontinue,
    Pause,
    Resume,
    Expire,
    Delete,
    Describe,
    List,
    Query,
    Dump,
    Cleanup,
    Tags,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestoreAction {
    Start,
    Status,
    Abort,
    Wait,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaAction {
    Start,
    Status,
    Switch,
    Abort,
    Pause,
    Resume,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    RunBackupAgent,
    RunReplicaAgent,
    Backup(BackupAction),
    Restore(RestoreAction),
    RestoreInParallel(RestoreAction),
    Replica(ReplicaAction),
    None,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Leading {
    Option,
    Action,
}

impl Program {
    pub const EVERY: [Self; 6] = [
        Self::BackupAgent,
        Self::Backup,
        Self::Restore,
        Self::ParallelRestore,
        Self::ReplicaAgent,
        Self::Replica,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::BackupAgent => "backup_agent",
            Self::Backup => "fdbbackup",
            Self::Restore => "fdbrestore",
            Self::ParallelRestore => "fastrestore_tool",
            Self::ReplicaAgent => "dr_agent",
            Self::Replica => "fdbdr",
        }
    }

    pub fn at(path: &str) -> Option<Self> {
        let path = path.to_ascii_lowercase();
        let path = path.strip_suffix(".debug").unwrap_or(&path);
        Self::EVERY
            .into_iter()
            .find(|program| path.ends_with(program.name()))
    }

    pub fn action(self, word: &str) -> Action {
        let lowered = word.to_ascii_lowercase();
        let found = match self {
            Self::BackupAgent => Some(Action::RunBackupAgent),
            Self::ReplicaAgent => Some(Action::RunReplicaAgent),
            Self::Backup => BackupAction::named(&lowered).map(Action::Backup),
            Self::Replica => ReplicaAction::named(&lowered).map(Action::Replica),
            Self::Restore => RestoreAction::named(word).map(Action::Restore),
            Self::ParallelRestore => RestoreAction::named(word).map(Action::RestoreInParallel),
        };
        found.unwrap_or(Action::None)
    }
}

impl Action {
    pub fn leading(self) -> Leading {
        match self {
            Self::RunBackupAgent | Self::RunReplicaAgent | Self::None => Leading::Option,
            Self::Backup(_) | Self::Restore(_) | Self::RestoreInParallel(_) | Self::Replica(_) => {
                Leading::Action
            }
        }
    }
}

impl BackupAction {
    pub fn named(word: &str) -> Option<Self> {
        match word {
            "start" => Some(Self::Start),
            "modify" => Some(Self::Modify),
            "status" => Some(Self::Status),
            "abort" => Some(Self::Abort),
            "wait" => Some(Self::Wait),
            "discontinue" => Some(Self::Discontinue),
            "pause" => Some(Self::Pause),
            "resume" => Some(Self::Resume),
            "expire" => Some(Self::Expire),
            "delete" => Some(Self::Delete),
            "describe" => Some(Self::Describe),
            "list" => Some(Self::List),
            "query" => Some(Self::Query),
            "dump" => Some(Self::Dump),
            "cleanup" => Some(Self::Cleanup),
            "tags" => Some(Self::Tags),
            _ => None,
        }
    }
}

impl RestoreAction {
    pub fn named(word: &str) -> Option<Self> {
        match word {
            "start" => Some(Self::Start),
            "status" => Some(Self::Status),
            "abort" => Some(Self::Abort),
            "wait" => Some(Self::Wait),
            _ => None,
        }
    }
}

impl ReplicaAction {
    pub fn named(word: &str) -> Option<Self> {
        match word {
            "start" => Some(Self::Start),
            "status" => Some(Self::Status),
            "switch" => Some(Self::Switch),
            "abort" => Some(Self::Abort),
            "pause" => Some(Self::Pause),
            "resume" => Some(Self::Resume),
            _ => None,
        }
    }
}
