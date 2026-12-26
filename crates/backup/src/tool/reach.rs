use crate::tool::{
    choices::Choice,
    front::Errand,
    program::{Action, BackupAction, Program, RestoreAction},
    settings::Settings,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tracing {
    Started,
    Left,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Nothing,
    Traces,
    Unrehearsable,
    Cluster(Tracing),
    Destination,
    Pair,
}

impl Settings {
    pub fn given(&self, choice: Choice) -> Option<&str> {
        self.text(choice).filter(|text| !text.is_empty())
    }

    fn reach_of_dates(&self) -> Reach {
        let dates = [Choice::ExpireBeforeTime, Choice::RestorableAfterTime];
        match dates.iter().any(|date| self.given(*date).is_some()) {
            true => Reach::Cluster(Tracing::Started),
            false => Reach::Traces,
        }
    }

    fn reach_of_description(&self) -> Reach {
        match self.has(Choice::Timestamps) {
            true => Reach::Cluster(Tracing::Started),
            false => Reach::Traces,
        }
    }
}

impl From<&Errand> for Reach {
    fn from(errand: &Errand) -> Self {
        let settings = &errand.settings;
        let is_rehearsal = settings.has(Choice::DryRun);
        match (errand.program, errand.action) {
            (Program::Backup, Action::Backup(action)) => match action {
                BackupAction::Expire => settings.reach_of_dates(),
                BackupAction::Describe => settings.reach_of_description(),
                BackupAction::Delete
                | BackupAction::List
                | BackupAction::Query
                | BackupAction::Dump => Self::Traces,
                _ => Self::Cluster(Tracing::Left),
            },
            (Program::Backup, _) => Self::Nothing,
            (Program::BackupAgent, _) => Self::Cluster(Tracing::Left),
            (
                _,
                Action::Restore(RestoreAction::Start)
                | Action::RestoreInParallel(RestoreAction::Start),
            ) if is_rehearsal => Self::Traces,
            (Program::Restore | Program::ParallelRestore, _) if is_rehearsal => Self::Unrehearsable,
            (Program::Restore | Program::ParallelRestore, _) => Self::Destination,
            (Program::ReplicaAgent | Program::Replica, _) => Self::Pair,
        }
    }
}
