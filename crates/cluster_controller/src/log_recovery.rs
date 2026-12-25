use std::cmp::Ordering;

use crustacean_runtime::{fault::Fault, host::Operation};

use crate::incumbents::Stage;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Finality {
    Interim,
    Final,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Census {
    pub log_sets: usize,
    pub expected_log_sets: usize,
    pub old_generations: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum History {
    Needed,
    Drained,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Roster {
    Incomplete,
    Complete,
}

impl Census {
    fn history(self) -> History {
        match self.old_generations {
            0 => History::Drained,
            _ => History::Needed,
        }
    }

    fn roster(self) -> Roster {
        match self.log_sets.cmp(&self.expected_log_sets) {
            Ordering::Equal => Roster::Complete,
            Ordering::Less | Ordering::Greater => Roster::Incomplete,
        }
    }

    pub fn finality(self) -> Finality {
        match (self.history(), self.roster()) {
            (History::Drained, Roster::Complete) => Finality::Final,
            _ => Finality::Interim,
        }
    }

    pub fn stage_after(self, stage: Stage) -> Option<Stage> {
        match (self.history(), self.roster()) {
            (History::Drained, Roster::Complete) => Some(Stage::FullyRecovered),
            (History::Drained, Roster::Incomplete) => {
                Some(Stage::StorageRecovered).filter(|next| stage < *next)
            }
            (History::Needed, Roster::Complete) => {
                Some(Stage::AllLogsRecruited).filter(|next| stage < *next)
            }
            (History::Needed, Roster::Incomplete) => None,
        }
    }
}

pub struct Survey {
    pub census: Census,
    pub change: Operation<()>,
}

pub trait LogKeeper {
    fn survey(&self) -> Result<Survey, Fault>;
    fn write(&self, finality: Finality) -> Operation<()>;
    fn declare_durable(&self);
    fn minimum_duration(&self) -> Operation<()>;
    fn release_old_logs(&self) -> Result<(), Fault>;
    fn stage(&self) -> Stage;
    fn advance(&self, stage: Stage);
    fn register(&self);
    fn retire(&self);
}

pub struct LogRecovery<K> {
    pub keeper: K,
}

impl<K: LogKeeper> LogRecovery<K> {
    pub async fn track(self) -> Result<(), Fault> {
        let mut finality = Finality::Interim;
        while finality == Finality::Interim {
            let survey = self.keeper.survey()?;
            finality = survey.census.finality();
            self.record(survey.census).await?;
            match finality {
                Finality::Interim => survey.change.await?,
                Finality::Final => self.keeper.retire(),
            }
        }
        Ok(())
    }

    async fn record(&self, census: Census) -> Result<(), Fault> {
        self.keeper.write(census.finality()).await?;
        self.keeper.declare_durable();
        self.keeper.minimum_duration().await?;
        self.keeper.release_old_logs()?;
        census
            .stage_after(self.keeper.stage())
            .into_iter()
            .for_each(|stage| self.keeper.advance(stage));
        self.keeper.register();
        Ok(())
    }
}
