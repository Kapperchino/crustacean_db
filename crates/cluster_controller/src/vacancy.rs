use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};

use crate::{pacing::Interlude, refusal::Refusal, scene::Patience};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Attempt {
    Filled,
    Unavailable,
    Inadequate,
}

pub trait Vacancy {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn attempt(&self) -> Result<Attempt, Fault>;
    fn patience(&self) -> Patience;
    fn queue(&self) -> Operation<()>;
    fn note_retry(&self, refusal: Refusal);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Search {
    Trying,
    Queued,
    Regrouping,
    Filled,
}

pub struct Persistence<V> {
    pub vacancy: V,
    pub interlude: Interlude,
}

impl<V: Vacancy> Persistence<V> {
    pub async fn fill(self) -> Result<(), Fault> {
        let mut search = Search::Trying;
        while search != Search::Filled {
            search = self.step(search).await?;
        }
        Ok(())
    }

    async fn step(&self, search: Search) -> Result<Search, Fault> {
        match search {
            Search::Trying => Ok(self.attempt()?),
            Search::Queued => {
                self.vacancy.queue().await?;
                Ok(Search::Filled)
            }
            Search::Regrouping => {
                while self.vacancy.patience() == Patience::Waiting {
                    self.interlude.pass(self.vacancy.host()).await?;
                }
                self.interlude.pass(self.vacancy.host()).await?;
                Ok(Search::Trying)
            }
            Search::Filled => Ok(Search::Filled),
        }
    }

    fn attempt(&self) -> Result<Search, Fault> {
        let attempt = self.vacancy.attempt()?;
        Ok(match (attempt, self.vacancy.patience()) {
            (Attempt::Filled, _) => Search::Filled,
            (Attempt::Unavailable, Patience::Exhausted) => Search::Queued,
            (Attempt::Unavailable, Patience::Waiting) => self.regroup(Refusal::NoMoreServers),
            (Attempt::Inadequate, _) => self.regroup(Refusal::OperationFailed),
        })
    }

    fn regroup(&self, refusal: Refusal) -> Search {
        self.vacancy.note_retry(refusal);
        Search::Regrouping
    }
}
