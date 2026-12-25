use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, select};

use crate::{incumbents::Stage, pacing::Interlude, refusal::Refusal};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Master {
    Unknown,
    Registered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Government {
    pub master: Master,
    pub stage: Stage,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Authority {
    Unsettled,
    Settled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Holder {
    Nobody,
    Appointee,
    Another,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mandate {
    Keep,
    Replace,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum License {
    Granted,
    Withheld,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reply {
    Accepted,
    Declined,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Milestone {
    Waiting,
    Opened,
    Vacant,
    Searching,
    Declined,
    Failed(Fault),
}

pub enum Opening {
    AfterRecovery,
    Chartered(Operation<License>),
}

pub trait Office {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn note(&self, milestone: Milestone);
    fn opening(&self) -> Opening;
    fn government(&self) -> Government;
    fn government_change(&self) -> Operation<()>;
    fn holder(&self) -> Holder;
    fn mandate(&self) -> Mandate;
    fn mandate_change(&self) -> Operation<()>;
    fn license(&self) -> License;
    fn license_change(&self) -> Operation<()>;
    fn revocation(&self) -> Operation<()>;
    fn nominate(&self) -> Result<(), Fault>;
    fn groundwork(&self) -> Option<Operation<()>>;
    fn appoint(&self) -> Operation<Reply>;
    fn accept(&self) -> Result<(), Fault>;
    fn dismiss(&self) -> Result<(), Fault>;
    fn proclaim(&self) -> Result<(), Fault>;
    fn reconsider(&self);
    fn adjourn(&self);
    fn failure(&self) -> Operation<()>;
    fn bury(&self) -> Result<(), Fault>;
    fn disband(&self) -> Result<(), Fault>;
}

#[derive(Clone, Copy, Debug)]
pub enum Rhythm {
    Immediate,
    Throttled { interval: f64, last: f64 },
}

impl Rhythm {
    pub fn throttled(interval: f64) -> Self {
        Self::Throttled {
            interval,
            last: -1.0,
        }
    }

    pub fn wait_at(&mut self, now: f64) -> f64 {
        match self {
            Self::Immediate => 0.0,
            Self::Throttled { interval, last } => {
                let previous = std::mem::replace(last, now);
                (previous + *interval - now).max(0.0)
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Patterns {
    pub required: Stage,
    pub settling: f64,
    pub interlude: Interlude,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Search {
    Convening,
    Appointing,
    Regrouping,
    Filled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    Lost,
    Recalled,
    Revoked,
}

pub struct Stewardship<O> {
    pub office: O,
    pub patterns: Patterns,
    pub rhythm: Rhythm,
}

impl<O: Office> Stewardship<O> {
    pub async fn keep(self) -> Result<(), Fault> {
        match self.open().await? {
            License::Withheld => Ok(()),
            License::Granted => self.serve().await,
        }
    }

    async fn open(&self) -> Result<License, Fault> {
        match self.office.opening() {
            Opening::Chartered(charter) => charter.await,
            Opening::AfterRecovery => {
                while self.office.government().stage < Stage::AcceptingCommits {
                    self.office.note(Milestone::Waiting);
                    self.office.government_change().await?;
                }
                self.office.note(Milestone::Opened);
                Ok(License::Granted)
            }
        }
    }

    async fn serve(mut self) -> Result<(), Fault> {
        loop {
            let holder = self.office.holder();
            match (holder, self.office.mandate(), self.office.license()) {
                (Holder::Appointee | Holder::Another, Mandate::Keep, _) => self.guard().await?,
                (_, _, License::Granted) => self.recruit().await?,
                (_, _, License::Withheld) => self.office.license_change().await?,
            }
        }
    }

    async fn recruit(&mut self) -> Result<(), Fault> {
        self.office.note(Milestone::Vacant);
        let wait = self.rhythm.wait_at(self.office.host().now());
        self.pause(wait).await?;
        self.office.note(Milestone::Searching);
        let mut search = Search::Convening;
        while search != Search::Filled {
            search = self.step(search).await?;
        }
        self.office.adjourn();
        Ok(())
    }

    fn pause(&self, seconds: f64) -> Operation<()> {
        self.office.host().pause(seconds, Priority::DEFAULT_DELAY)
    }

    async fn step(&self, search: Search) -> Result<Search, Fault> {
        match search {
            Search::Convening => self.convene().await.or_else(|fault| self.excuse(fault)),
            Search::Appointing => self.appoint().await.or_else(|fault| self.excuse(fault)),
            Search::Regrouping => {
                self.patterns.interlude.pass(self.office.host()).await?;
                Ok(Search::Convening)
            }
            Search::Filled => Ok(Search::Filled),
        }
    }

    fn excuse(&self, fault: Fault) -> Result<Search, Fault> {
        self.office.note(Milestone::Failed(fault));
        match fault == Refusal::NoMoreServers.into() {
            true => Ok(Search::Regrouping),
            false => Err(fault),
        }
    }

    fn authority(&self) -> Authority {
        let Government { master, stage } = self.office.government();
        match (master, stage >= self.patterns.required) {
            (Master::Registered, true) => Authority::Settled,
            _ => Authority::Unsettled,
        }
    }

    async fn convene(&self) -> Result<Search, Fault> {
        let before = self.office.holder();
        while self.authority() == Authority::Unsettled {
            let change = self.office.government_change();
            let pause = self.pause(self.patterns.settling);
            select(change, pause).await.factor_first().0?;
        }
        Ok(match (before, self.office.holder()) {
            (Holder::Nobody, Holder::Appointee | Holder::Another) => Search::Filled,
            _ => Search::Appointing,
        })
    }

    async fn appoint(&self) -> Result<Search, Fault> {
        self.office.nominate()?;
        if let Some(work) = self.office.groundwork() {
            work.await?;
        }
        match self.authority() {
            Authority::Unsettled => Ok(Search::Convening),
            Authority::Settled => {
                let reply = self.office.appoint().await?;
                self.conclude(reply)
            }
        }
    }

    fn conclude(&self, reply: Reply) -> Result<Search, Fault> {
        match reply {
            Reply::Declined => {
                self.office.note(Milestone::Declined);
                Ok(Search::Regrouping)
            }
            Reply::Accepted => {
                self.install()?;
                Ok(Search::Filled)
            }
        }
    }

    fn install(&self) -> Result<(), Fault> {
        self.office.accept()?;
        match self.office.holder() {
            Holder::Appointee => {}
            Holder::Nobody => self.office.proclaim()?,
            Holder::Another => {
                self.office.dismiss()?;
                self.office.proclaim()?;
            }
        }
        self.office.reconsider();
        Ok(())
    }

    async fn guard(&self) -> Result<(), Fault> {
        match self.watch().await? {
            Verdict::Lost => self.office.bury(),
            Verdict::Recalled => Ok(()),
            Verdict::Revoked => self.office.disband(),
        }
    }

    async fn watch(&self) -> Result<Verdict, Fault> {
        let mut failure = self.office.failure();
        let mut verdict = None;
        while verdict.is_none() {
            verdict = self.observe(&mut failure).await?;
        }
        Ok(verdict.unwrap_or(Verdict::Recalled))
    }

    async fn observe(&self, failure: &mut Operation<()>) -> Result<Option<Verdict>, Fault> {
        let change = select(self.office.mandate_change(), self.office.revocation());
        match select(failure, change).await {
            Either::Left((lost, _)) => lost.map(|()| Some(Verdict::Lost)),
            Either::Right((Either::Left((recalled, _)), _)) => {
                recalled.map(|()| Some(Verdict::Recalled))
            }
            Either::Right((Either::Right((changed, _)), _)) => {
                changed.map(|()| match self.office.license() {
                    License::Granted => None,
                    License::Withheld => Some(Verdict::Revoked),
                })
            }
        }
    }
}
