use std::future::pending;

use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
};
use futures::future::{Either, select};

use crate::{log_recovery::Finality, refusal::Refusal};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Agreement {
    Unchanged,
    Changed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Displacement {
    Conflict,
    Changed,
}

impl Displacement {
    fn reason(self) -> &'static str {
        match self {
            Self::Conflict => "Conflict",
            Self::Changed => "CStateChanged",
        }
    }

    fn end_recovery(self, host: &impl Host) -> Result<(), Fault> {
        host.report(Event::info(c"RecoveryTerminated").detail(c"Reason", self.reason()));
        Err(Refusal::Displaced.into())
    }
}

pub trait Archive {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn load(&self) -> Operation<()>;
    fn enlist(&self) -> Result<(), Fault>;
    fn restore(&self) -> Result<(), Fault>;
    fn latest(&self) -> Finality;
    fn close(&self);
    fn store(&self) -> Operation<()>;
    fn adopt(&self);
    fn reopen(&self);
    fn reread(&self) -> Operation<Agreement>;
    fn reenlist(&self);
    fn complete(&self);
}

pub struct Chronicle<A> {
    pub archive: A,
}

impl<A: Archive> Chronicle<A> {
    pub async fn read(self) -> Result<(), Fault> {
        self.archive.load().await?;
        self.archive.enlist()?;
        self.archive.restore()
    }

    pub async fn write(self, finality: Finality) -> Result<(), Fault> {
        match (self.archive.latest(), finality) {
            (Finality::Final, _) => pending().await,
            (Finality::Interim, Finality::Final) => self.finish().await,
            (Finality::Interim, Finality::Interim) => self.supersede().await,
        }
    }

    async fn record(&self) -> Result<(), Fault> {
        self.archive.store().await?;
        self.archive.adopt();
        Ok(())
    }

    async fn finish(&self) -> Result<(), Fault> {
        self.archive.close();
        self.record().await?;
        self.archive.complete();
        Ok(())
    }

    async fn supersede(&self) -> Result<(), Fault> {
        self.record().await?;
        self.archive.reopen();
        match self.archive.reread().await? {
            Agreement::Changed => Displacement::Changed.end_recovery(self.archive.host()),
            Agreement::Unchanged => {
                self.archive.reenlist();
                Ok(())
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Completion {
    Pending,
    Reached,
}

pub trait Sentry {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn conflict(&self) -> Operation<()>;
    fn switched(&self) -> Operation<()>;
    fn completion(&self) -> Completion;
}

pub async fn stand_guard(sentry: impl Sentry) -> Result<(), Fault> {
    match select(sentry.conflict(), sentry.switched()).await {
        Either::Right((switched, _)) => switched,
        Either::Left((conflict, _)) => {
            conflict?;
            match sentry.completion() {
                Completion::Reached => Ok(()),
                Completion::Pending => Displacement::Conflict.end_recovery(sentry.host()),
            }
        }
    }
}
