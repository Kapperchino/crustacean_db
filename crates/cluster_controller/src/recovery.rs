use std::future::pending;

use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};
use futures::{FutureExt, TryFutureExt};

use crate::{incumbents::Stage, office::Reply, race::first, refusal::Refusal};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Predecessor {
    Unknown,
    Known,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rehearsal {
    Underway,
    Over,
}

impl Rehearsal {
    fn expected(self, expected: Self, expectation: &str) -> Result<(), Refusal> {
        match self == expected {
            true => Ok(()),
            false => Err(Refusal::contradiction(expectation)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Heritage {
    Created,
    Inherited,
}

pub trait Realm {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn enter(&self, stage: Stage) -> Result<(), Fault>;
    fn read_state(&self) -> Operation<()>;
    fn inherit(&self) -> Result<(), Fault>;
    fn settle_backlog(&self) -> Operation<()>;
    fn lock_state(&self) -> Operation<()>;
    fn predecessor(&self) -> Predecessor;
    fn predecessor_change(&self) -> Operation<()>;
    fn follow_predecessor(&self) -> Result<(), Fault>;
    fn start_minimum_duration(&self) -> Result<(), Fault>;
    fn announce(&self) -> Result<(), Fault>;
    fn rebuild(&self) -> Operation<()>;
    fn announcement(&self) -> Operation<()>;
    fn epoch_end(&self) -> Operation<()>;
    fn settle(&self) -> Result<Heritage, Fault>;
    fn commit(&self) -> Result<(), Fault>;
    fn rehearse(&self) -> Operation<()>;
    fn rehearsal(&self) -> Rehearsal;
    fn acknowledge(&self) -> Rehearsal;
    fn confirmation(&self) -> Operation<Reply>;
    fn track_logs(&self) -> Result<(), Fault>;
    fn durable(&self) -> Operation<()>;
    fn serve(&self, duration: f64) -> Result<(), Fault>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Clock {
    Stopped,
    Running,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Attempt {
    Overtaken,
    Succeeded,
}

pub struct Recovery<R> {
    pub realm: R,
}

impl<R: Realm> Recovery<R> {
    pub async fn run(self) -> Result<(), Fault> {
        let mut begun = self.now();
        let mut stage = Stage::ReadingState;
        loop {
            self.realm.enter(stage)?;
            stage = self.work(stage, &mut begun).await?;
        }
    }

    fn now(&self) -> f64 {
        self.realm.host().now()
    }

    async fn work(&self, stage: Stage, begun: &mut f64) -> Result<Stage, Fault> {
        match stage {
            Stage::Uninitialized | Stage::ReadingState => {
                self.realm.read_state().await?;
                self.realm.inherit()?;
                Ok(Stage::LockingState)
            }
            Stage::LockingState => {
                self.realm.settle_backlog().await?;
                self.realm.lock_state().await?;
                Ok(Stage::Recruiting)
            }
            Stage::Recruiting => {
                self.recruit().await?;
                if self.realm.settle()? == Heritage::Created {
                    *begun = self.now();
                }
                Ok(Stage::RecoveryTransaction)
            }
            Stage::RecoveryTransaction => {
                self.realm.commit()?;
                self.discard().await?;
                match self.realm.confirmation().await? {
                    Reply::Accepted => Ok(Stage::WritingState),
                    Reply::Declined => Err(Refusal::RecoveryFailed.into()),
                }
            }
            Stage::WritingState => {
                self.realm.track_logs()?;
                self.realm.durable().await?;
                Ok(Stage::AcceptingCommits)
            }
            Stage::AcceptingCommits
            | Stage::AllLogsRecruited
            | Stage::StorageRecovered
            | Stage::FullyRecovered => {
                self.realm.serve(self.now() - *begun)?;
                pending().await
            }
        }
    }

    async fn discard(&self) -> Result<(), Fault> {
        self.realm.rehearse().await?;
        let rehearsal = self.realm.rehearsal();
        rehearsal.expected(
            Rehearsal::Underway,
            "a commit waits for the log to acknowledge it",
        )?;
        let rehearsal = self.realm.acknowledge();
        rehearsal.expected(Rehearsal::Over, "an acknowledged commit is complete")?;
        Ok(())
    }

    async fn recruit(&self) -> Result<(), Fault> {
        let mut clock = Clock::Stopped;
        let mut attempt = Attempt::Overtaken;
        while attempt == Attempt::Overtaken {
            clock = self.prepare(clock)?;
            self.realm.announce()?;
            attempt = self.attempt().await?;
        }
        Ok(())
    }

    fn prepare(&self, clock: Clock) -> Result<Clock, Fault> {
        match (self.realm.predecessor(), clock) {
            (Predecessor::Unknown, clock) => Ok(clock),
            (Predecessor::Known, Clock::Running) => {
                self.realm.follow_predecessor()?;
                Ok(Clock::Running)
            }
            (Predecessor::Known, Clock::Stopped) => {
                self.realm.follow_predecessor()?;
                self.realm.start_minimum_duration()?;
                Ok(Clock::Running)
            }
        }
    }

    async fn attempt(&self) -> Result<Attempt, Fault> {
        let rebuilt = self.realm.rebuild().map_ok(|()| Attempt::Succeeded);
        let overtaken = self.realm.predecessor_change();
        let mistake = first(self.realm.announcement(), self.realm.epoch_end());
        let mistake = mistake.map(|end| {
            end.and(Err(Refusal::contradiction(
                "nothing ends before the logs are rebuilt",
            )
            .into()))
        });
        let setback = first(overtaken.map_ok(|()| Attempt::Overtaken), mistake);
        first(rebuilt, setback).await
    }
}
