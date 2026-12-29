use std::{collections::VecDeque, future::pending};

use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
};

use crate::{
    durability::Durable,
    ending::{Ending, Recovery},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Heritage {
    Nothing,
    Logs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resolve {
    Ordinary,
    Forced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    ToEveryLog,
    ToConcernedLogs,
}

pub trait Archive {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn heritage(&self) -> Heritage;
    fn found(&self);
    fn resolve(&self) -> Resolve;
    fn survive(&self);
    fn open(&self);
    fn lock_older_generations(&self) -> Result<usize, Fault>;
    fn durable(&self, generation: usize) -> Option<Durable>;
    fn durable_change(&self, generation: usize) -> Operation<()>;
    fn fall_back(&self, generation: usize) -> Result<(), Fault>;
    fn survey(&self, end: Option<Version>) -> Vec<Durable>;
    fn news(&self) -> Operation<()>;
    fn delivery(&self) -> Delivery;
    fn compose(&self, recovery: Recovery);
    fn settle_recovery_version(&self, recovery: Recovery) -> Result<Version, Fault>;
    fn informed_logs(&self) -> usize;
    fn inform(&self, log: usize) -> Operation<()>;
    fn publish(&self);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Latest {
    end: Version,
    generation: usize,
}

pub async fn end_epoch(archive: impl Archive) -> Result<(), Fault> {
    match archive.heritage() {
        Heritage::Nothing => {
            archive.found();
            pending().await
        }
        Heritage::Logs => end_existing(&archive).await,
    }
}

async fn end_existing(archive: &impl Archive) -> Result<(), Fault> {
    match archive.resolve() {
        Resolve::Ordinary => {}
        Resolve::Forced => archive.survive(),
    }
    archive.open();
    match archive.resolve() {
        Resolve::Ordinary => {}
        Resolve::Forced => choose_generation(archive).await?,
    }
    follow(archive).await
}

async fn choose_generation(archive: &impl Archive) -> Result<(), Fault> {
    let mut generations: VecDeque<usize> = (0..archive.lock_older_generations()?).collect();
    let mut latest = Latest {
        end: Version(0),
        generation: 0,
    };
    while let Some(generation) = generations.front().copied() {
        match archive.durable(generation) {
            None => archive.durable_change(generation).await?,
            Some(durable) => {
                generations.pop_front();
                latest = compared(archive.host(), latest, durable.end, generation);
            }
        }
    }
    match latest.generation {
        0 => Ok(()),
        generation => archive.fall_back(generation),
    }
}

fn compared(host: &impl Host, latest: Latest, end: Version, generation: usize) -> Latest {
    match end > latest.end {
        false => latest,
        true => {
            host.report(
                Event::info(c"HigherRecoveryVersion")
                    .detail(c"Idx", generation)
                    .detail(c"Ver", end.0),
            );
            Latest { end, generation }
        }
    }
}

async fn follow(archive: &impl Archive) -> Result<(), Fault> {
    let mut ending = Ending::default();
    loop {
        let durable = archive.survey(ending.end);
        if let Some(recovery) = ending.revise(&durable) {
            announce(archive, recovery).await?;
        }
        archive.news().await?;
    }
}

async fn announce(archive: &impl Archive, recovery: Recovery) -> Result<(), Fault> {
    archive.compose(recovery);
    let host = archive.host();
    host.report(
        Event::new(Severity::Debug, c"FinalRecoveryVersionInfo")
            .unnamed()
            .detail(c"KCV", recovery.known_committed.0)
            .detail(c"MinEnd", recovery.recover_at.0),
    );
    match archive.delivery() {
        Delivery::ToEveryLog => {}
        Delivery::ToConcernedLogs => {
            let recover_at = archive.settle_recovery_version(recovery)?;
            host.report(
                Event::info(c"RecoveryVersionInfo")
                    .unnamed()
                    .detail(c"RecoverAt", recover_at.0),
            );
            inform_all(archive).await?;
        }
    }
    archive.publish();
    Ok(())
}

async fn inform_all(archive: &impl Archive) -> Result<(), Fault> {
    for log in 0..archive.informed_logs() {
        archive.inform(log).await?;
    }
    Ok(())
}
