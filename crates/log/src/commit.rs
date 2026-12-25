use std::rc::Rc;

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use futures::future::{Either, select};

use crate::{generation::Generation, packet::Packet, station::Milestone};

const SLOW_COMMIT: f64 = 0.1;
const STOPPED: Fault = Fault::genuine(ErrorCode::TLOG_STOPPED);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Moment {
    Dequeued,
    Applying,
    Applied,
    Slow,
    Durable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Novelty {
    New,
    Repeated,
}

pub trait Committer {
    fn messages(&self) -> Bytes;
    fn witness(&self, moment: Moment);
    fn answer(self: Box<Self>, known_committed: Version, novelty: Novelty);
    fn refuse(self: Box<Self>, fault: Fault);
}

pub struct Submission {
    pub previous: Version,
    pub version: Version,
    pub known_committed: Version,
    pub least_known_committed: Version,
}

pub struct Commit<H: Host> {
    pub generation: Rc<Generation<H>>,
    pub submission: Submission,
    pub committer: Box<dyn Committer>,
}

impl<H: Host> Commit<H> {
    pub async fn run(self) -> Result<(), Fault> {
        let (generation, submission) = (&self.generation, &self.submission);
        let least = &generation.marks.least_known_committed;
        least.set(least.get().max(submission.least_known_committed));
        generation.version.at_least(submission.previous).await?;
        self.committer.witness(Moment::Dequeued);
        if let Some(rest) = generation.host.breathe() {
            rest.await?;
        }
        generation.await_room().await?;
        match generation.stopped.is_settled() {
            true => {
                self.committer.refuse(STOPPED);
                Ok(())
            }
            false => {
                let novelty = self.apply()?;
                self.conclude(novelty).await
            }
        }
    }

    fn apply(&self) -> Result<Novelty, Fault> {
        let (generation, submission) = (&self.generation, &self.submission);
        match generation.version.get() == submission.previous {
            false => Ok(Novelty::Repeated),
            true => {
                self.committer.witness(Moment::Applying);
                let packet = Packet::try_from(self.committer.messages())?;
                generation.record(submission.version, &packet);
                let known = &generation.marks.known_committed;
                known.set(known.get().max(submission.known_committed));
                generation.enqueue(submission.version, packet.bytes().clone());
                generation.reach(Milestone::Version, submission.version);
                self.committer.witness(Moment::Applied);
                Ok(Novelty::New)
            }
        }
    }

    async fn conclude(self, novelty: Novelty) -> Result<(), Fault> {
        let generation = self.generation.clone();
        let host = &generation.host;
        let interruption = generation.interruptions.enter();
        let stopped = &interruption.promised;
        let committed = generation.queue_committed.at_least(self.submission.version);
        let alarm = || host.pause(SLOW_COMMIT, Priority::DEFAULT_DELAY);
        let mut settled = select(select(committed, stopped.clone()), alarm()).await;
        while let Either::Right((elapsed, waiting)) = settled {
            elapsed?;
            self.committer.witness(Moment::Slow);
            settled = select(waiting, alarm()).await;
        }
        if let Either::Left((finished, _)) = settled {
            finished.factor_first().0?;
        }
        self.committer.witness(Moment::Durable);
        match stopped.outcome() {
            None => {
                let known = generation.marks.durable_known_committed.get();
                self.committer.answer(known, novelty);
            }
            Some(_) => {
                assert!(generation.stopped.is_settled());
                self.committer.refuse(STOPPED);
            }
        }
        Ok(())
    }
}
