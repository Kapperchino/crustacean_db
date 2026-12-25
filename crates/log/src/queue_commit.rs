use std::rc::Rc;

use crustacean_core::version::Version;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Site},
    priority::Priority,
};
use futures::future::{Either, select};

use crate::{
    backlog::Load, edition::CommitLoop, facility::Pace, generation::Generation, shared::Shared,
    station::Milestone,
};

const STUCK_COMMIT: u32 = 1;
const LATE_COMMIT: u32 = 2;
const RARELY: Odds = Odds::Chance(0.0001);

struct QueueCommit<H: Host> {
    generation: Rc<Generation<H>>,
    latecomers: Vec<Rc<Generation<H>>>,
}

impl<H: Host> QueueCommit<H> {
    async fn stall(&self) -> Result<(), Fault> {
        let Shared {
            host,
            edition,
            facility,
            ..
        } = self.generation.shared.as_ref();
        let stuck = Site {
            component: edition.component,
            number: STUCK_COMMIT,
        };
        let stalls = edition.commit_loop == CommitLoop::Prioritized
            && facility.pace() == Pace::Unhurried
            && host.misbehaves(stuck, RARELY);
        match stalls {
            true => host.pause(6.0, Priority::DEFAULT_DELAY).await,
            false => Ok(()),
        }
    }

    async fn run(self) -> Result<(), Fault> {
        let generation = &self.generation;
        let (shared, marks) = (&generation.shared, &generation.marks);
        let host = &shared.host;
        let version = generation.version.get();
        let number = shared.commits_begun.get().next();
        let known_committed = marks.known_committed.get();
        shared.commits_begun.set(number);
        marks.queue_committing.set(version);
        if shared.edition.commit_loop == CommitLoop::Prioritized {
            host.set_priority(Priority::TLOG_COMMIT_REPLY);
        }
        let committed = shared.facility.commit_queue();
        shared.backlog.clear();
        committed.await?;
        self.stall().await?;
        shared.commits.at_least(number.previous()).await?;
        if let Some(rest) = host.breathe() {
            rest.await?;
        }
        assert!(version > generation.queue_committed.get());
        marks.durable_known_committed.set(known_committed);
        generation.finish_recovery();
        generation.station.pop_routers(version, known_committed);
        generation.reach(Milestone::QueueCommitted, version);
        shared.commits.set(number);
        self.latecomers.iter().for_each(|late| {
            host.report(
                Event::info(c"TLogCommitMissingFinalCommit")
                    .detail(c"LogId", generation.settings.id)
                    .detail(c"Version", late.version.get().0)
                    .detail(c"QueueVer", late.queue_committed.get().0),
            );
            late.reach(Milestone::QueueCommitted, late.version.get());
        });
        Ok(())
    }
}

enum Turn {
    Again,
    Over,
}

pub struct Committing<H: Host> {
    shared: Rc<Shared<H>>,
    current: Option<Rc<Generation<H>>>,
    latecomers: Vec<Rc<Generation<H>>>,
}

impl<H: Host> Committing<H> {
    pub fn new(shared: Rc<Shared<H>>) -> Self {
        Self {
            shared,
            current: None,
            latecomers: Vec::new(),
        }
    }

    pub async fn run(mut self) -> Result<(), Fault> {
        loop {
            match self.find_running() {
                None => self.shared.enrolled.next().await?,
                Some(generation) => {
                    self.current = Some(generation.clone());
                    self.announce(&generation);
                    while let Turn::Again = self.serve(&generation).await? {}
                }
            }
        }
    }

    fn find_running(&mut self) -> Option<Rc<Generation<H>>> {
        let (stopped, mut running): (Vec<_>, Vec<_>) = self
            .shared
            .registry
            .all()
            .into_iter()
            .partition(|generation| generation.stopped.is_settled());
        let uncommitted = stopped
            .into_iter()
            .filter(|generation| generation.version.get() > generation.committing_up_to());
        self.latecomers.extend(uncommitted);
        assert!(running.len() < 2, "at most one generation runs");
        running.pop()
    }

    fn announce(&self, generation: &Generation<H>) {
        let marks = &generation.marks;
        self.shared.host.report(
            Event::info(c"CommitQueueNewLog")
                .detail(c"LogId", generation.settings.id)
                .detail(c"Version", generation.version.get().0)
                .detail(c"Committing", marks.queue_committing.get().0)
                .detail(c"Commmitted", generation.queue_committed.get().0),
        );
        generation.committing.settle(Ok(()));
    }

    async fn serve(&mut self, generation: &Rc<Generation<H>>) -> Result<Turn, Fault> {
        let (version, committed) = (&generation.version, &generation.queue_committed);
        self.linger().await?;
        let finished =
            generation.stopped.is_settled() && version.get() == generation.committing_up_to();
        match (finished, committed.get() == Version::LAST) {
            (true, _) => {
                committed.at_least(version.get()).await?;
                Ok(Turn::Over)
            }
            (false, true) => Ok(Turn::Over),
            (false, false) => {
                let next = version.at_least(generation.committing_up_to().next());
                match select(next, self.shared.enrolled.next()).await {
                    Either::Left((reached, _)) => {
                        reached?;
                        self.commit(generation).await
                    }
                    Either::Right((enrolled, _)) => enrolled.map(|()| Turn::Again),
                }
            }
        }
    }

    async fn linger(&self) -> Result<(), Fault> {
        let Shared { host, edition, .. } = self.shared.as_ref();
        let late = Site {
            component: edition.component,
            number: LATE_COMMIT,
        };
        let lingers = edition.commit_loop == CommitLoop::Prioritized
            && host.misbehaves(late, RARELY)
            && self.shared.facility.pace() == Pace::Unhurried;
        match lingers {
            true => host.pause(1.0, Priority::DEFAULT_DELAY).await,
            false => Ok(()),
        }
    }

    async fn commit(&mut self, generation: &Rc<Generation<H>>) -> Result<Turn, Fault> {
        self.await_turn().await?;
        match generation.queue_committed.get() == Version::LAST {
            true => Ok(Turn::Over),
            false => {
                let commit = QueueCommit {
                    generation: generation.clone(),
                    latecomers: std::mem::take(&mut self.latecomers),
                };
                self.shared.facility.adopt(Box::pin(commit.run()));
                Ok(Turn::Again)
            }
        }
    }

    async fn await_turn(&self) -> Result<(), Fault> {
        let shared = &self.shared;
        while shared.commits_begun.get() != shared.commits.get()
            && shared.backlog.load() == Load::Light
        {
            select(
                shared.commits.at_least(shared.commits_begun.get()),
                shared.backlog.next_change(),
            )
            .await
            .factor_first()
            .0?;
        }
        Ok(())
    }
}
