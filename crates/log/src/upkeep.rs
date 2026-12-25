use std::rc::Rc;

use crustacean_core::{tag::Tag, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Setting, Site},
    priority::Priority,
};
use futures::future::try_join_all;

use crate::{
    child::Child,
    edition::Threshold,
    generation::{Generation, Readiness},
    pop::Pop,
    shared::Shared,
    spill::Spill,
    trim::Trim,
};

const PRIORITY: Priority = Priority::UPDATE_STORAGE;

#[derive(Clone, Copy, Debug)]
enum Idleness {
    NothingToSpill = 10,
    AlreadySpilled = 11,
    LittleHeld = 12,
    CaughtUp = 13,
    Initializing = 14,
}

enum Progress {
    Spilling,
    Paused,
    Abandoned,
}

pub struct Upkeep<H: Host>(pub Rc<Shared<H>>);

impl<H: Host> Upkeep<H> {
    pub async fn run(self) -> Result<(), Fault> {
        self.0.host.pause(0.0, PRIORITY).await?;
        loop {
            self.turn().await?;
        }
    }

    pub async fn turn(&self) -> Result<(), Fault> {
        match self.0.registry.next_to_spill() {
            None => self.rest(Idleness::NothingToSpill).await,
            Some(generation) => {
                self.pop_cache().await?;
                let stopped = generation.stopped.is_settled();
                match (stopped, generation.marks.readiness.get()) {
                    (true, _) => self.drain(&generation).await,
                    (false, Readiness::Initialized) => self.relieve(&generation).await,
                    (false, Readiness::Initializing) => self.rest(Idleness::Initializing).await,
                }
            }
        }
    }

    async fn rest(&self, idleness: Idleness) -> Result<(), Fault> {
        let site = Site {
            component: self.0.edition.component,
            number: idleness as u32,
        };
        let (host, tuning) = (&self.0.host, &self.0.tuning);
        let seconds = match host.misbehaves(site, Odds::Usual) {
            true => tuning.erratic_spill_interval,
            false => tuning.spill_interval,
        };
        host.pause(seconds, PRIORITY).await
    }

    fn cache_pop(&self) -> Option<Version> {
        let tuning = &self.0.tuning;
        let running = self
            .0
            .registry
            .all()
            .into_iter()
            .find(|generation| !generation.stopped.is_settled())?;
        let version = running.version.get().0;
        let age = version - running.marks.unrecovered_before.get().0;
        (age > tuning.versions_in_flight + tuning.cached_versions)
            .then(|| Version(version - tuning.cached_versions))
    }

    async fn pop_cache(&self) -> Result<(), Fault> {
        if let Some(to) = self.cache_pop() {
            let pops: Vec<Child<()>> = self
                .0
                .registry
                .all()
                .into_iter()
                .map(|generation| Pop {
                    generation,
                    tag: Tag::CACHE,
                    to,
                })
                .map(|pop| Child::spawn((self.0.edition.pop)(pop)))
                .collect();
            try_join_all(pops).await?;
        }
        Ok(())
    }

    async fn drain(&self, generation: &Rc<Generation<H>>) -> Result<(), Fault> {
        match self.0.bytes.outstanding() >= self.0.volatile_bytes.get() {
            false => self.rest(Idleness::LittleHeld).await,
            true => {
                let mut progress = Self::remaining(generation);
                while let Progress::Spilling = progress {
                    progress = self.drain_portion(generation).await?;
                }
                match progress {
                    Progress::Abandoned => Ok(()),
                    Progress::Spilling | Progress::Paused => {
                        self.finish(generation);
                        self.0.host.pause(0.0, PRIORITY).await
                    }
                }
            }
        }
    }

    fn remaining(generation: &Generation<H>) -> Progress {
        match generation.marks.durably_spilled.get() == generation.version.get() {
            true => Progress::Paused,
            false => Progress::Spilling,
        }
    }

    fn finish(&self, generation: &Generation<H>) {
        if generation.marks.durably_spilled.get() == generation.version.get() {
            self.0.registry.finish_spilling();
        }
    }

    async fn drain_portion(&self, generation: &Rc<Generation<H>>) -> Result<Progress, Fault> {
        let until = generation.whole_portion(self.0.tuning.spill_bytes).until;
        generation.queue_committed.at_least(until).await?;
        match generation.queue_committed.get() == Version::LAST {
            true => Ok(Progress::Abandoned),
            false => {
                self.0.host.pause(0.0, PRIORITY).await?;
                match until > generation.marks.spilled.get() {
                    true => self.spill(generation, until).await?,
                    false => self.rest(Idleness::AlreadySpilled).await?,
                }
                Ok(match generation.station.is_removed() {
                    true => Progress::Paused,
                    false => Self::remaining(generation),
                })
            }
        }
    }

    async fn relieve(&self, generation: &Rc<Generation<H>>) -> Result<(), Fault> {
        assert!(self.0.registry.is_last_to_spill());
        let limit = self.0.tuning.spill_bytes;
        let volatile = self.0.volatile_bytes.get();
        assert!(
            self.0.edition.running_threshold == Threshold::Lowered
                || !generation.messages.has_sizes()
                || self.0.host.setting() == Setting::Real
                || volatile == self.0.tuning.spill_threshold,
            "a running generation spills at the usual threshold"
        );
        let portion = generation.excess_portion(limit, volatile);
        generation.queue_committed.at_least(portion.until).await?;
        match generation.queue_committed.get() == Version::LAST {
            true => Ok(()),
            false => {
                self.0.host.pause(0.0, PRIORITY).await?;
                if portion.until > generation.marks.spilled.get() {
                    self.spill(generation, portion.until).await?;
                }
                match portion.bytes < limit {
                    true => self.rest(Idleness::CaughtUp).await,
                    false => self.0.host.pause(0.0, PRIORITY).await,
                }
            }
        }
    }

    async fn spill(&self, generation: &Rc<Generation<H>>, until: Version) -> Result<(), Fault> {
        let lock = self.0.storage_lock.clone();
        let _permit = lock.take(1, Priority::DEFAULT_YIELD).await?;
        let spill = Spill {
            generation: generation.clone(),
            until,
        };
        spill.run().await?;
        match self.0.registry.next_to_pop() {
            Some(oldest) => Trim(oldest).run().await,
            None => Ok(()),
        }
    }
}
