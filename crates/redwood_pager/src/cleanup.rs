use std::{cell::RefCell, collections::HashSet, rc::Rc};

use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Host, Odds, Setting, Site},
    priority::Priority,
};

use crate::{
    ids::{PageId, Version},
    meter::{Count, Origin},
    pager::{Address, Caching, Pace, Pager, Request},
    platform::Platform,
    record::{Fate, Remap},
    remap::{Leftover, Verdict},
    shelf::Touch,
    turns::Rank,
};

const REMAPS_BETWEEN_YIELDS: u32 = 100;
const LEAST_TASKS_BETWEEN_SWEEPS: usize = 100;
const TOLERANCE_SITE: Site = Site {
    component: "fdbserver/VersionedBTree.actor.cpp",
    number: 1,
};

#[derive(Clone, Copy, Debug)]
struct Window {
    least: u64,
    most: u64,
}

struct Tasks {
    running: Vec<Eventual<()>>,
    limit: usize,
}

impl Default for Tasks {
    fn default() -> Self {
        Self {
            running: Vec::new(),
            limit: LEAST_TASKS_BETWEEN_SWEEPS,
        }
    }
}

impl Tasks {
    fn add(&mut self, task: Eventual<()>) {
        if !succeeded(&task) {
            self.running.push(task);
        }
        if self.running.len() >= self.limit {
            self.running.retain(|task| !succeeded(task));
            self.limit = 2 * self.running.len() + LEAST_TASKS_BETWEEN_SWEEPS;
        }
    }
}

fn succeeded(task: &Eventual<()>) -> bool {
    matches!(task.outcome(), Some(Ok(())))
}

pub struct Cleanup<F: Platform> {
    pager: Rc<Pager<F>>,
    retained: Version,
    destinations: Rc<RefCell<HashSet<PageId>>>,
}

impl<F: Platform> Clone for Cleanup<F> {
    fn clone(&self) -> Self {
        Self {
            pager: self.pager.clone(),
            retained: self.retained,
            destinations: self.destinations.clone(),
        }
    }
}

impl<F: Platform> Cleanup<F> {
    pub fn new(pager: Rc<Pager<F>>) -> Self {
        let retained = pager.effective_oldest();
        Self {
            pager,
            retained,
            destinations: Rc::default(),
        }
    }

    pub async fn run(self) -> Result<(), Fault> {
        self.pager.pace.set(Pace::Thorough);
        let window = self.window();
        let mut tasks = Tasks::default();
        let mut started = 0;
        while let Some(remap) = self.next(window).await? {
            tasks.add(Eventual::launch(self.clone().remove(remap)));
            started = (started + 1) % REMAPS_BETWEEN_YIELDS;
            if started == 0
                && let Some(rest) = self.pager.platform.host().give_way(Priority::DEFAULT_YIELD)
            {
                rest.await?;
            }
        }
        Eventual::all(tasks.running).await
    }

    fn window(&self) -> Window {
        let host = self.pager.platform.host();
        let tolerance = match host.misbehaves(TOLERANCE_SITE, Odds::Usual) {
            true => host.between(0..10) as f64 / 100.0,
            false => self.pager.settings.cleanup_tolerance,
        };
        let page_size = self.pager.geometry().page.logical as u64;
        let entries = (self.pager.window.get() / page_size) as f64;
        Window {
            least: (entries * (1.0 - tolerance)) as u64,
            most: (entries * (1.0 + tolerance)) as u64,
        }
    }

    async fn next(&self, window: Window) -> Result<Option<Remap>, Fault> {
        let remaps = &self.pager.queues().remaps;
        let remaining = remaps.counts().records as u64;
        let enough = match self.pager.pace.get() {
            Pace::Thorough => window.least,
            Pace::Hurried => window.least.max(window.most),
        };
        match remaining <= enough {
            true => Ok(None),
            false => remaps.pop(Some(Remap::cutoff(self.retained))).await,
        }
    }

    async fn remove(self, remap: Remap) -> Result<(), Fault> {
        let verdict = self
            .pager
            .with_remapped(|remapped| remapped.judge(&remap, self.retained))
            .ok_or_else(|| Fault::violated("the remap queue agrees with the remapped pages"))?;
        match verdict {
            Verdict::Superseded => self.pager.platform.count(Count::RemapSkip),
            Verdict::Forgotten => {
                self.pager.platform.count(Count::RemapSkip);
                self.forget(&remap);
            }
            Verdict::Discarded(replacement) => {
                self.pager.platform.count(Count::RemapSkip);
                self.forget(&remap);
                self.free_replacement(replacement);
            }
            Verdict::Restored { from, leftover } => {
                self.restore(from, remap.original).await?;
                let next = self.forget(&remap);
                match (leftover, next) {
                    (Leftover::Kept, _) | (Leftover::FreedUnlessDetached, Some(Fate::Detached)) => {
                    }
                    (Leftover::Freed, _) | (Leftover::FreedUnlessDetached, _) => {
                        self.free_replacement(from);
                    }
                }
            }
            Verdict::Retired => {
                self.forget(&remap);
                self.pager.free_unmapped(remap.original, Version::ZERO);
                self.pager.platform.count(Count::RemapFree);
            }
        }
        Ok(())
    }

    fn claim(&self, destination: PageId) -> Result<(), Fault> {
        let claimed = match self.pager.platform.host().setting() {
            Setting::Simulated => self.destinations.borrow_mut().insert(destination),
            Setting::Real => true,
        };
        claimed
            .then_some(())
            .ok_or_else(|| Fault::violated("a cleanup restores a page once"))
    }

    async fn restore(&self, from: PageId, original: PageId) -> Result<(), Fault> {
        self.claim(original)?;
        let reading = self.pager.read(
            Address::Single(from),
            Request {
                origin: Origin::METADATA,
                rank: Rank::LEAF,
                caching: Caching::Uncached,
                touch: Touch::Quiet,
            },
        );
        let page = reading.await?;
        self.pager.update(Origin::METADATA, vec![original], page);
        self.pager.platform.count(Count::RemapCopy);
        Ok(())
    }

    fn forget(&self, remap: &Remap) -> Option<Fate> {
        self.pager.with_remapped(|remapped| remapped.forget(remap))
    }

    fn free_replacement(&self, page: PageId) {
        let version = self.pager.last_committed().next();
        self.pager.free_unmapped(page, version);
        self.pager.platform.count(Count::RemapFree);
    }
}
