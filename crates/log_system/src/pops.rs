use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::history::{History, LogSet, Uid};

const BROKEN_PROMISE: ErrorCode = ErrorCode(1100);

pub trait Log {
    fn id(&self) -> Uid;
    fn pop(&self, tag: Tag, goal: Goal) -> Option<Operation<()>>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Target {
    pub log: Uid,
    pub tag: Tag,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Goal {
    pub up_to: Version,
    pub known_committed: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Server,
    Router,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Drain {
    pub generation: usize,
    pub set: usize,
    pub worker: usize,
    pub kind: Kind,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Demand {
    Joined,
    New,
}

enum Draining {
    After(Version),
    Finished,
}

#[derive(Debug, Default)]
pub struct Pops {
    outstanding: RefCell<BTreeMap<Target, Goal>>,
    routers: RefCell<BTreeMap<Target, Version>>,
    shared: RefCell<BTreeMap<Tag, Version>>,
}

impl Pops {
    pub fn request(&self, history: &History, tag: Tag, goal: Goal, region: Locality) -> Vec<Drain> {
        match (goal.up_to.0, tag.locality) {
            (..=0, _) => Vec::new(),
            (_, Locality::REMOTE_LOG) => self.request_routers(history, tag, goal, region),
            _ => self.request_servers(&history.sets, tag, goal, region),
        }
    }

    pub fn share(
        &self,
        tag: Tag,
        up_to: Version,
        sharing: impl IntoIterator<Item = Locality>,
    ) -> Version {
        let mut shared = self.shared.borrow_mut();
        let popped = *shared
            .entry(tag)
            .and_modify(|popped| *popped = up_to.max(*popped))
            .or_insert(up_to.max(Version(0)));
        sharing
            .into_iter()
            .map(|locality| shared.get(&Tag { locality, ..tag }))
            .map(|popped| popped.copied().unwrap_or_default())
            .fold(popped, Version::min)
    }

    pub async fn drain(
        self: Rc<Self>,
        host: impl Host,
        log: impl Log,
        tag: Tag,
        kind: Kind,
        delay: f64,
    ) -> Result<(), Fault> {
        let mut draining = Draining::After(Version(0));
        while let Draining::After(last) = draining {
            host.pause(delay, Priority::TLOG_POP).await?;
            draining = self.advance(&host, &log, tag, kind, last).await?;
        }
        Ok(())
    }

    fn request_servers(
        &self,
        sets: &[LogSet],
        tag: Tag,
        goal: Goal,
        region: Locality,
    ) -> Vec<Drain> {
        let stores = |set: &LogSet| {
            let sided = (region == Locality::INVALID) == set.is_local();
            set.locality == Locality::SPECIAL
                || set.locality == tag.locality
                || tag.locality == Locality::UPGRADED
                || (tag.locality.0 < 0 && sided)
        };
        (0..sets.len())
            .filter(|set| stores(&sets[*set]))
            .flat_map(|set| {
                let servers = sets[set].servers;
                let drains = (0..servers.len()).map(move |worker| Drain {
                    generation: 0,
                    set,
                    worker,
                    kind: Kind::Server,
                });
                drains.filter(move |drain| {
                    let log = servers[drain.worker];
                    self.raise(Target { log, tag }, goal) == Demand::New
                })
            })
            .collect()
    }

    fn request_routers(
        &self,
        history: &History,
        tag: Tag,
        goal: Goal,
        region: Locality,
    ) -> Vec<Drain> {
        let old = history.old.iter().map(|generation| &generation.sets);
        let generations = [&history.sets].into_iter().chain(old).enumerate();
        let mut superseded = Version(i64::MAX);
        generations
            .map(|(generation, sets)| {
                let start = LogSet::local_start(sets);
                let end = std::mem::replace(&mut superseded, start);
                (generation, sets, start, end)
            })
            .filter(|(_, _, start, _)| *start <= goal.up_to)
            .flat_map(|(generation, sets, _, end)| {
                let regional = (0..sets.len()).filter(|set| sets[*set].locality == region);
                regional.flat_map(move |set| {
                    let routers = sets[set].routers;
                    let drains = (0..routers.len()).map(move |worker| Drain {
                        generation,
                        set,
                        worker,
                        kind: Kind::Router,
                    });
                    drains.filter(move |drain| {
                        let log = routers[drain.worker];
                        let target = Target { log, tag };
                        !self.is_emptied(target, end) && self.raise(target, goal) == Demand::New
                    })
                })
            })
            .collect()
    }

    fn is_emptied(&self, router: Target, end: Version) -> bool {
        let popped = self.routers.borrow();
        popped.get(&router).is_some_and(|popped| *popped >= end)
    }

    fn raise(&self, target: Target, goal: Goal) -> Demand {
        let mut outstanding = self.outstanding.borrow_mut();
        let current = outstanding.entry(target).or_default();
        let demand = match current.up_to {
            Version(0) => Demand::New,
            _ => Demand::Joined,
        };
        *current = match current.up_to < goal.up_to {
            true => goal,
            false => *current,
        };
        demand
    }

    async fn advance(
        &self,
        host: &impl Host,
        log: &impl Log,
        tag: Tag,
        kind: Kind,
        last: Version,
    ) -> Result<Draining, Fault> {
        let target = Target { log: log.id(), tag };
        let goal = self.outstanding.borrow().get(&target).copied();
        match goal.filter(|goal| goal.up_to > last) {
            None => {
                self.outstanding.borrow_mut().remove(&target);
                Ok(Draining::Finished)
            }
            Some(goal) => match log.pop(tag, goal) {
                None => Ok(Draining::Finished),
                Some(popping) => self.settle(host, log, tag, kind, goal, popping.await),
            },
        }
    }

    fn settle(
        &self,
        host: &impl Host,
        log: &impl Log,
        tag: Tag,
        kind: Kind,
        goal: Goal,
        popped: Result<(), Fault>,
    ) -> Result<Draining, Fault> {
        let log = log.id();
        match (popped, kind) {
            (Ok(()), Kind::Server) => Ok(Draining::After(goal.up_to)),
            (Ok(()), Kind::Router) => {
                let target = Target { log, tag };
                self.routers.borrow_mut().insert(target, goal.up_to);
                Ok(Draining::After(goal.up_to))
            }
            (Err(fault), _) if fault.code == ErrorCode::OPERATION_CANCELLED => Err(fault),
            (Err(fault), _) => {
                let severity = match fault.code {
                    BROKEN_PROMISE => Severity::Info,
                    _ => Severity::Error,
                };
                let event = Event::new(severity, c"LogPopError").because(fault);
                host.report(event.detail(c"Log", log.abbreviated()));
                Ok(Draining::Finished)
            }
        }
    }
}
