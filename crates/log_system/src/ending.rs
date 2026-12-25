use std::collections::BTreeSet;

use crustacean_core::version::Version;

use crate::{
    durability::Durable,
    history::{History, LogSet},
    takeover::Origin,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Recovery {
    pub recover_at: Version,
    pub known_committed: Version,
    pub known_committed_everywhere: Version,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Ending {
    pub end: Option<Version>,
    pub known_committed: Version,
}

impl Ending {
    pub fn revise(&mut self, sets: &[Durable]) -> Option<Recovery> {
        let known = sets.iter().map(|durable| durable.known_committed);
        let latest = sets.iter().map(|durable| durable.end).max();
        self.known_committed = known.clone().fold(self.known_committed, Version::max);
        latest
            .filter(|latest| *latest > Version(0))
            .filter(|latest| self.end.is_none_or(|end| *latest < end))?;
        let recover_at = sets.iter().map(|durable| durable.end).min()?;
        self.end = Some(recover_at);
        self.known_committed = self.known_committed.min(recover_at);
        Some(Recovery {
            recover_at,
            known_committed: self.known_committed,
            known_committed_everywhere: known.min()?,
        })
    }
}

pub fn extra_locks(history: &History) -> Vec<Origin> {
    let mut locked: BTreeSet<i8> = history.sets.iter().map(|set| set.locality.0).collect();
    let partitioned = !history.sets.iter().any(LogSet::holds_every_region);
    let old = history.old.iter().enumerate();
    old.flat_map(|(index, generation)| {
        let sets = generation.sets.iter().enumerate();
        sets.map(move |(set, logs)| (index + 1, set, logs))
    })
    .take_while(|(_, _, logs)| partitioned && !logs.holds_every_region())
    .filter(|(_, _, logs)| locked.insert(logs.locality.0))
    .map(|(generation, set, _)| Origin { generation, set })
    .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recruiter {
    Primary,
    Remote,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stage {
    pub generation: usize,
    pub start: Version,
}

pub fn router_stages(history: &History, start: Version, recruiter: Recruiter) -> Vec<Stage> {
    let current = match recruiter {
        Recruiter::Primary => Some(Stage {
            generation: 0,
            start: start.max(LogSet::local_start(&history.sets)),
        }),
        Recruiter::Remote => None,
    };
    let mut newer = current.map_or(Version(i64::MAX), |stage| stage.start);
    let old = history.old.iter().enumerate();
    let older = old
        .map(|(index, generation)| {
            let began = LogSet::local_start(&generation.sets);
            let routed = generation.router_tags > 0 && began < newer;
            newer = start.max(began);
            routed.then_some(Stage {
                generation: index + 1,
                start: newer,
            })
        })
        .take_while(Option::is_some)
        .flatten();
    current.into_iter().chain(older).collect()
}
