use std::{
    cmp::Ordering,
    collections::{BTreeSet, HashMap},
};

use crate::roster::ServerId;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Setup {
    Outdated,
    Current,
}

#[derive(Clone, Copy, Debug)]
pub struct Candidate {
    pub setup: Setup,
    pub created: f64,
}

impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.setup
            .cmp(&other.setup)
            .then(self.created.total_cmp(&other.created))
    }
}

impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Candidate {}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Place {
    candidate: Candidate,
    server: ServerId,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Demand {
    Anyone,
    Necessary { now: f64, least_age: f64 },
}

impl Demand {
    fn admits(self, candidate: Candidate) -> bool {
        match (self, candidate.setup) {
            (Self::Anyone, _) | (Self::Necessary { .. }, Setup::Outdated) => true,
            (Self::Necessary { now, least_age }, Setup::Current) => {
                now - candidate.created > least_age
            }
        }
    }
}

#[derive(Default)]
pub struct WiggleQueue {
    line: BTreeSet<Place>,
    known: HashMap<ServerId, Candidate>,
}

impl WiggleQueue {
    pub fn is_empty(&self) -> bool {
        self.line.is_empty()
    }

    pub fn contains(&self, server: ServerId) -> bool {
        self.known.contains_key(&server)
    }

    pub fn add(&mut self, server: ServerId, candidate: Candidate) {
        let earlier = self.known.insert(server, candidate);
        assert_eq!(earlier, None, "a server waits once");
        self.line.insert(Place { candidate, server });
    }

    pub fn remove(&mut self, server: ServerId) {
        if let Some(candidate) = self.known.remove(&server) {
            self.line.remove(&Place { candidate, server });
        }
    }

    pub fn update(&mut self, server: ServerId, candidate: Candidate) {
        assert!(self.contains(server), "only a waiting server is updated");
        self.remove(server);
        self.add(server, candidate);
    }

    pub fn next(&mut self, demand: Demand) -> Option<ServerId> {
        let first = self.line.first().copied()?;
        demand.admits(first.candidate).then(|| {
            self.remove(first.server);
            first.server
        })
    }

    fn first_created(&self) -> Option<f64> {
        self.line.first().map(|place| place.candidate.created)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
#[repr(C)]
pub struct Period {
    pub start: f64,
    pub finish: f64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
#[repr(C)]
pub struct Progress {
    pub round: Period,
    pub wiggle: Period,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Round {
    Ongoing,
    Complete,
}

impl Progress {
    pub fn begin(&mut self, now: f64) {
        self.wiggle.start = now;
        if self.round.finish >= self.round.start {
            self.round.start = now;
        }
    }

    pub fn finish(&mut self, now: f64, queue: &WiggleQueue) -> Round {
        self.wiggle.finish = now;
        match queue
            .first_created()
            .is_some_and(|created| created < self.round.start)
        {
            true => Round::Ongoing,
            false => {
                self.round.finish = now;
                Round::Complete
            }
        }
    }
}
