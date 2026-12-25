use std::{
    cmp::{Ordering, Reverse},
    ffi::CStr,
    fmt::{Display, Formatter, Result},
};

use crustacean_runtime::{
    event::{Event, Reporter},
    host::Host,
};

use crate::{
    class::{Fitness, Role},
    usage::{Employment, Usage},
    worker::{Health, Worker},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rating {
    pub role: Role,
    pub worst: Fitness,
    pub used: i32,
    pub count: i32,
    pub health: Health,
    pub best: Fitness,
}

impl Display for Rating {
    fn fmt(&self, formatter: &mut Formatter) -> Result {
        write!(
            formatter,
            "{} {} {} {} {}",
            self.worst as i32, self.used, self.count, self.health as i32, self.best as i32
        )
    }
}

pub fn compare_ratings(ratings: &[Rating], others: &[Rating]) -> Ordering {
    ratings
        .iter()
        .zip(others)
        .map(|(rating, other)| rating.compare(other))
        .find(|order| order.is_ne())
        .unwrap_or(Ordering::Equal)
}

impl Rating {
    pub fn expected(role: Role, fitness: Fitness, count: i32) -> Self {
        Self {
            role,
            worst: fitness,
            used: 1,
            count,
            health: Health::Sound,
            best: fitness,
        }
    }

    pub fn of(role: Role, workers: &[&Worker], usage: &Usage, host: &impl Host) -> Self {
        let nobody = Self {
            role,
            worst: Fitness::Good,
            used: 1,
            count: 0,
            health: Health::Sound,
            best: Fitness::Never,
        };
        workers.iter().fold(nobody, |rating, worker| {
            rating.joined_by(worker, usage, host)
        })
    }

    fn joined_by(self, worker: &Worker, usage: &Usage, host: &impl Host) -> Self {
        let fitness = worker.fitness(self.role);
        let report = |kind: &'static CStr| {
            let event = Event::error(kind).by(Reporter::Nobody);
            host.report(event.detail(c"ProcessId", worker.process));
        };
        let used = match usage.employment(worker.process) {
            Employment::Employed(used) => used,
            Employment::Unrecorded => {
                report(c"UsedNotFound");
                0
            }
            Employment::Idle => {
                report(c"UsedIsZero");
                0
            }
        };
        assert!(used > 0, "a recruited worker is counted as used");
        Self {
            worst: self.worst.max(fitness),
            used: match fitness.cmp(&self.worst) {
                Ordering::Greater => used,
                Ordering::Equal => self.used.max(used),
                Ordering::Less => self.used,
            },
            count: self.count + 1,
            health: match self.role {
                Role::Log => self.health.max(worker.health),
                _ => Health::Sound,
            },
            best: self.best.min(fitness),
            ..self
        }
    }

    pub fn compare(&self, other: &Self) -> Ordering {
        let settled = (self.worst, self.used, Reverse(self.count), self.health).cmp(&(
            other.worst,
            other.used,
            Reverse(other.count),
            other.health,
        ));
        match self.role {
            Role::Log | Role::LogRouter => settled,
            _ => settled.then(self.best.cmp(&other.best)),
        }
    }

    pub fn is_better_than(&self, other: &Self) -> bool {
        self.compare(other).is_lt()
    }

    pub fn is_missed_by(&self, actual: &Self) -> bool {
        let demanded = (self.worst, self.used, self.health);
        self.count > actual.count || demanded < (actual.worst, actual.used, actual.health)
    }

    pub fn matches(&self, other: &Self) -> bool {
        Self {
            role: other.role,
            ..*self
        } == *other
    }

    pub fn short_of(self, count: i32) -> Self {
        match self.count.cmp(&count) {
            Ordering::Less => Self {
                worst: Fitness::Never,
                ..self
            },
            Ordering::Equal | Ordering::Greater => self,
        }
    }
}
