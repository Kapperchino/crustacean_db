use std::{
    collections::BTreeSet,
    fmt::{Display, Formatter, Result},
};

use crate::{
    address::Contact,
    class::{Fitness, ProcessClass, Role},
    locality::{DATA_CENTER, Label, Locality, ZONE},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct WorkerId(pub [u64; 2]);

impl Display for WorkerId {
    fn fmt(&self, formatter: &mut Formatter) -> Result {
        write!(formatter, "{:016x}", self.0[0])
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reach {
    Unreachable,
    Restarting,
    Steady,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disk {
    Recovering,
    Recovered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Health {
    Sound,
    Degraded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Welcome,
    Quarantined,
    Excluded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Tenure {
    Free,
    Singleton,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Candidacy {
    Eligible,
    Withdrawn,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Worker<'a> {
    pub index: usize,
    pub process: Label<'a>,
    pub id: WorkerId,
    pub contact: Contact,
    pub class: ProcessClass,
    pub reach: Reach,
    pub disk: Disk,
    pub health: Health,
    pub standing: Standing,
    pub tenure: Tenure,
    pub candidacy: Candidacy,
    pub locality: Locality<'a>,
}

impl<'a> Worker<'a> {
    pub fn zone(&self) -> Label<'a> {
        self.locality.label(ZONE)
    }

    pub fn data_center(&self) -> Label<'a> {
        self.locality.label(DATA_CENTER)
    }

    pub fn is_reachable(&self, demand: Reach) -> bool {
        self.reach >= demand
    }

    pub fn is_welcome(&self) -> bool {
        self.standing == Standing::Welcome
    }

    pub fn fitness(&self, role: Role) -> Fitness {
        self.class.fitness(role)
    }

    pub fn discounted_fitness(&self, role: Role) -> Fitness {
        match self.standing {
            Standing::Welcome => self.fitness(role),
            Standing::Quarantined | Standing::Excluded => self.fitness(role).max(Fitness::Excluded),
        }
    }

    pub fn configured_fitness(&self, role: Role) -> Fitness {
        match self.standing {
            Standing::Welcome | Standing::Quarantined => self.fitness(role),
            Standing::Excluded => self.fitness(role).max(Fitness::Excluded),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Workforce<'a>(Vec<Worker<'a>>);

impl<'a> Workforce<'a> {
    pub fn iter(&self) -> impl Iterator<Item = &Worker<'a>> {
        self.0.iter()
    }

    pub fn find(&self, process: Label) -> Option<&Worker<'a>> {
        let position = self
            .0
            .binary_search_by(|worker| worker.process.cmp(&process));
        position.ok().map(|index| &self.0[index])
    }

    pub fn data_centers(&self, demand: Reach) -> BTreeSet<Label<'a>> {
        self.iter()
            .filter(|worker| worker.is_reachable(demand) && worker.is_welcome())
            .map(Worker::data_center)
            .collect()
    }

    pub fn best_fitness(&self, role: Role, data_center: Label) -> Fitness {
        self.iter()
            .filter(|worker| worker.candidacy == Candidacy::Eligible)
            .filter(|worker| worker.data_center() == data_center)
            .map(|worker| worker.fitness(role))
            .min()
            .unwrap_or(Fitness::Never)
    }
}

impl<'a> FromIterator<Worker<'a>> for Workforce<'a> {
    fn from_iter<I: IntoIterator<Item = Worker<'a>>>(workers: I) -> Self {
        let mut sorted: Vec<Worker> = workers.into_iter().collect();
        sorted.sort_by_key(|worker| worker.process);
        Self(sorted)
    }
}
