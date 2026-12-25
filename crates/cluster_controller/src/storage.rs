use std::collections::BTreeSet;

use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    host::Host,
};

use crate::{
    class::{Fitness, Role},
    locality::Label,
    refusal::Refusal,
    worker::{Disk, Reach, Worker, Workforce},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Barrier {
    Open,
    SecondaryAddress,
    PrimaryAddress,
    BothAddresses,
}

impl Barrier {
    fn spares_primary(self) -> bool {
        matches!(self, Self::Open | Self::SecondaryAddress)
    }

    fn spares_secondary(self) -> bool {
        matches!(self, Self::Open | Self::PrimaryAddress)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Urgency {
    Ordinary,
    Critical,
}

#[derive(Clone, Debug)]
pub struct StorageRequest<'a> {
    pub excluded_zones: BTreeSet<Label<'a>>,
    pub data_centers: BTreeSet<Label<'a>>,
    pub barriers: Vec<Barrier>,
    pub urgency: Urgency,
}

impl StorageRequest<'_> {
    fn spares_zone(&self, worker: &Worker) -> bool {
        !self.excluded_zones.contains(&worker.zone())
    }

    fn includes(&self, worker: &Worker) -> bool {
        self.data_centers.is_empty() || self.data_centers.contains(&worker.data_center())
    }

    fn admits(&self, worker: &Worker) -> bool {
        worker.is_reachable(Reach::Restarting)
            && worker.disk == Disk::Recovered
            && self.spares_zone(worker)
            && self.includes(worker)
            && self.barriers[worker.index].spares_primary()
    }

    fn describe(&self, worker: &Worker, event: Event) -> Event {
        let barrier = self.barriers[worker.index];
        let fitness = worker.fitness(Role::Storage);
        [
            (c"WorkerAvailable", worker.is_reachable(Reach::Restarting)),
            (c"RecoverDiskFiles", worker.disk == Disk::Recovered),
            (c"NotExcludedMachine", self.spares_zone(worker)),
            (c"IncludeDC", self.includes(worker)),
            (c"NotExcludedAddress", barrier.spares_primary()),
            (c"NotExcludedAddress2", barrier.spares_secondary()),
            (c"MachineFitnessMatch", fitness <= Fitness::Unset),
        ]
        .into_iter()
        .fold(
            event.detail(c"Worker", worker.contact.primary.to_string()),
            |event, (name, holds)| event.detail(name, i64::from(holds)),
        )
        .detail(c"MachineFitness", fitness as i64)
    }
}

pub struct Hosts<'c, 'a, H> {
    pub host: H,
    pub workforce: &'c Workforce<'a>,
}

impl<'c, 'a, H: Host> Hosts<'c, 'a, H> {
    pub fn storage_host(&self, request: &StorageRequest) -> Result<&'c Worker<'a>, Refusal> {
        let fitness = |worker: &Worker| worker.fitness(Role::Storage);
        let attempt = Event::new(Severity::Verbose, c"RecruitStorageTry").by(Reporter::Nobody);
        let mut suitable = self
            .workforce
            .iter()
            .inspect(|worker| {
                self.host
                    .mention(attempt.clone(), |event| request.describe(worker, event));
            })
            .filter(|worker| request.admits(worker))
            .filter(|worker| request.barriers[worker.index] == Barrier::Open)
            .filter(|worker| fitness(worker) <= Fitness::Unset);
        let desperate = self
            .workforce
            .iter()
            .filter(|_| request.urgency == Urgency::Critical)
            .filter(|worker| request.admits(worker) && fitness(worker) < Fitness::Never)
            .min_by_key(|worker| fitness(worker));
        suitable.next().or(desperate).ok_or(Refusal::NoMoreServers)
    }

    pub fn blob_host(
        &self,
        data_center: Label,
        barriers: &[Barrier],
    ) -> Result<&'c Worker<'a>, Refusal> {
        self.workforce
            .iter()
            .filter(|worker| worker.is_reachable(Reach::Restarting))
            .filter(|worker| worker.data_center() == data_center)
            .filter(|worker| barriers[worker.index] == Barrier::Open)
            .find(|worker| worker.fitness(Role::BlobWorker) == Fitness::Best)
            .ok_or(Refusal::NoMoreServers)
    }
}
