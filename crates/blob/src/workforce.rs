use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[repr(transparent)]
pub struct WorkerId(pub [u64; 2]);

impl WorkerId {
    pub const NOBODY: Self = Self([0; 2]);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Refusal {
    Full,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Failure {
    pub worker: WorkerId,
    pub refusal: Refusal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Coin {
    Heads,
    Tails,
}

#[derive(Clone, Debug, Default)]
pub struct Workforce {
    loads: BTreeMap<WorkerId, i64>,
}

impl Workforce {
    pub fn hire(&mut self, worker: WorkerId) {
        self.loads.insert(worker, 0);
    }

    pub fn dismiss(&mut self, worker: WorkerId) {
        self.loads.remove(&worker);
    }

    pub fn weigh(&mut self, worker: WorkerId, granules: i64) {
        self.loads.entry(worker).and_modify(|load| *load = granules);
    }

    pub fn shift(&mut self, worker: WorkerId, granules: i64) {
        self.loads
            .entry(worker)
            .and_modify(|load| *load += granules);
    }

    pub fn may_avoid(&self, failure: Option<Failure>) -> bool {
        self.loads.len() >= 2 && failure.is_some_and(|failure| failure.refusal == Refusal::Full)
    }

    pub fn candidates(
        &self,
        order: &[WorkerId],
        failure: Option<Failure>,
        coin: Coin,
    ) -> Vec<WorkerId> {
        let shunned = failure
            .filter(|_| self.loads.len() >= 2)
            .map(|failure| failure.worker);
        let willing = || {
            order
                .iter()
                .copied()
                .filter(move |worker| Some(*worker) != shunned)
        };
        let anyone = self.may_avoid(failure) && coin == Coin::Heads;
        match anyone {
            true => willing().collect(),
            false => {
                let load = |worker: &WorkerId| self.loads.get(worker);
                let least = willing().filter_map(|worker| load(&worker)).min();
                willing().filter(|worker| load(worker) == least).collect()
            }
        }
    }
}
