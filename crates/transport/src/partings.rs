use std::collections::VecDeque;

use crustacean_core::{
    address::Address,
    chained::{ChainedMap, ChainedSet},
};

struct Parting {
    at: f64,
    address: Address,
}

pub struct Partings {
    memory: f64,
    history: VecDeque<Parting>,
    counts: ChainedMap<Address, i64>,
}

impl Partings {
    pub fn remembered_for(memory: f64) -> Self {
        Self {
            memory,
            history: VecDeque::new(),
            counts: ChainedMap::default(),
        }
    }

    pub fn note(&mut self, now: f64, address: Address) {
        let count = self.count(now, address);
        self.history.push_back(Parting { at: now, address });
        self.counts.insert(address, count + 1);
    }

    pub fn count(&mut self, now: f64, address: Address) -> i64 {
        self.forget_old(now);
        self.counts.get(&address).copied().unwrap_or_default()
    }

    pub fn recent(&mut self, now: f64) -> ChainedSet<Address> {
        self.forget_old(now);
        let mut recent = ChainedSet::default();
        self.counts.keys().for_each(|address| {
            recent.insert(*address, ());
        });
        recent
    }

    fn forget_old(&mut self, now: f64) {
        let oldest = now - self.memory;
        let old = self.history.partition_point(|parting| parting.at < oldest);
        for Parting { address, .. } in self.history.drain(..old) {
            match self.counts.get_mut(&address) {
                Some(count) if *count > 1 => *count -= 1,
                _ => {
                    self.counts.remove(&address);
                }
            }
        }
    }
}
