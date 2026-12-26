#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Tariff {
    pub page: u64,
    pub writes_per_read: f64,
    pub sample: u64,
    pub partial_shard: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Clear {
    pub index: i32,
    pub cost: u64,
}

impl Tariff {
    fn pages(&self, bytes: u64) -> u64 {
        bytes.saturating_sub(1) / self.page + 1
    }

    pub fn read(&self, bytes: u64) -> u64 {
        self.pages(bytes) * self.page
    }

    pub fn write(&self, bytes: u64) -> u64 {
        (self.writes_per_read * self.page as f64 * self.pages(bytes) as f64) as u64
    }

    pub fn cleared(&self, shards: usize, middle_shard: f64) -> Option<u64> {
        match shards {
            0 => None,
            1 => Some(self.partial_shard as u64),
            shards => {
                let middle = (shards as u64 - 2).wrapping_mul(middle_shard as i64 as u64);
                Some((self.partial_shard as u64 * 2).wrapping_add(middle))
            }
        }
    }

    pub fn sampled(
        &self,
        clears: Vec<Clear>,
        total: u64,
        mut chance: impl FnMut() -> f64,
    ) -> Vec<Clear> {
        let total_cost = total as f64;
        let scale = total_cost / (self.sample as f64).max(1.0);
        let odds = |clear: &Clear| match total >= self.sample {
            true => clear.cost as f64 * scale / total_cost,
            false => clear.cost as f64 / total_cost,
        };
        clears
            .into_iter()
            .filter(|clear| chance() < odds(clear))
            .map(|clear| Clear {
                cost: clear.cost.max(self.sample),
                ..clear
            })
            .collect()
    }
}
