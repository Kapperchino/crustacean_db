use crate::uid::Uid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Charge {
    pub server: Uid,
    pub cost: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClearCost {
    pub mutation: i32,
    pub cost: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct WritePrice {
    pub transaction: f64,
    pub write: f64,
    pub sample: f64,
}

impl WritePrice {
    pub fn odds(&self) -> f64 {
        assert!(self.transaction > 0.0, "a sampled transaction has a cost");
        let samples = (self.transaction / self.sample.max(1.0)).max(1.0);
        samples * self.write / self.transaction
    }

    pub fn charges(&self, servers: &[Uid]) -> Vec<Charge> {
        let cost = (self.write.max(self.sample) / servers.len() as f64) as u64;
        let charge = |server: &Uid| Charge {
            server: *server,
            cost,
        };
        servers.iter().map(charge).collect()
    }
}

pub struct ClearCharges {
    pub used: usize,
    pub charges: Vec<Charge>,
}

impl ClearCharges {
    pub fn new(mutation: i32, costs: &[ClearCost], teams: &[Vec<Uid>]) -> Self {
        let priced: Vec<_> = costs
            .iter()
            .take_while(|clear| clear.mutation == mutation)
            .zip(teams)
            .collect();
        Self {
            used: priced.len(),
            charges: priced
                .into_iter()
                .flat_map(|(clear, team)| {
                    team.iter().map(|server| Charge {
                        server: *server,
                        cost: clear.cost,
                    })
                })
                .collect(),
        }
    }
}
