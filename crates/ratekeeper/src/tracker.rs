use crate::{
    backlog::{Backlog, Folding},
    counter::BusyTag,
    smoother::Smoother,
    table::Table,
    tag::Tag,
    world::{
        Admission, Locality, LogReport, Significance, StorageReport, TagCost, WriteBill, WriteCost,
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Silent,
    Responding,
}

#[derive(Debug)]
pub struct StorageTracker {
    pub locality: Locality,
    pub standing: Standing,
    pub admission: Admission,
    pub backlog: Backlog,
    pub version: i64,
    pub busy_reads: Vec<BusyTag>,
    pub busy_writes: Vec<BusyTag>,
    latest_version: Smoother,
    durable_version: Smoother,
    costs: Table<Tag, WriteCost>,
    total_cost: u64,
}

impl StorageTracker {
    pub fn new(locality: Locality, folding: Folding) -> Self {
        Self {
            locality,
            standing: Standing::Silent,
            admission: Admission::Closed,
            backlog: Backlog::new(folding),
            version: 0,
            busy_reads: Vec::new(),
            busy_writes: Vec::new(),
            latest_version: Smoother::new(folding.usual),
            durable_version: Smoother::new(folding.usual),
            costs: Table::default(),
            total_cost: 0,
        }
    }

    pub fn absorb(&mut self, report: StorageReport, admission: Admission, now: f64) -> Option<f64> {
        let growth = self.backlog.absorb(report.queue, now);
        [
            (&mut self.latest_version, report.version),
            (&mut self.durable_version, report.durable_version),
        ]
        .into_iter()
        .for_each(|(smoother, version)| match growth {
            Some(_) => smoother.set_total(version as f64, now),
            None => smoother.reset(version as f64),
        });
        self.standing = Standing::Responding;
        self.admission = admission;
        self.version = report.version;
        self.busy_reads = report.busiest;
        growth
    }

    pub fn durability_lag(&self, now: f64) -> i64 {
        (self.latest_version.estimate(now) - self.durable_version.estimate(now)) as i64
    }

    pub fn add_cost(&mut self, tag: &Tag, cost: WriteCost) {
        let known = self.costs.get_or_insert_with(tag, WriteCost::default);
        known.operations = known.operations.wrapping_add(cost.operations);
        known.cost = known.cost.wrapping_add(cost.cost);
        self.total_cost = self.total_cost.wrapping_add(cost.cost);
    }

    pub fn bill(&mut self, elapsed: f64, least_rate: i64) -> WriteBill {
        let total_cost = std::mem::take(&mut self.total_cost);
        let (rate, busiest) = self
            .costs
            .drain()
            .into_iter()
            .map(|(tag, cost)| (cost.cost as f64 / elapsed, TagCost { tag, cost }))
            .fold((0.0, None), |(most, busiest), (rate, cost)| {
                match rate > most {
                    true => (rate, Some(cost)),
                    false => (most, busiest),
                }
            });
        self.busy_writes = busiest
            .iter()
            .filter(|_| rate > least_rate as f64)
            .map(|busiest| BusyTag {
                tag: busiest.tag.clone(),
                rate,
                busyness: busiest.cost.cost as f64 / total_cost as f64,
            })
            .collect();
        let significance = match self.busy_writes.is_empty() {
            true => Significance::Minor,
            false => Significance::Major,
        };
        WriteBill {
            elapsed,
            busiest,
            significance,
            total_cost,
        }
    }
}

#[derive(Debug)]
pub struct LogTracker {
    pub standing: Standing,
    pub backlog: Backlog,
    pub version: i64,
}

impl LogTracker {
    pub fn new(folding: Folding) -> Self {
        Self {
            standing: Standing::Silent,
            backlog: Backlog::new(folding),
            version: 0,
        }
    }

    pub fn absorb(&mut self, report: LogReport, now: f64) -> Option<f64> {
        self.standing = Standing::Responding;
        self.version = report.version;
        self.backlog.absorb(report.queue, now)
    }
}
