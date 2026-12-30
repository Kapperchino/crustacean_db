use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_native_client::{
    chart::Direction,
    cost::{Clear, Tariff},
    settings::Setting,
    transacting::{Costing, Effort, estimate},
};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use crustacean_wire::interface::proxy::{ClearCost, CommitCostEstimate, MutationRecord};
use futures::{FutureExt, future::ready};

use crate::{
    atlas::channel,
    attempt::Attempt,
    locating::{Bearing, keepers_of_range},
    options::Clears,
    surveying::estimated_bytes,
    trail::Trail,
};

const SAMPLE_COST: &[u8] = b"config/transaction_tag_sample_cost";

struct Bill {
    attempt: Rc<Attempt>,
    mutations: Vec<MutationRecord>,
    operations: Cell<i32>,
    total: Cell<u64>,
    clears: RefCell<Vec<Clear>>,
    expensive: Cell<u32>,
    range: RefCell<KeyRange>,
    bytes: Cell<i64>,
    shards: Cell<usize>,
    estimate: RefCell<Option<CommitCostEstimate>>,
}

#[derive(Clone)]
struct Estimator(Rc<Bill>);

fn increase<T: Copy + std::ops::Add<Output = T>>(count: &Cell<T>, step: T) {
    count.set(count.get() + step);
}

impl Estimator {
    fn count(&self, place: usize, cost: u64) {
        self.0.clears.borrow_mut().push(Clear {
            index: place as i32,
            cost,
        });
        increase(&self.0.total, cost);
    }

    fn tariff(&self) -> &Tariff {
        &self.0.attempt.database().tuning().tariff
    }

    fn is_sampled(&self) -> bool {
        let settings = self.0.attempt.database().settings();
        let sample = match settings.find(SAMPLE_COST) {
            Some(Setting::Double(cost)) => cost,
            _ => self.tariff().sample as f64,
        };
        sample > 0.0 && self.uniform() <= self.0.total.get() as f64 / sample
    }
}

impl Hosted for Estimator {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.attempt.database().host()
    }
}

impl Costing for Estimator {
    fn mutations(&self) -> usize {
        self.0.mutations.len()
    }

    fn effort(&self, place: usize) -> Effort {
        let clears = self.0.attempt.options().clears;
        match (self.0.mutations[place].cleared(), clears) {
            (None, _) => Effort::Write,
            (Some(_), Clears::ByBytes) => Effort::ClearByBytes,
            (Some(_), Clears::ByShards) => Effort::ClearByShards,
        }
    }

    fn count_write(&self, place: usize) {
        let mutation = &self.0.mutations[place];
        let bytes = mutation.first.len() + mutation.second.len();
        increase(&self.0.operations, 1);
        increase(&self.0.total, self.tariff().write(bytes as u64));
    }

    fn begin_clear(&self, place: usize) {
        increase(&self.0.operations, 1);
        let cleared = self.0.mutations[place].cleared();
        cleared
            .into_iter()
            .for_each(|range| drop(self.0.range.replace(range)));
    }

    fn tenant(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn weigh(&self) -> Operation<()> {
        let bill = self.0.clone();
        async move {
            let (attempt, range) = (&bill.attempt, bill.range.borrow().clone());
            let domain = attempt.domain().await?;
            let bytes = estimated_bytes(attempt.database().clone(), range, domain);
            bill.bytes.set(bytes.await?);
            Ok(())
        }
        .boxed_local()
    }

    fn count_bytes(&self, place: usize) {
        self.count(place, self.tariff().write(self.0.bytes.get() as u64));
        increase(&self.0.expensive, 1);
    }

    fn locate(&self) -> Operation<()> {
        let bill = self.0.clone();
        async move {
            let (attempt, range) = (&bill.attempt, bill.range.borrow().clone());
            let bearing = Bearing {
                channel: channel::SHARD_STATE,
                version: attempt.version().promised().await?,
                generation: attempt.options().generation,
                domain: attempt.domain().await?,
                trail: Trail::from(&attempt.options().read),
            };
            let shards = keepers_of_range(
                attempt.database(),
                range.begin(),
                range.end(),
                Direction::Forward,
                attempt.database().tuning().most_rows,
                bearing,
            );
            bill.shards.set(shards.await?.len());
            Ok(())
        }
        .boxed_local()
    }

    fn count_shards(&self, place: usize) {
        let middle = self.0.attempt.database().middle_shard();
        let cost = self.tariff().cleared(self.0.shards.take(), middle);
        cost.into_iter().for_each(|cost| self.count(place, cost));
    }

    fn conclude(&self) {
        if self.is_sampled() {
            let total = self.0.total.get();
            let clears = self
                .tariff()
                .sampled(self.0.clears.take(), total, || self.uniform());
            let clears = clears.into_iter().map(|clear| ClearCost {
                index: clear.index,
                cost: clear.cost,
            });
            self.0.estimate.replace(Some(CommitCostEstimate {
                operations: self.0.operations.get(),
                write_costs: total,
                clear_costs: clears.collect(),
                expensive_estimates: self.0.expensive.get(),
            }));
        }
    }
}

pub async fn commit_cost(
    attempt: Rc<Attempt>,
    mutations: &[MutationRecord],
) -> Result<Option<CommitCostEstimate>, Fault> {
    let nowhere = KeyRange::single(Bytes::new());
    let estimator = Estimator(Rc::new(Bill {
        attempt,
        mutations: mutations.iter().map(MutationRecord::expanded).collect(),
        operations: Cell::default(),
        total: Cell::default(),
        clears: RefCell::default(),
        expensive: Cell::default(),
        range: RefCell::new(nowhere),
        bytes: Cell::default(),
        shards: Cell::default(),
        estimate: RefCell::default(),
    }));
    estimate(estimator.clone()).await?;
    Ok(estimator.0.estimate.take())
}
