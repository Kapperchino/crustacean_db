use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{Either, pending, select},
};

use crate::{
    admission::{Admission, CommitQuery},
    batcher::{Batcher, Fullness, Limits, Step, Urgency},
    proxy::{Meter, Proxy},
};

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Rules {
    pub limits: Limits,
    pub longest_interval: f64,
    pub admission: Admission,
}

pub struct Batch<Q> {
    queries: Vec<Q>,
    bytes: i64,
}

impl<Q> Default for Batch<Q> {
    fn default() -> Self {
        Self {
            queries: Vec::new(),
            bytes: 0,
        }
    }
}

impl<Q> Batch<Q> {
    pub fn queries(&self) -> &[Q] {
        &self.queries
    }

    pub fn bytes(&self) -> i64 {
        self.bytes
    }

    pub fn into_queries(mut self) -> Vec<Q> {
        std::mem::take(&mut self.queries)
    }

    fn push(&mut self, query: Q, bytes: i64) {
        self.queries.push(query);
        self.bytes += bytes;
    }
}

impl<Q> Drop for Batch<Q> {
    fn drop(&mut self) {
        while self.queries.pop().is_some() {}
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lever {
    Resting,
    Pulled,
}

pub trait BatchDesk: Proxy {
    type Query: CommitQuery;

    fn next_commit(&self) -> Operation<Self::Query>;
    fn batch_interval(&self) -> f64;
    fn held_bytes(&self) -> i64;
    fn hold(&self, bytes: i64);
    fn welcome(&self, query: &Self::Query);
    fn lever(&self) -> Lever;
    fn lever_moved(&self) -> Operation<()>;
    fn reset_lever(&self);
    fn commit(&self, batch: Batch<Self::Query>);
}

enum Turn<Q> {
    Arrived(Q),
    Due,
    Pulled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Filling,
    Closed,
}

impl From<Fullness> for Stage {
    fn from(fullness: Fullness) -> Self {
        match fullness {
            Fullness::Accepting => Self::Filling,
            Fullness::Full => Self::Closed,
        }
    }
}

struct Batching<P: BatchDesk> {
    proxy: P,
    rules: Rules,
    batcher: Batcher,
    batch: Batch<P::Query>,
    deadline: Operation<()>,
}

impl<P: BatchDesk> Batching<P> {
    fn pause(&self, seconds: f64) -> Operation<()> {
        let host = self.proxy.host();
        host.pause_about(seconds, Priority::PROXY_COMMIT_BATCHER)
    }

    fn longest_wait(&self) -> Operation<()> {
        match self.rules.longest_interval > 0.0 {
            true => self.pause(self.rules.longest_interval),
            false => pending().boxed_local(),
        }
    }

    async fn turn(&mut self) -> Result<Turn<P::Query>, Fault> {
        let arrival = self.proxy.next_commit();
        let lever = self.proxy.lever_moved();
        let others = select(&mut self.deadline, lever);
        match select(arrival, others).await {
            Either::Left((query, _)) => query.map(Turn::Arrived),
            Either::Right((Either::Left((due, _)), _)) => due.map(|()| Turn::Due),
            Either::Right((Either::Right((moved, _)), _)) => moved.map(|()| Turn::Pulled),
        }
    }

    fn receive(&mut self, query: P::Query) -> Stage {
        let bytes = query.bytes();
        let interval = self.proxy.batch_interval();
        self.proxy.count(Meter::TransactionsReceived);
        self.proxy.welcome(&query);
        let now = self.proxy.host().now();
        match self.batcher.receive(now, interval, bytes, query.position()) {
            Step::Join => {}
            Step::Open { wait } => self.deadline = self.pause(wait),
            Step::Replace { wait } => {
                self.dispatch();
                self.deadline = self.pause(wait);
            }
        }
        self.batch.push(query, bytes);
        self.proxy.hold(bytes);
        self.batcher.fullness().into()
    }

    fn hasten(&mut self) -> Result<Stage, Fault> {
        match self.proxy.lever() {
            Lever::Pulled => Ok(()),
            Lever::Resting => Err(Fault::violated(
                "the trigger is only reset between two batches",
            )),
        }?;
        match self.batcher.trigger(self.proxy.host().now()) {
            Urgency::Now => Ok(Stage::Closed),
            Urgency::Within(wait) => {
                let sooner = self.pause(wait);
                let deadline = std::mem::replace(&mut self.deadline, pending().boxed_local());
                self.deadline = select(deadline, sooner)
                    .map(|first| first.factor_first().0)
                    .boxed_local();
                Ok(Stage::Filling)
            }
        }
    }

    fn dispatch(&mut self) {
        self.proxy.reset_lever();
        self.proxy.commit(std::mem::take(&mut self.batch));
    }

    async fn fill(&mut self) -> Result<(), Fault> {
        let mut stage = Stage::from(self.batcher.fullness());
        while stage == Stage::Filling {
            stage = match self.turn().await? {
                Turn::Due => Stage::Closed,
                Turn::Pulled => self.hasten()?,
                Turn::Arrived(query) => {
                    let admitted = self.rules.admission.admit(&self.proxy, query);
                    admitted.map_or(Stage::Filling, |query| self.receive(query))
                }
            };
        }
        Ok(())
    }
}

pub async fn batch_commits<P: BatchDesk>(proxy: P, rules: Rules) -> Result<(), Fault> {
    let mut batching = Batching {
        proxy,
        rules,
        batcher: Batcher::new(rules.limits),
        batch: Batch::default(),
        deadline: pending().boxed_local(),
    };
    batching.pause(batching.proxy.batch_interval()).await?;
    loop {
        batching.deadline = batching.longest_wait();
        batching.fill().await?;
        batching.dispatch();
        batching.batcher.send(batching.proxy.host().now());
    }
}
