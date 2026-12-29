use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    last_first::gathered,
    priority::Priority,
};
use futures::future::try_join_all;

use crate::refusal::Refusal;

const SCANTY: usize = 3;

const FIRST: Site = Site {
    component: "ClusterRecovery",
    number: 1263,
};

const LATER: Site = Site {
    component: "ClusterRecovery",
    number: 1284,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Position {
    Middle,
    Last,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Milestone {
    StateSent,
    ResolversReady,
}

pub trait Passage {
    fn last_key(&self) -> Option<Bytes>;
    fn weight(&self) -> i64;
}

#[derive(Clone, Copy, Debug)]
pub struct Bandwidth {
    pub rows: usize,
    pub outstanding: i64,
}

pub trait Envoy {
    type Host: Host;
    type Passage: Passage;
    fn host(&self) -> &Self::Host;
    fn version(&self) -> Version;
    fn read(&self, after: Option<Bytes>, rows: usize) -> Result<Self::Passage, Fault>;
    fn send(&self, passage: &Self::Passage, sequence: i64, position: Position) -> Operation<()>;
    fn mark(&self, milestone: Milestone);
    fn resolvers(&self) -> usize;
    fn prime(&self, resolver: usize) -> Operation<()>;
}

struct Cargo<P> {
    passage: P,
    last_key: Bytes,
}

impl<P: Passage> Cargo<P> {
    fn new(passage: P) -> Option<Self> {
        passage
            .last_key()
            .map(|last_key| Self { passage, last_key })
    }
}

#[derive(Default)]
struct Fleet {
    under_way: Vec<Operation<()>>,
    weight: i64,
}

impl Fleet {
    fn launch(mut self, sending: Operation<()>, weight: i64) -> Self {
        self.under_way.push(sending);
        Self {
            weight: self.weight + weight,
            ..self
        }
    }

    async fn settled(self) -> Result<Self, Fault> {
        gathered(self.under_way).await?;
        Ok(Self::default())
    }

    async fn within(self, bandwidth: Bandwidth) -> Result<Self, Fault> {
        match self.weight > bandwidth.outstanding {
            true => self.settled().await,
            false => Ok(self),
        }
    }
}

pub struct Induction<E> {
    pub envoy: E,
    pub bandwidth: Bandwidth,
}

impl<E: Envoy> Induction<E> {
    pub async fn run(self) -> Result<(), Fault> {
        (self.envoy.version() != Version(0))
            .then_some(())
            .ok_or_else(|| Refusal::contradiction("the recovery transaction has a version"))?;
        self.send_state().await?;
        self.envoy.mark(Milestone::StateSent);
        let resolvers = 0..self.envoy.resolvers();
        try_join_all(resolvers.map(|resolver| self.envoy.prime(resolver))).await?;
        self.envoy.mark(Milestone::ResolversReady);
        Ok(())
    }

    fn read(&self, site: Site, after: Option<Bytes>) -> Result<Option<Cargo<E::Passage>>, Fault> {
        let rows = match self.envoy.host().misbehaves(site, Odds::Usual) {
            true => SCANTY,
            false => self.bandwidth.rows,
        };
        self.envoy.read(after, rows).map(Cargo::new)
    }

    async fn send_state(&self) -> Result<(), Fault> {
        let mut fleet = Fleet::default();
        let mut sequence = 0;
        let mut waiting = self.read(FIRST, None)?;
        while let Some(Cargo { passage, last_key }) = waiting {
            let next = self.read(LATER, Some(last_key))?;
            let position = next.as_ref().map_or(Position::Last, |_| Position::Middle);
            let sending = self.envoy.send(&passage, sequence, position);
            fleet = fleet
                .launch(sending, passage.weight())
                .within(self.bandwidth)
                .await?;
            sequence += 1;
            waiting = next;
            if let Some(turn) = self.envoy.host().give_way(Priority::DEFAULT_YIELD) {
                turn.await?;
            }
        }
        fleet.settled().await.map(drop)
    }
}
