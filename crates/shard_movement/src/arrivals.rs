use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;
use futures::try_join;

use crate::{
    identity::Id,
    jobs::Job,
    mover::{Mover, Readiness, shard_ready},
    transfer::{all_end, all_succeed, within},
};

pub struct Arrival {
    pub server: Id,
    ready: Job,
}

impl Arrival {
    fn expect<M: Mover>(mover: &M, server: M::Server, keys: &KeyRange, version: Version) -> Self {
        let (id, keys) = (mover.server_id(&server), keys.clone());
        let ready = shard_ready(mover.clone(), server, keys, version, Readiness::Readable);
        Self {
            server: id,
            ready: Job::start(ready),
        }
    }

    pub fn is_ready(&self) -> bool {
        matches!(self.ready.outcome().outcome(), Some(Ok(())))
    }
}

#[derive(Default)]
pub struct Arrivals {
    pub servers: Vec<Arrival>,
    pub twins: Vec<Arrival>,
}

impl Arrivals {
    pub fn expect<M: Mover>(
        mover: &M,
        servers: Vec<M::Server>,
        keys: &KeyRange,
        version: Version,
        awaits_twin: impl Fn(Id) -> bool,
    ) -> Self {
        let mut arrivals = Self::default();
        servers.into_iter().for_each(|server| {
            let twin = mover
                .twin(mover.server_id(&server))
                .filter(|twin| awaits_twin(mover.server_id(twin)));
            let expect = |server| Arrival::expect(mover, server, keys, version);
            arrivals.servers.push(expect(server));
            arrivals.twins.extend(twin.map(expect));
        });
        arrivals
    }

    pub async fn settle<M: Mover>(&self, mover: &M) -> Result<(), Fault> {
        let jobs = |arrivals: &[Arrival]| -> Vec<Job> {
            arrivals
                .iter()
                .map(|arrival| arrival.ready.clone())
                .collect()
        };
        let servers = all_succeed(&jobs(&self.servers));
        let twins = all_end(&jobs(&self.twins));
        let everything = async { try_join!(servers, twins) };
        within(mover, mover.rules().ready_timeout, everything).await?;
        Ok(())
    }

    pub fn everyone(arrivals: &[Arrival]) -> Vec<Id> {
        arrivals.iter().map(|arrival| arrival.server).collect()
    }

    pub fn ready(arrivals: &[Arrival]) -> Vec<Id> {
        let ready = arrivals.iter().filter(|arrival| arrival.is_ready());
        ready.map(|arrival| arrival.server).collect()
    }
}
