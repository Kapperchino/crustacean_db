use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;
use futures::try_join;

use crate::{
    identity::Id,
    jobs::Job,
    mover::{Mover, Readiness, shard_ready},
    transfer::{all_end, all_succeed, within},
};

pub struct Arrival<S> {
    pub id: Id,
    ready: Job,
    _server: S,
}

impl<S: Clone + 'static> Arrival<S> {
    fn expect<M: Mover<Server = S>>(
        mover: &M,
        server: S,
        keys: &KeyRange,
        version: Version,
    ) -> Self {
        let (id, keys) = (mover.server_id(&server), keys.clone());
        let ready = shard_ready(
            mover.clone(),
            server.clone(),
            keys,
            version,
            Readiness::Readable,
        );
        Self {
            id,
            ready: Job::start(ready),
            _server: server,
        }
    }

    pub fn is_ready(&self) -> bool {
        matches!(self.ready.outcome().outcome(), Some(Ok(())))
    }
}

pub struct Arrivals<S> {
    pub servers: Vec<Arrival<S>>,
    pub twins: Vec<Arrival<S>>,
}

impl<S> Default for Arrivals<S> {
    fn default() -> Self {
        Self {
            servers: Vec::new(),
            twins: Vec::new(),
        }
    }
}

impl<S: Clone + 'static> Arrivals<S> {
    pub fn expect<M: Mover<Server = S>>(
        mover: &M,
        servers: Vec<S>,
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
        let jobs = |arrivals: &[Arrival<S>]| -> Vec<Job> {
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

    pub fn everyone(arrivals: &[Arrival<S>]) -> Vec<Id> {
        arrivals.iter().map(|arrival| arrival.id).collect()
    }

    pub fn ready(arrivals: &[Arrival<S>]) -> Vec<Id> {
        let ready = arrivals.iter().filter(|arrival| arrival.is_ready());
        ready.map(|arrival| arrival.id).collect()
    }
}
