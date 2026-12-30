use std::rc::Rc;

use bytes::Bytes;
use crustacean_coordination::{
    coordinators::{Coordinators, majority},
    generation::Generation,
    identity::Identity,
    leader::Leader,
    register::Register,
};
use crustacean_core::error::ErrorCode;
use crustacean_native_coordinator::{
    requests::{CANDIDACY, FORWARD, HEARTBEAT, REGISTER_READ, REGISTER_WRITE},
    translation::{generation, identity, info, known_register, leader, uid, unique},
};
use crustacean_native_network::{
    cluster::{Cluster, Coordinator},
    seat::Seat,
    station::{Native, NativeNetwork},
};
use crustacean_runtime::{eventual::Eventual, fault::Fault, host::Operation, question::Question};
use crustacean_transport::station::Station;
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::KeyValue,
        configuration::LockRequest,
        coordination::{
            CandidacyRequest, ForwardRequest, HeartbeatRequest, RegisterReadRequest,
            RegisterWriteRequest,
        },
    },
    reply::Request,
};
use futures::FutureExt;

use super::city::digest;

const MALFORMED: Fault = Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID);
const LOCK: u64 = 24;

struct Council {
    network: NativeNetwork,
    cluster: Cluster,
    key: Bytes,
    places: Vec<Coordinator>,
}

#[derive(Clone)]
pub struct Electors(Rc<Council>);

impl Electors {
    pub fn of(network: &NativeNetwork, cluster: &Cluster) -> Self {
        Self(Rc::new(Council {
            network: network.clone(),
            key: Bytes::from(cluster.key.clone()),
            places: cluster.coordinators(),
            cluster: cluster.clone(),
        }))
    }

    fn seat<Q: Request>(&self, coordinator: usize, token: u64) -> Seat<Q>
    where
        Q::Reply: Clone + 'static,
    {
        Seat::at(&self.0.network, &self.0.places[coordinator], token)
    }

    fn parsed(connection: &Bytes) -> Result<Cluster, Fault> {
        let text = String::from_utf8_lossy(connection);
        text.parse().map_err(|_| MALFORMED)
    }
}

impl Coordinators for Electors {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.network.station()
    }

    fn fresh_identity(&self) -> Identity {
        identity(self.host().random_id())
    }

    fn count(&self) -> usize {
        self.0.places.len()
    }

    fn read(&self, coordinator: usize, asked: Generation) -> Question<Register> {
        let (seat, key) = (self.seat(coordinator, REGISTER_READ), self.0.key.clone());
        let answer = async move {
            let request = |reply| RegisterReadRequest {
                key: key.clone(),
                generation: unique(asked),
                reply,
            };
            seat.insist(request).await.map(known_register)
        };
        answer.boxed_local().into()
    }

    fn write(&self, coordinator: usize, asked: Generation, value: &Bytes) -> Question<Generation> {
        let seat = self.seat(coordinator, REGISTER_WRITE);
        let row = KeyValue {
            key: self.0.key.clone(),
            value: value.clone(),
        };
        let answer = async move {
            let request = |reply| RegisterWriteRequest {
                row: row.clone(),
                generation: unique(asked),
                reply,
            };
            seat.insist(request).await.map(generation)
        };
        answer.boxed_local().into()
    }

    fn stand(
        &self,
        coordinator: usize,
        candidate: &Leader,
        known: Identity,
        previous: Identity,
    ) -> Operation<Option<Leader>> {
        let (seat, key) = (self.seat(coordinator, CANDIDACY), self.0.key.clone());
        let candidate = info(candidate.clone());
        async move {
            let request = |reply| CandidacyRequest {
                key: key.clone(),
                candidate: candidate.clone(),
                known_leader: uid(known),
                previous: uid(previous),
                reply,
            };
            let nomination = seat.insist(request).await?;
            Ok(nomination.leader.map(leader))
        }
        .boxed_local()
    }

    fn pulse(&self, coordinator: usize, ours: &Leader, previous: Identity) -> Operation<bool> {
        let (seat, key) = (self.seat(coordinator, HEARTBEAT), self.0.key.clone());
        let ours = info(ours.clone());
        async move {
            let request = |reply| HeartbeatRequest {
                key: key.clone(),
                leader: ours.clone(),
                previous: uid(previous),
                reply,
            };
            Ok(seat.insist(request).await?.is_leader == Flag::On)
        }
        .boxed_local()
    }

    fn forward(&self, coordinator: usize, connection: &Bytes) -> Operation<()> {
        let (seat, key) = (self.seat(coordinator, FORWARD), self.0.key.clone());
        let connection = connection.clone();
        async move {
            let request = |reply| ForwardRequest {
                key: key.clone(),
                connection: connection.clone(),
                reply,
            };
            seat.insist(request).await.map(drop)
        }
        .boxed_local()
    }

    fn address(&self, coordinator: usize) -> Bytes {
        match &self.0.places[coordinator] {
            Coordinator::Address(address) => address.to_string().into(),
            Coordinator::Name(name) => name.to_string().into(),
        }
    }

    fn lock_configuration(&self) -> Operation<()> {
        let coordinators = digest(self.0.cluster.to_string().as_bytes());
        let locks = (0..self.count()).map(|coordinator| {
            let seat = self.seat(coordinator, LOCK);
            Eventual::launch(async move {
                let request = |reply| LockRequest {
                    coordinators,
                    reply,
                };
                seat.insist(request).await.map(drop)
            })
        });
        let locked = Eventual::quorum(locks.collect(), majority(self.count()));
        locked.into_future().boxed_local()
    }

    fn connection(&self) -> Bytes {
        self.0.cluster.to_string().into()
    }

    fn elsewhere(&self, connection: &Bytes) -> Result<Self, Fault> {
        let cluster = Self::parsed(connection)?;
        Ok(Self::of(&self.0.network, &cluster))
    }

    fn normalized(&self, connection: &Bytes) -> Result<Bytes, Fault> {
        Ok(Self::parsed(connection)?.to_string().into())
    }
}
