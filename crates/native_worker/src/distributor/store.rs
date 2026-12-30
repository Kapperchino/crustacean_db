use std::rc::Rc;

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_native_database::listing::{server, server_attribute};
use crustacean_native_network::{
    service::{Place, Remote},
    station::NativeNetwork,
};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_shard_movement::{
    identity::Id,
    mover::Readiness,
    scrub::{
        office::{Exam, Examinee, Role},
        record::{Engine, Kind},
    },
};
use crustacean_transport::failure::Endurance;
use crustacean_wire::{
    address::RequestStream,
    domain::Flag,
    interface::{
        audit::{AuditStorageRequest, AuditType},
        settings::StoreType,
        storage::StorageServerInterface,
        storage_state::{GetShardStateRequest, ShardWait},
    },
    reply::ReplyPromise,
    uid::Uid,
};
use futures::FutureExt;

use crate::insistence::{insist, insist_unless_failed};

const DATACENTER: &[u8] = b"dcid";
const ENGINE_PATIENCE: Endurance = Endurance {
    seconds: 2.0,
    slope: 0.0,
};

pub fn id(Uid { first, second }: Uid) -> Id {
    Id([first, second])
}

pub fn uid(Id([first, second]): Id) -> Uid {
    Uid { first, second }
}

#[derive(Clone)]
pub struct Store {
    network: NativeNetwork,
    pub interface: Rc<StorageServerInterface>,
}

impl Store {
    pub fn listed(network: &NativeNetwork, listing: &Bytes) -> Result<Self, Fault> {
        Ok(Self {
            network: network.clone(),
            interface: Rc::new(server(listing)?),
        })
    }

    pub fn hired(network: &NativeNetwork, interface: &StorageServerInterface) -> Self {
        Self {
            network: network.clone(),
            interface: Rc::new(interface.clone()),
        }
    }

    pub fn place(&self, stream: &RequestStream) -> Place {
        self.network.station().place(stream)
    }

    pub fn network(&self) -> &NativeNetwork {
        &self.network
    }

    pub fn id(&self) -> Id {
        id(self.interface.id)
    }

    pub fn attribute(&self, name: &[u8]) -> Option<Bytes> {
        server_attribute(&self.interface, name)
    }

    pub fn datacenter(&self) -> Option<Bytes> {
        self.attribute(DATACENTER)
    }

    fn shard_state(&self) -> Place {
        self.place(&self.interface.get_shard_state())
    }

    pub fn shard_version(&self, keys: &KeyRange, readiness: Readiness) -> Operation<Version> {
        let (network, place) = (self.network.clone(), self.shard_state());
        let (range, wait) = (keys.clone(), wait(readiness));
        async move {
            let state = insist(network, place, |reply| GetShardStateRequest {
                range: range.clone(),
                wait,
                reply,
                include_physical_shard: Flag::Off,
            });
            state.await.map(|state| state.first)
        }
        .boxed_local()
    }

    pub fn probe(&self, keys: &KeyRange, seconds: f64) -> Operation<Option<Version>> {
        let (network, place) = (self.network.clone(), self.shard_state());
        let range = keys.clone();
        let patience = Endurance {
            seconds,
            slope: 0.0,
        };
        async move {
            let state =
                insist_unless_failed(network, place, patience, |reply| GetShardStateRequest {
                    range: range.clone(),
                    wait: wait(Readiness::Now),
                    reply,
                    include_physical_shard: Flag::Off,
                });
            match state.await {
                Ok(state) => Ok(Some(state.first).filter(|version| version.0 >= 0)),
                Err(fault) if fault.code == ErrorCode::OPERATION_CANCELLED => Err(fault),
                Err(_) => Ok(None),
            }
        }
        .boxed_local()
    }

    pub fn engine(&self) -> Operation<Result<Engine, Fault>> {
        let place = self.place(&self.interface.get_store_type());
        let network = self.network.clone();
        async move {
            let asked = insist_unless_failed::<ReplyPromise<StoreType>>(
                network,
                place,
                ENGINE_PATIENCE,
                |reply| reply,
            );
            let held = asked.await;
            Ok(held.map(|held| Engine(held.kind as i32)))
        }
        .boxed_local()
    }

    pub fn examine(&self, exam: &Exam) -> Operation<()> {
        let place = self.place(&self.interface.audit_storage());
        let (network, exam) = (self.network.clone(), exam.clone());
        async move {
            let server: Remote<AuditStorageRequest> = Remote::at(&network, place);
            let examined = server.attempt(|reply| AuditStorageRequest {
                id: uid(exam.audit),
                range: exam.keys,
                kind: audit_type(exam.kind),
                target_servers: exam.targets.into_iter().map(uid).collect(),
                reply,
                distributor: uid(exam.owner),
            });
            examined.await.map(drop)
        }
        .boxed_local()
    }
}

impl Examinee for Store {
    fn id(&self) -> Id {
        id(self.interface.id)
    }

    fn role(&self) -> Role {
        match self.interface.testing_pair {
            Some(_) => Role::Twin,
            None => Role::Storage,
        }
    }
}

fn audit_type(kind: Kind) -> AuditType {
    match kind {
        Kind::Regions => AuditType::ValidateHighAvailability,
        Kind::Replicas => AuditType::ValidateReplica,
        Kind::Locations => AuditType::ValidateLocationMetadata,
        Kind::Servers => AuditType::ValidateStorageServerShard,
    }
}

fn wait(readiness: Readiness) -> ShardWait {
    match readiness {
        Readiness::Now => ShardWait::NoWait,
        Readiness::Fetching => ShardWait::Fetching,
        Readiness::Readable => ShardWait::Readable,
    }
}
