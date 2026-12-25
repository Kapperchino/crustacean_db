use std::{net::SocketAddr, sync::Arc};

use anyhow::Result;
use crustacean_core::error::ErrorCode;
use crustacean_wire::{
    domain::Flag,
    greeting::ProtocolVersion,
    interface::{
        cluster::{
            ClientWorkers, ClientWorkersRequest, ForceRecoveryRequest, RebootRequest, StatusReply,
            StatusRequest,
        },
        common::Void,
        coordination::{
            ClientDbInfo, DescriptorMutableReply, DescriptorMutableRequest, GetLeaderRequest,
            Nomination, OpenDatabaseRequest, ProtocolInfoReply, ProtocolInfoRequest,
        },
    },
    packet::Packet,
    peer::{ENDPOINT_NOT_FOUND, Endpoints, Peer},
    reply::Balanced,
};

use crate::{
    native::{
        cluster::{Cluster, Settings},
        metrics::Surveyor,
        proxy::Proxy,
        route::{Route, RouteTable},
        status,
        storage::StorageServer,
    },
    service::Service,
};

struct Processes {
    service: Service,
    cluster: Cluster,
    routes: RouteTable,
    proxy: Proxy,
    storage: StorageServer,
    surveyor: Surveyor,
}

#[derive(Clone)]
pub struct Gateway(Arc<Processes>);

impl Gateway {
    pub fn new(service: Service, cluster: Cluster) -> Self {
        Self(Arc::new(Processes {
            routes: Route::table(&cluster),
            proxy: Proxy::new(service.clone(), cluster),
            storage: StorageServer::new(service.clone()),
            surveyor: Surveyor::new(service.clone()),
            service,
            cluster,
        }))
    }

    pub fn service(&self) -> &Service {
        &self.0.service
    }

    async fn leader(
        &self,
        address: SocketAddr,
        request: GetLeaderRequest,
    ) -> Result<Nomination, ErrorCode> {
        match request.known_leader == self.0.cluster.id() {
            true => std::future::pending().await,
            false => Ok(Nomination {
                leader: Some(self.0.cluster.leader(address)),
            }),
        }
    }

    async fn open_database(
        &self,
        address: SocketAddr,
        request: OpenDatabaseRequest,
    ) -> Result<ClientDbInfo, ErrorCode> {
        let cluster = &self.0.cluster;
        self.service()
            .watch(Settings::keys(), |moment| {
                let settings = Settings::read(&moment.snapshot);
                (cluster.info_id(&settings) != request.known_client_info)
                    .then(|| cluster.info(address, &settings))
            })
            .await
    }

    async fn protocol(&self, _: ProtocolInfoRequest) -> Result<ProtocolInfoReply, ErrorCode> {
        Ok(ProtocolInfoReply {
            version: ProtocolVersion::CURRENT.0,
        })
    }

    async fn descriptor_mutable(
        &self,
        _: DescriptorMutableRequest,
    ) -> Result<DescriptorMutableReply, ErrorCode> {
        Ok(DescriptorMutableReply { mutable: Flag::On })
    }

    async fn status(
        &self,
        address: SocketAddr,
        _: StatusRequest,
    ) -> Result<StatusReply, ErrorCode> {
        self.service().now().map(|moment| StatusReply {
            document: status::document(&moment, &self.0.cluster, address),
        })
    }

    async fn workers(
        &self,
        address: SocketAddr,
        _: ClientWorkersRequest,
    ) -> Result<ClientWorkers, ErrorCode> {
        Ok(self.0.cluster.workers(address))
    }

    async fn force_recovery(&self, _: ForceRecoveryRequest) -> Result<Void, ErrorCode> {
        Ok(Void {})
    }
}

impl Endpoints for Gateway {
    async fn receive(self, peer: Peer, packet: Packet) -> Result<()> {
        let address = peer.local();
        let Processes {
            service,
            routes,
            proxy,
            storage,
            surveyor,
            ..
        } = self.0.as_ref();
        match routes.get(&packet.token) {
            None => peer.send(ENDPOINT_NOT_FOUND, &packet.token).await,
            Some(Route::Leader) => {
                peer.serve(packet, |request| self.leader(address, request))
                    .await
            }
            Some(Route::OpenDatabase | Route::ControllerOpenDatabase) => {
                peer.serve(packet, |request| self.open_database(address, request))
                    .await
            }
            Some(Route::ProtocolInfo) => peer.serve(packet, |request| self.protocol(request)).await,
            Some(Route::DescriptorMutable) => {
                peer.serve(packet, |request| self.descriptor_mutable(request))
                    .await
            }
            Some(Route::Status) => {
                peer.serve(packet, |request| self.status(address, request))
                    .await
            }
            Some(Route::ClientWorkers) => {
                peer.serve(packet, |request| self.workers(address, request))
                    .await
            }
            Some(Route::ForceRecovery) => {
                peer.serve(packet, |request| self.force_recovery(request))
                    .await
            }
            Some(Route::Reboot) => {
                packet.decode::<RebootRequest>()?;
                match service.reboot().await {}
            }
            Some(Route::ReadVersion | Route::ProxyReadVersion) => {
                peer.serve(packet, |request| proxy.read_version(request))
                    .await
            }
            Some(Route::HealthMetrics | Route::ProxyHealthMetrics) => {
                peer.serve(packet, |request| proxy.health(request)).await
            }
            Some(Route::GlobalConfig) => {
                peer.serve(packet, |request| proxy.global_config(request))
                    .await
            }
            Some(Route::Commit) => peer.serve(packet, |request| proxy.commit(request)).await,
            Some(Route::KeyLocations) => {
                peer.serve(packet, |request| proxy.locate(address, request))
                    .await
            }
            Some(Route::Snapshot) => peer.serve(packet, |request| proxy.snapshot(request)).await,
            Some(Route::ExclusionSafety) => {
                peer.serve(packet, |request| proxy.exclusion_safety(request))
                    .await
            }
            Some(Route::ShardMetrics) => {
                peer.serve(packet, |request| surveyor.shards(request)).await
            }
            Some(Route::ExpireIdempotencyId) => {
                let _ = proxy.expire(packet.decode()?).await;
                Ok(())
            }
            Some(Route::TenantId) => peer.serve(packet, |request| proxy.tenant_id(request)).await,
            Some(Route::GetValue) => {
                peer.serve(packet, async |request| {
                    Balanced::balanced(storage.get(request).await)
                })
                .await
            }
            Some(Route::GetKey) => {
                peer.serve(packet, async |request| {
                    Balanced::balanced(storage.resolve(request).await)
                })
                .await
            }
            Some(Route::GetKeyValues) => {
                peer.serve(packet, async |request| {
                    Balanced::balanced(storage.range(request).await)
                })
                .await
            }
            Some(Route::MappedKeyValues) => {
                peer.serve(packet, async |request| {
                    Balanced::balanced(storage.mapped_range(request).await)
                })
                .await
            }
            Some(Route::KeyValuesStream) => {
                let request = packet.decode()?;
                storage.stream(peer, request).await
            }
            Some(Route::WatchValue) => peer.serve(packet, |request| storage.watch(request)).await,
            Some(Route::WaitMetrics) => peer.serve(packet, |request| surveyor.wait(request)).await,
            Some(Route::SplitMetrics) => {
                peer.serve(packet, |request| surveyor.split(request)).await
            }
            Some(Route::StorageMetrics) => {
                peer.serve(packet, |request| surveyor.storage(request))
                    .await
            }
            Some(Route::ReadHotRanges) => {
                peer.serve(packet, |request| surveyor.hot_ranges(request))
                    .await
            }
            Some(Route::SplitRange) => {
                peer.serve(packet, |request| surveyor.split_points(request))
                    .await
            }
        }
    }
}
