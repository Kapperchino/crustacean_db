use std::collections::HashMap;

use crustacean_wire::uid::Uid;

use crate::native::cluster::Cluster;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route {
    Leader,
    OpenDatabase,
    ProtocolInfo,
    DescriptorMutable,
    ControllerOpenDatabase,
    Status,
    ClientWorkers,
    ForceRecovery,
    Reboot,
    ReadVersion,
    HealthMetrics,
    GlobalConfig,
    Commit,
    ProxyReadVersion,
    KeyLocations,
    ProxyHealthMetrics,
    Snapshot,
    ExclusionSafety,
    ShardMetrics,
    ExpireIdempotencyId,
    TenantId,
    GetValue,
    GetKey,
    GetKeyValues,
    WaitMetrics,
    SplitMetrics,
    StorageMetrics,
    WatchValue,
    ReadHotRanges,
    SplitRange,
    KeyValuesStream,
    MappedKeyValues,
}

pub type RouteTable = HashMap<Uid, Route>;

impl Route {
    const ALL: [Self; 32] = [
        Self::Leader,
        Self::OpenDatabase,
        Self::ProtocolInfo,
        Self::DescriptorMutable,
        Self::ControllerOpenDatabase,
        Self::Status,
        Self::ClientWorkers,
        Self::ForceRecovery,
        Self::Reboot,
        Self::ReadVersion,
        Self::HealthMetrics,
        Self::GlobalConfig,
        Self::Commit,
        Self::ProxyReadVersion,
        Self::KeyLocations,
        Self::ProxyHealthMetrics,
        Self::Snapshot,
        Self::ExclusionSafety,
        Self::ShardMetrics,
        Self::ExpireIdempotencyId,
        Self::TenantId,
        Self::GetValue,
        Self::GetKey,
        Self::GetKeyValues,
        Self::WaitMetrics,
        Self::SplitMetrics,
        Self::StorageMetrics,
        Self::WatchValue,
        Self::ReadHotRanges,
        Self::SplitRange,
        Self::KeyValuesStream,
        Self::MappedKeyValues,
    ];

    pub fn table(cluster: &Cluster) -> RouteTable {
        Self::ALL
            .into_iter()
            .map(|route| (route.token(cluster), route))
            .collect()
    }

    fn token(self, cluster: &Cluster) -> Uid {
        match self {
            Self::Leader => Uid::well_known(3),
            Self::OpenDatabase => Uid::well_known(4),
            Self::ProtocolInfo => Uid::well_known(10),
            Self::DescriptorMutable => Uid::well_known(12),
            Self::ControllerOpenDatabase => cluster.controller,
            Self::Status => cluster.controller.adjusted(2),
            Self::ClientWorkers => cluster.controller.adjusted(4),
            Self::ForceRecovery => cluster.controller.adjusted(5),
            Self::Reboot => cluster.worker,
            Self::ReadVersion => cluster.grv_proxy,
            Self::HealthMetrics => cluster.grv_proxy.adjusted(2),
            Self::GlobalConfig => cluster.grv_proxy.adjusted(3),
            Self::Commit => cluster.commit_proxy,
            Self::ProxyReadVersion => cluster.commit_proxy.adjusted(1),
            Self::KeyLocations => cluster.commit_proxy.adjusted(2),
            Self::ProxyHealthMetrics => cluster.commit_proxy.adjusted(6),
            Self::Snapshot => cluster.commit_proxy.adjusted(7),
            Self::ExclusionSafety => cluster.commit_proxy.adjusted(8),
            Self::ShardMetrics => cluster.commit_proxy.adjusted(9),
            Self::ExpireIdempotencyId => cluster.commit_proxy.adjusted(10),
            Self::TenantId => cluster.commit_proxy.adjusted(11),
            Self::GetValue => cluster.storage,
            Self::GetKey => cluster.storage.adjusted(1),
            Self::GetKeyValues => cluster.storage.adjusted(2),
            Self::WaitMetrics => cluster.storage.adjusted(4),
            Self::SplitMetrics => cluster.storage.adjusted(5),
            Self::StorageMetrics => cluster.storage.adjusted(6),
            Self::WatchValue => cluster.storage.adjusted(10),
            Self::ReadHotRanges => cluster.storage.adjusted(11),
            Self::SplitRange => cluster.storage.adjusted(12),
            Self::KeyValuesStream => cluster.storage.adjusted(13),
            Self::MappedKeyValues => cluster.storage.adjusted(14),
        }
    }
}
