use crustacean_native_network::{
    service::{Inbox, NoticeVacancy, Notices, Vacancy},
    station::NativeNetwork,
};
use crustacean_runtime::priority::Priority;
use crustacean_wire::{
    interface::{
        common::Void,
        granules::BlobGranuleLocationsRequest,
        proxy::{
            CommitTransactionRequest, ExclusionSafetyRequest, ExpireIdempotencyId,
            GetReadVersionRequest, HealthMetricsRequest, KeyLocationsRequest, ShardMetricsRequest,
            SnapshotRequest, TenantIdRequest,
        },
        resolver::TransactionStateRequest,
        storage_state::StorageServerRejoinInfoRequest,
    },
    reply::ReplyPromise,
    uid::Uid,
};

pub struct Switchboard {
    pub first: Uid,
    pub failure: Inbox<ReplyPromise<Void>>,
    pub inboxes: Inboxes,
}

pub struct Inboxes {
    pub commits: Inbox<CommitTransactionRequest>,
    pub locations: Inbox<KeyLocationsRequest>,
    pub rejoins: Inbox<StorageServerRejoinInfoRequest>,
    pub state: Inbox<TransactionStateRequest>,
    pub snapshots: Inbox<SnapshotRequest>,
    pub exclusions: Inbox<ExclusionSafetyRequest>,
    pub metrics: Inbox<ShardMetricsRequest>,
    pub expired: Notices<ExpireIdempotencyId>,
    pub tenants: Inbox<TenantIdRequest>,
    pub granules: Inbox<BlobGranuleLocationsRequest>,
    _unserved_versions: Inbox<GetReadVersionRequest>,
    _unserved_health: Inbox<HealthMetricsRequest>,
}

impl Switchboard {
    pub fn open(network: &NativeNetwork) -> Self {
        let usual = Priority::DEFAULT_ENDPOINT;
        let commits = Vacancy::new(network, Priority::READ_SOCKET);
        let versions = Vacancy::new(network, Priority::READ_SOCKET);
        let locations = Vacancy::new(network, Priority::READ_SOCKET);
        let rejoins = Vacancy::new(network, Priority::PROXY_STORAGE_REJOIN);
        let failure = Vacancy::new(network, usual);
        let state = Vacancy::new(network, usual);
        let health = Vacancy::new(network, usual);
        let snapshots = Vacancy::new(network, usual);
        let exclusions = Vacancy::new(network, usual);
        let metrics = Vacancy::new(network, usual);
        let expired = NoticeVacancy::public(network, usual, |expired: &ExpireIdempotencyId| {
            Some(&expired.tenant)
        });
        let tenants = Vacancy::new(network, usual);
        let granules = Vacancy::new(network, usual);
        let first = network.insert_adjacent(&[
            commits.stream,
            versions.stream,
            locations.stream,
            rejoins.stream,
            failure.stream,
            state.stream,
            health.stream,
            snapshots.stream,
            exclusions.stream,
            metrics.stream,
            expired.stream,
            tenants.stream,
            granules.stream,
        ])[0];
        let at = |place| first.adjusted(place);
        let failure = failure.at(at(4));
        let inboxes = Inboxes {
            commits: commits.at(first),
            _unserved_versions: versions.at(at(1)),
            locations: locations.at(at(2)),
            rejoins: rejoins.at(at(3)),
            state: state.at(at(5)),
            _unserved_health: health.at(at(6)),
            snapshots: snapshots.at(at(7)),
            exclusions: exclusions.at(at(8)),
            metrics: metrics.at(at(9)),
            expired: expired.at(at(10)),
            tenants: tenants.at(at(11)),
            granules: granules.at(at(12)),
        };
        Self {
            first,
            failure,
            inboxes,
        }
    }
}
