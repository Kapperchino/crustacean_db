use crate::{
    codes,
    interface::{
        blob_manager::{BlobManagerInterface, BlobMigratorInterface},
        consistency_scan::ConsistencyScanInterface,
        coordination::ClientDbInfo,
        distributor::DataDistributorInterface,
        log_system::LogSystemConfig,
        master::{LifetimeToken, MasterInterface},
        ratekeeper::RatekeeperInterface,
        resolver::ResolverInterface,
        worker::ControllerInterface,
    },
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
};

codes!(RecoveryState: i32 => {
    Uninitialized = 0,
    ReadingCoordinatedState = 1,
    LockingCoordinatedState = 2,
    Recruiting = 3,
    RecoveryTransaction = 4,
    WritingCoordinatedState = 5,
    AcceptingCommits = 6,
    AllLogsRecruited = 7,
    StorageRecovered = 8,
    FullyRecovered = 9,
});

table!(streamed LatencyBands => { bands: Vec<f64> });

table!(streamed ReadLatencyBands => {
    latencies: LatencyBands,
    max_read_bytes: Option<i32>,
    max_key_selector_offset: Option<i32>,
});

table!(streamed CommitLatencyBands => {
    latencies: LatencyBands,
    max_commit_bytes: Option<i32>,
});

table!(streamed LatencyBandConfig => {
    read_versions: LatencyBands,
    reads: ReadLatencyBands,
    commits: CommitLatencyBands,
});

table!(streamed ServerDbInfo = 13838807 => {
    id: Uid,
    controller: ControllerInterface,
    client: ClientDbInfo,
    distributor: Option<DataDistributorInterface>,
    master: MasterInterface,
    ratekeeper: Option<RatekeeperInterface>,
    blob_manager: Option<BlobManagerInterface>,
    blob_migrator: Option<BlobMigratorInterface>,
    consistency_scan: Option<ConsistencyScanInterface>,
    resolvers: Vec<ResolverInterface>,
    recovery_count: u64,
    recovery_state: RecoveryState,
    master_lifetime: LifetimeToken,
    log_system: LogSystemConfig,
    prior_committed_logs: Vec<Uid>,
    latency_bands: Option<LatencyBandConfig>,
    generation: i64,
});

table!(ServerDbInfoRequest = 9467439 => { known: Uid, reply: ReplyPromise<ServerDbInfo> });

requests! {
    ServerDbInfoRequest -> ServerDbInfo,
}
