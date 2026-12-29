use anyhow::Result;
use bytes::Bytes;
use crustacean_core::version::Version;

use crate::{
    address::{Endpoint, NetworkAddress, RequestStream},
    builder::{Builder, Position},
    domain::Flag,
    identity::{Identified, Wrapper},
    interface::{
        blob_manager::{BlobManagerInterface, BlobMigratorInterface},
        cluster::{ClientWorkerInterface, ClusterControllerClientInterface, ClusterInterface},
        common::{LocalityData, Void},
        configuration::{BroadcastInterface, KnobClassSet},
        consistency_scan::ConsistencyScanInterface,
        coordination::EncryptKeyProxyInterface,
        database_info::RecoveryState,
        distributor::DataDistributorInterface,
        log::TLogInterface,
        log_system::LogSystemConfig,
        proxy::{CommitProxyInterface, GrvProxyInterface},
        ratekeeper::RatekeeperInterface,
        resolver::ResolverInterface,
        settings::{EncryptionKind, RawConfiguration},
    },
    message::Message,
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
    value::Value,
};

table!(ProcessClass = 6697257 => { class: i16, source: i16 });

table!(PriorityInfo => {
    class_fitness: u8,
    is_excluded: Flag,
    datacenter_fitness: u8,
});

table!(TesterInterface = 4465210 => { recruitments: RequestStream });

table!(WorkerInterface = 14712718 => {
    client: ClientWorkerInterface,
    locality: LocalityData,
    log: RequestStream,
    sequencer: RequestStream,
    commit_proxy: RequestStream,
    grv_proxy: RequestStream,
    data_distributor: RequestStream,
    ratekeeper: RequestStream,
    blob_manager: RequestStream,
    blob_worker: RequestStream,
    consistency_scan: RequestStream,
    blob_migrator: RequestStream,
    resolver: RequestStream,
    storage: RequestStream,
    log_router: RequestStream,
    debug_ping: RequestStream,
    coordination_ping: RequestStream,
    wait_failure: RequestStream,
    metrics_rate: RequestStream,
    event_log: RequestStream,
    trace_batch: RequestStream,
    tester: TesterInterface,
    disk_stores: RequestStream,
    execute: RequestStream,
    snapshot: RequestStream,
    backup: RequestStream,
    encrypt_key_proxy: RequestStream,
    database_info: RequestStream,
});

table!(streamed ControllerInterface = ClusterControllerClientInterface::IDENTIFIER => {
    client: ClusterInterface,
    recruit: RequestStream,
    recruit_remote: RequestStream,
    recruit_storage: RequestStream,
    recruit_blob_worker: RequestStream,
    register_worker: RequestStream,
    get_workers: RequestStream,
    register_master: RequestStream,
    get_database_info: RequestStream,
    update_worker_health: RequestStream,
    rejoin_log: RequestStream,
    backup_worker_done: RequestStream,
    change_coordinators: RequestStream,
    get_encryption_mode: RequestStream,
});

table!(RegisterWorkerReply = 16475696 => { class: ProcessClass, priority: PriorityInfo });

table!(RegisterWorkerRequest = 14332605 => {
    worker: WorkerInterface,
    initial_class: ProcessClass,
    class: ProcessClass,
    priority: PriorityInfo,
    generation: i64,
    distributor: Option<DataDistributorInterface>,
    ratekeeper: Option<RatekeeperInterface>,
    blob_manager: Option<BlobManagerInterface>,
    blob_migrator: Option<BlobMigratorInterface>,
    encrypt_key_proxy: Option<EncryptKeyProxyInterface>,
    consistency_scan: Option<ConsistencyScanInterface>,
    issues: Vec<Bytes>,
    incompatible_peers: Vec<NetworkAddress>,
    reply: ReplyPromise<RegisterWorkerReply>,
    degraded: Flag,
    last_seen_knobs: Option<Version>,
    knob_classes: Option<KnobClassSet>,
    wants_database_info: Flag,
    recovered_disk_files: Flag,
    broadcasts: BroadcastInterface,
    cluster: Option<Uid>,
});

table!(MissedEndpoints = Wrapper::Vector.around(Endpoint::IDENTIFIER) => {
    endpoints: Vec<Endpoint>,
});

table!(WorkerDetails = 9973980 => {
    worker: WorkerInterface,
    class: ProcessClass,
    degraded: Flag,
    recovered_disk_files: Flag,
});

table!(Workers = Wrapper::Vector.around(WorkerDetails::IDENTIFIER) => {
    workers: Vec<WorkerDetails>,
});

table!(GetWorkersRequest = 1254174 => { flags: i32, reply: ReplyPromise<Workers> });

table!(RegisterMasterRequest = 10773445 => {
    id: Uid,
    locality: LocalityData,
    log_system: LogSystemConfig,
    commit_proxies: Vec<CommitProxyInterface>,
    grv_proxies: Vec<GrvProxyInterface>,
    resolvers: Vec<ResolverInterface>,
    recovery_count: u64,
    registration_count: i64,
    configuration: Option<RawConfiguration>,
    prior_committed_logs: Vec<Uid>,
    recovery_state: RecoveryState,
    recovery_stalled: Flag,
    reply: ReplyPromise<Void>,
});

table!(UpdateWorkerHealthRequest = 5789927 => {
    address: NetworkAddress,
    degraded_peers: Vec<NetworkAddress>,
    disconnected_peers: Vec<NetworkAddress>,
    recovered_peers: Vec<NetworkAddress>,
});

table!(TLogRejoinReply = 11 => { master_is_recovered: Flag });

table!(TLogRejoinRequest = 15692200 => {
    log: TLogInterface,
    reply: ReplyPromise<TLogRejoinReply>,
});

table!(BackupWorkerDoneRequest = 8736351 => {
    worker: Uid,
    backup_epoch: u64,
    reply: ReplyPromise<Void>,
});

table!(EncryptionModeReply = 2932156 => { kind: EncryptionKind });

table!(EncryptionModeRequest = 2670826 => {
    log: Uid,
    reply: ReplyPromise<EncryptionModeReply>,
});

table!(TraceBatchDumpRequest = 8184121 => { reply: ReplyPromise<Void> });

table!(ExecuteRequest = 8184128 => { reply: ReplyPromise<Void>, payload: Bytes });

table!(WorkerSnapshotRequest = 8194122 => {
    reply: ReplyPromise<Void>,
    command: Bytes,
    snapshot: Uid,
    role: Bytes,
});

table!(LoadedReply = 9956350 => { payload: Bytes, id: Uid });

table!(LoadedPingRequest = 4590979 => {
    id: Uid,
    load_reply: Flag,
    payload: Bytes,
    reply: ReplyPromise<LoadedReply>,
});

table!(SetMetricsLogRateRequest = 4245995 => { logs_per_second: u32 });

#[derive(Clone, Debug, PartialEq)]
pub struct DiskStores {
    pub stores: Vec<Uid>,
}

impl Identified for DiskStores {
    const IDENTIFIER: u32 = Wrapper::VectorRef.around(Uid::IDENTIFIER);
}

impl Value for DiskStores {
    fn place(&self, builder: &mut Builder) -> Position {
        self.stores.place(builder)
    }

    fn fetch(message: &Message, at: usize) -> Result<Self> {
        Vec::fetch(message, at).map(|stores| Self { stores })
    }
}

table!(DiskStoreRequest = 1986262 => {
    include_partial_stores: Flag,
    reply: ReplyPromise<DiskStores>,
});

table!(DatabaseInfoRequest = 9467438 => {
    information: Bytes,
    recipients: Vec<Endpoint>,
    reply: ReplyPromise<MissedEndpoints>,
});

table!(EventField => { name: String, value: String });

table!(EventFields = 11262274 => { fields: Vec<EventField> });

table!(EventLogRequest = 122319 => {
    wants_last_error: Flag,
    name: Bytes,
    reply: ReplyPromise<EventFields>,
});

table!(CoordinationPing = 9982747 => { controller: Uid, step: i64 });

#[derive(Clone, Debug, PartialEq)]
pub struct FailureWatch {
    pub reply: ReplyPromise<Void>,
}

impl Identified for FailureWatch {
    const IDENTIFIER: u32 = Wrapper::Reply.around(Void::IDENTIFIER);
}

impl Value for FailureWatch {
    fn place(&self, builder: &mut Builder) -> Position {
        self.reply.place(builder)
    }

    fn fetch(message: &Message, at: usize) -> Result<Self> {
        ReplyPromise::fetch(message, at).map(|reply| Self { reply })
    }
}

requests! {
    FailureWatch -> Void,
    RegisterWorkerRequest -> RegisterWorkerReply,
    DatabaseInfoRequest -> MissedEndpoints,
    EventLogRequest -> EventFields,
    GetWorkersRequest -> Workers,
    RegisterMasterRequest -> Void,
    TLogRejoinRequest -> TLogRejoinReply,
    BackupWorkerDoneRequest -> Void,
    EncryptionModeRequest -> EncryptionModeReply,
    TraceBatchDumpRequest -> Void,
    ExecuteRequest -> Void,
    WorkerSnapshotRequest -> Void,
    LoadedPingRequest -> LoadedReply,
    DiskStoreRequest -> DiskStores,
}
