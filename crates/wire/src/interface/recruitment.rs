use bytes::Bytes;
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};

use crate::{
    domain::Flag,
    interface::{
        blob_manager::{BlobManagerInterface, BlobMigratorInterface},
        blob_worker::BlobWorkerInterface,
        common::LocalityData,
        consistency_scan::ConsistencyScanInterface,
        coordination::EncryptKeyProxyInterface,
        distributor::DataDistributorInterface,
        log::TLogInterface,
        log_system::{BackupInterface, LogSystemConfig},
        master::{LifetimeToken, MasterInterface},
        proxy::{CommitProxyInterface, Exclusion, GrvProxyInterface},
        ratekeeper::RatekeeperInterface,
        replication::ReplicationPolicy,
        resolver::ResolverInterface,
        settings::{EncryptionMode, LogVersion, RawConfiguration, SpillType, StoreType},
        storage::StorageServerInterface,
        worker::{ProcessClass, WorkerInterface},
    },
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
};

table!(RecruitFromConfigurationReply = 2224085 => {
    logs: Vec<WorkerInterface>,
    satellite_logs: Vec<WorkerInterface>,
    commit_proxies: Vec<WorkerInterface>,
    grv_proxies: Vec<WorkerInterface>,
    resolvers: Vec<WorkerInterface>,
    storage_servers: Vec<WorkerInterface>,
    old_log_routers: Vec<WorkerInterface>,
    datacenter: Option<Bytes>,
    satellite_fallback: Flag,
    backup_workers: Vec<WorkerInterface>,
});

table!(RecruitFromConfigurationRequest = 2023046 => {
    configuration: RawConfiguration,
    recruit_seed_servers: Flag,
    max_old_log_routers: i32,
    reply: ReplyPromise<RecruitFromConfigurationReply>,
});

table!(RecruitRemoteFromConfigurationReply = 9091392 => {
    remote_logs: Vec<WorkerInterface>,
    log_routers: Vec<WorkerInterface>,
    debug_id: Option<Uid>,
});

table!(RecruitRemoteFromConfigurationRequest = 3235995 => {
    configuration: RawConfiguration,
    datacenter: Option<Bytes>,
    log_router_count: i32,
    excluded_workers: Vec<Uid>,
    debug_id: Option<Uid>,
    reply: ReplyPromise<RecruitRemoteFromConfigurationReply>,
});

table!(RecruitStorageReply = 15877089 => { worker: WorkerInterface, class: ProcessClass });

table!(RecruitStorageRequest = 905920 => {
    excluded_machines: Vec<Option<Bytes>>,
    excluded_addresses: Vec<Exclusion>,
    included_datacenters: Vec<Option<Bytes>>,
    critical: Flag,
    reply: ReplyPromise<RecruitStorageReply>,
});

table!(RecruitBlobWorkerReply = 9908409 => { worker: WorkerInterface, class: ProcessClass });

table!(RecruitBlobWorkerRequest = 72435 => {
    excluded_addresses: Vec<Exclusion>,
    reply: ReplyPromise<RecruitBlobWorkerReply>,
});

table!(InitializeTLogRequest = 15604392 => {
    recruitment: Uid,
    recover_from: LogSystemConfig,
    recover_at: Version,
    known_committed: Version,
    epoch: u64,
    recover_tags: Vec<Tag>,
    all_tags: Vec<Tag>,
    store_type: StoreType,
    remote_tag: Tag,
    locality: Locality,
    is_primary: Flag,
    start_version: Version,
    log_router_tags: i32,
    reply: ReplyPromise<TLogInterface>,
    log_version: LogVersion,
    spill_type: SpillType,
    transaction_state_tags: i32,
    recovery_transaction_version: Version,
    old_generation_recover_at: Vec<Version>,
});

table!(InitializeLogRouterRequest = 2976228 => {
    recovery_count: u64,
    router_tag: Tag,
    start_version: Version,
    log_localities: Vec<LocalityData>,
    log_policy: ReplicationPolicy,
    locality: Locality,
    reply: ReplyPromise<TLogInterface>,
});

table!(InitializeBackupReply = 13511909 => { interface: BackupInterface, backup_epoch: u64 });

table!(InitializeBackupRequest = 1245415 => {
    id: Uid,
    recruited_epoch: u64,
    backup_epoch: u64,
    router_tag: Tag,
    total_tags: i32,
    start_version: Version,
    end_version: Option<Version>,
    reply: ReplyPromise<InitializeBackupReply>,
});

table!(RecruitMasterRequest = 12684574 => {
    lifetime: LifetimeToken,
    force_recovery: Flag,
    reply: ReplyPromise<MasterInterface>,
});

table!(InitializeCommitProxyRequest = 10344153 => {
    master: MasterInterface,
    master_lifetime: LifetimeToken,
    recovery_count: u64,
    recovery_transaction_version: Version,
    first_proxy: Flag,
    reply: ReplyPromise<CommitProxyInterface>,
    encryption: EncryptionMode,
    index: u16,
});

table!(InitializeGrvProxyRequest = 8265613 => {
    master: MasterInterface,
    master_lifetime: LifetimeToken,
    recovery_count: u64,
    reply: ReplyPromise<GrvProxyInterface>,
});

table!(InitializeDataDistributorRequest = 8858952 => {
    id: Uid,
    reply: ReplyPromise<DataDistributorInterface>,
});

table!(InitializeRatekeeperRequest = 6416816 => {
    id: Uid,
    reply: ReplyPromise<RatekeeperInterface>,
});

table!(InitializeConsistencyScanRequest = 3104275 => {
    id: Uid,
    reply: ReplyPromise<ConsistencyScanInterface>,
});

table!(InitializeBlobManagerRequest = 2567474 => {
    id: Uid,
    epoch: i64,
    reply: ReplyPromise<BlobManagerInterface>,
});

table!(InitializeBlobMigratorRequest = 7932681 => {
    id: Uid,
    reply: ReplyPromise<BlobMigratorInterface>,
});

table!(InitializeResolverRequest = 7413317 => {
    master_lifetime: LifetimeToken,
    recovery_count: u64,
    commit_proxy_count: i32,
    resolver_count: i32,
    master: Uid,
    reply: ReplyPromise<ResolverInterface>,
    encryption: EncryptionMode,
});

table!(InitializeStorageReply = 10390645 => {
    interface: StorageServerInterface,
    added_version: Version,
});

table!(TestedServer => { server: Uid, version: Version });

table!(InitializeStorageRequest = 16665642 => {
    seed_tag: Tag,
    id: Uid,
    interface: Uid,
    store_type: StoreType,
    reply: ReplyPromise<InitializeStorageReply>,
    tested_server: Option<TestedServer>,
    initial_cluster_version: Version,
    encryption: EncryptionMode,
});

table!(InitializeBlobWorkerReply = 6095215 => { interface: BlobWorkerInterface });

table!(InitializeBlobWorkerRequest = 5838547 => {
    id: Uid,
    interface: Uid,
    store_type: StoreType,
    reply: ReplyPromise<InitializeBlobWorkerReply>,
    encryption: EncryptionMode,
});

table!(InitializeEncryptKeyProxyRequest = 4180191 => {
    id: Uid,
    interface: Uid,
    reply: ReplyPromise<EncryptKeyProxyInterface>,
    encryption: EncryptionMode,
});

requests! {
    RecruitFromConfigurationRequest -> RecruitFromConfigurationReply,
    RecruitRemoteFromConfigurationRequest -> RecruitRemoteFromConfigurationReply,
    RecruitStorageRequest -> RecruitStorageReply,
    RecruitBlobWorkerRequest -> RecruitBlobWorkerReply,
    InitializeTLogRequest -> TLogInterface,
    InitializeLogRouterRequest -> TLogInterface,
    InitializeBackupRequest -> InitializeBackupReply,
    RecruitMasterRequest -> MasterInterface,
    InitializeCommitProxyRequest -> CommitProxyInterface,
    InitializeGrvProxyRequest -> GrvProxyInterface,
    InitializeDataDistributorRequest -> DataDistributorInterface,
    InitializeRatekeeperRequest -> RatekeeperInterface,
    InitializeConsistencyScanRequest -> ConsistencyScanInterface,
    InitializeBlobManagerRequest -> BlobManagerInterface,
    InitializeBlobMigratorRequest -> BlobMigratorInterface,
    InitializeResolverRequest -> ResolverInterface,
    InitializeStorageRequest -> InitializeStorageReply,
    InitializeBlobWorkerRequest -> InitializeBlobWorkerReply,
    InitializeEncryptKeyProxyRequest -> EncryptKeyProxyInterface,
}
