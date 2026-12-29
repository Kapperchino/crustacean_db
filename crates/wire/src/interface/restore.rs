use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};

use crate::{
    address::RequestStream, codes, domain::Flag, interface::proxy::MutationRecord,
    reply::ReplyPromise, requests, table, uid::Uid,
};

codes!(RestoreRole: i32 => {
    Invalid = 0,
    Controller = 1,
    Loader = 2,
    Applier = 3,
});

table!(RestoreCommonReply = 5808787 => { id: Uid, is_duplicated: Flag });

table!(RestoreSimpleRequest = 16448937 => { reply: ReplyPromise<RestoreCommonReply> });

table!(RestoreWorkerInterface = 15715718 => {
    id: Uid,
    heartbeat: RequestStream,
    recruit_role: RequestStream,
    terminate: RequestStream,
});

table!(RestoreNode = 12199691 => { id: Uid, role: RestoreRole });

table!(RestoreLoaderInterface = 358571 => {
    node: RestoreNode,
    heartbeat: RequestStream,
    update_system_info: RequestStream,
    load_file: RequestStream,
    send_mutations: RequestStream,
    begin_version_batch: RequestStream,
    finish_version_batch: RequestStream,
    collect_interfaces: RequestStream,
    finish_restore: RequestStream,
});

table!(RestoreApplierInterface = 3921400 => {
    node: RestoreNode,
    heartbeat: RequestStream,
    send_mutation_vector: RequestStream,
    apply_to_database: RequestStream,
    begin_version_batch: RequestStream,
    collect_interfaces: RequestStream,
    finish_restore: RequestStream,
    update_rate: RequestStream,
});

table!(RestoreControllerInterface = 11642024 => { node: RestoreNode, samples: RequestStream });

table!(KnownApplier => { id: Uid, interface: RestoreApplierInterface });

table!(RestoreSystemInfo => { appliers: Vec<KnownApplier> });

table!(RestoreAsset => {
    id: Uid,
    begin_version: Version,
    end_version: Version,
    range: KeyRange,
    file_name: Bytes,
    file_index: i32,
    partition: i32,
    offset: i64,
    length: i64,
    added_prefix: Bytes,
    removed_prefix: Bytes,
    batch_index: i32,
});

table!(LoadingParameters = 246621 => {
    is_range_file: Flag,
    url: Bytes,
    proxy: Option<Bytes>,
    range_version: Option<Version>,
    block_size: i64,
    asset: RestoreAsset,
});

table!(RecruitRestoreRoleReply = 13532876 => {
    id: Uid,
    role: RestoreRole,
    loader: Option<RestoreLoaderInterface>,
    applier: Option<RestoreApplierInterface>,
});

table!(RecruitRestoreRoleRequest = 3136280 => {
    controller: RestoreControllerInterface,
    role: RestoreRole,
    node_index: i32,
    reply: ReplyPromise<RecruitRestoreRoleReply>,
});

table!(VersionedRange => { range: KeyRange, version: Version });

table!(RestoreSystemInfoRequest = 8851877 => {
    information: RestoreSystemInfo,
    range_versions: Vec<VersionedRange>,
    reply: ReplyPromise<RestoreCommonReply>,
});

table!(SampledMutation => { key: Bytes, size: i64 });

table!(RestoreSamplesRequest = 10751035 => {
    id: Uid,
    batch_index: i32,
    samples: Vec<SampledMutation>,
    reply: ReplyPromise<RestoreCommonReply>,
});

table!(RestoreLoadFileReply = 523470 => { parameters: LoadingParameters, is_duplicated: Flag });

table!(RestoreLoadFileRequest = 9780148 => {
    batch_index: i32,
    parameters: LoadingParameters,
    reply: ReplyPromise<RestoreLoadFileReply>,
});

table!(ApplierOfRange => { begin: Bytes, applier: Uid });

table!(RestoreSendMutationsRequest = 1718441 => {
    batch_index: i32,
    appliers: Vec<ApplierOfRange>,
    use_range_file: Flag,
    reply: ReplyPromise<RestoreCommonReply>,
});

table!(LogMessageVersion => { version: Version, sub: u32 });

table!(LoggedMutation => { mutation: MutationRecord, version: LogMessageVersion });

table!(RestoreVersionedMutationsRequest = 2655701 => {
    batch_index: i32,
    asset: RestoreAsset,
    message_index: Version,
    is_range_file: Flag,
    mutations: Vec<LoggedMutation>,
    reply: ReplyPromise<RestoreCommonReply>,
});

table!(RestoreVersionBatchRequest = 13337457 => {
    batch_index: i32,
    reply: ReplyPromise<RestoreCommonReply>,
});

table!(RestoreFinishRequest = 13018413 => {
    terminate: Flag,
    reply: ReplyPromise<RestoreCommonReply>,
});

table!(RestoreUpdateRateReply = 13018414 => { id: Uid, remaining_megabytes: f64 });

table!(RestoreUpdateRateRequest = 13018415 => {
    batch_index: i32,
    write_megabytes: f64,
    reply: ReplyPromise<RestoreUpdateRateReply>,
});

requests! {
    RestoreSimpleRequest -> RestoreCommonReply,
    RecruitRestoreRoleRequest -> RecruitRestoreRoleReply,
    RestoreSystemInfoRequest -> RestoreCommonReply,
    RestoreSamplesRequest -> RestoreCommonReply,
    RestoreLoadFileRequest -> RestoreLoadFileReply,
    RestoreSendMutationsRequest -> RestoreCommonReply,
    RestoreVersionedMutationsRequest -> RestoreCommonReply,
    RestoreVersionBatchRequest -> RestoreCommonReply,
    RestoreFinishRequest -> RestoreCommonReply,
    RestoreUpdateRateRequest -> RestoreUpdateRateReply,
}
