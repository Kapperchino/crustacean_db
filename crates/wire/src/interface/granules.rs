use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};

use crate::{
    domain::Flag,
    interface::{
        blob_worker::BlobWorkerInterface,
        common::{SpanContext, TenantInfo},
        feeds::VersionedMutations,
    },
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
};

table!(GranuleCipherKey = 7274734 => {
    domain: i64,
    id: u64,
    check_value: u32,
    salt: u64,
    key: Bytes,
});

table!(GranuleCipherKeys = 1278718 => {
    text: GranuleCipherKey,
    header: GranuleCipherKey,
    initialization_vector: Bytes,
});

table!(BlobFilePointer = 5253554 => {
    name: Bytes,
    offset: i64,
    length: i64,
    full_length: i64,
    version: Version,
    cipher_keys: Option<GranuleCipherKeys>,
});

table!(GranuleDeltas = 8563013 => { mutations: Vec<VersionedMutations> });

table!(BlobGranuleChunk = 865198 => {
    range: KeyRange,
    included_version: Version,
    snapshot_version: Version,
    snapshot_file: Option<BlobFilePointer>,
    delta_files: Vec<BlobFilePointer>,
    new_deltas: GranuleDeltas,
    tenant_prefix: Option<Bytes>,
});

table!(BlobGranuleFileReply = 6858612 => { chunks: Vec<BlobGranuleChunk> });

table!(BlobGranuleFileRequest = 4150141 => {
    range: KeyRange,
    begin_version: Version,
    read_version: Version,
    can_collapse_begin: Flag,
    tenant: TenantInfo,
    summarize: Flag,
    reply: ReplyPromise<BlobGranuleFileReply>,
});

table!(GranuleOwner => { range: KeyRange, worker: Uid });

table!(BlobGranuleLocationsReply = 2923309 => {
    granules: Vec<GranuleOwner>,
    workers: Vec<BlobWorkerInterface>,
    more: Flag,
});

table!(BlobGranuleLocationsRequest = 2508597 => {
    begin: Bytes,
    end: Option<Bytes>,
    limit: i32,
    reverse: Flag,
    reply: ReplyPromise<BlobGranuleLocationsReply>,
    span: SpanContext,
    tenant: TenantInfo,
    minimum_tenant_version: Version,
    only_granules: Flag,
});

requests! {
    BlobGranuleFileRequest -> BlobGranuleFileReply as Everyone where tenant,
    BlobGranuleLocationsRequest -> BlobGranuleLocationsReply as Everyone where tenant,
}
