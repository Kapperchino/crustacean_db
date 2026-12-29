use bytes::Bytes;
use crustacean_core::error::ErrorCode;

use crate::{
    address::RequestStream, domain::Flag, endpoints, interface::common::Void, reply::ReplyPromise,
    requests, table, uid::Uid,
};

table!(HaltEncryptKeyProxyRequest = 2378138 => { requester: Uid, reply: ReplyPromise<Void> });

table!(KeyManagementHealth = 2378149 => {
    can_connect_to_service: Flag,
    can_connect_to_proxy: Flag,
    last_updated: f64,
});

table!(KeyManagementHealthRequest = 2378139 => { reply: ReplyPromise<KeyManagementHealth> });

table!(BaseCipherDetails = 2149615 => {
    domain: i64,
    id: u64,
    key: Bytes,
    check_value: u32,
    refresh_at: i64,
    expire_at: i64,
});

table!(BaseCipherKeysByIdsReply = 9485259 => {
    keys: Vec<BaseCipherDetails>,
    hits: i32,
    error: Option<ErrorCode>,
});

table!(BaseCipherName = 2180516 => { domain: i64, id: u64 });

table!(BaseCipherKeysByIdsRequest = 4930263 => {
    ciphers: Vec<BaseCipherName>,
    debug_id: Option<Uid>,
    reply: ReplyPromise<BaseCipherKeysByIdsReply>,
});

table!(LatestBaseCipherKeysReply = 4831583 => {
    keys: Vec<BaseCipherDetails>,
    hits: i32,
    error: Option<ErrorCode>,
});

table!(LatestBaseCipherKeysRequest = 1910123 => {
    domains: Vec<i64>,
    debug_id: Option<Uid>,
    reply: ReplyPromise<LatestBaseCipherKeysReply>,
});

table!(BlobMetadataDetails = 6685526 => {
    domain: i64,
    base: Option<Bytes>,
    partitions: Vec<Bytes>,
    refresh_at: f64,
    expire_at: f64,
});

table!(LatestBlobMetadataReply = 5761581 => { details: Vec<BlobMetadataDetails> });

table!(LatestBlobMetadataRequest = 3821549 => {
    domains: Vec<i64>,
    debug_id: Option<Uid>,
    reply: ReplyPromise<LatestBlobMetadataReply>,
});

table!(KmsConnectorInterface = 2416711 => { wait_failure: RequestStream });

endpoints!(KmsConnectorInterface.wait_failure => {
    look_up_by_ids: 1,
    look_up_by_domains: 2,
    get_blob_metadata: 3,
});

table!(CipherKeyDetails = 1227025 => {
    domain: i64,
    id: u64,
    key: Bytes,
    check_value: u32,
    refresh_after_seconds: Option<i64>,
    expire_after_seconds: Option<i64>,
});

table!(KmsKeysByIdsReply = 2313778 => { keys: Vec<CipherKeyDetails> });

table!(KmsKeyName = 3092256 => { domain: Option<i64>, id: u64 });

table!(KmsKeysByIdsRequest = 6913396 => {
    keys: Vec<KmsKeyName>,
    debug_id: Option<Uid>,
    reply: ReplyPromise<KmsKeysByIdsReply>,
});

table!(KmsKeysByDomainsReply = 3009025 => { keys: Vec<CipherKeyDetails> });

table!(KmsKeysByDomainsRequest = 9918682 => {
    domains: Vec<i64>,
    debug_id: Option<Uid>,
    reply: ReplyPromise<KmsKeysByDomainsReply>,
});

table!(KmsBlobMetadataReply = 2919714 => { details: Vec<BlobMetadataDetails> });

table!(KmsBlobMetadataRequest = 3913147 => {
    domains: Vec<i64>,
    debug_id: Option<Uid>,
    reply: ReplyPromise<KmsBlobMetadataReply>,
});

requests! {
    HaltEncryptKeyProxyRequest -> Void,
    KeyManagementHealthRequest -> KeyManagementHealth,
    BaseCipherKeysByIdsRequest -> BaseCipherKeysByIdsReply,
    LatestBaseCipherKeysRequest -> LatestBaseCipherKeysReply,
    LatestBlobMetadataRequest -> LatestBlobMetadataReply,
    KmsKeysByIdsRequest -> KmsKeysByIdsReply,
    KmsKeysByDomainsRequest -> KmsKeysByDomainsReply,
    KmsBlobMetadataRequest -> KmsBlobMetadataReply,
}
