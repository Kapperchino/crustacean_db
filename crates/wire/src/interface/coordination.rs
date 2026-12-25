use bytes::Bytes;
use crustacean_core::version::Version;

use crate::{
    address::{NetworkAddress, RequestStream},
    domain::Flag,
    identity::Wrapper,
    interface::{
        common::LocalityData,
        proxy::{CommitProxyInterface, GrvProxyInterface, MutationRecord},
    },
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
};

table!(LeaderInfo = 8338794 => {
    change_id: Uid,
    serialized_info: Bytes,
    forward: Flag,
});

table!(Nomination = Wrapper::Optional.around(LeaderInfo::IDENTIFIER) => {
    leader: Option<LeaderInfo>,
});

table!(GetLeaderRequest = 214727 => {
    key: Bytes,
    known_leader: Uid,
    reply: ReplyPromise<Nomination>,
});

table!(ClientVersion => { client: Bytes, source: Bytes, protocol: Bytes });

table!(Hostname => { host: String, service: String, tls: Flag });

table!(OpenDatabaseRequest = 214728 => {
    issues: Vec<Bytes>,
    supported_versions: Vec<ClientVersion>,
    trace_log_group: Bytes,
    known_client_info: Uid,
    cluster_key: Bytes,
    coordinators: Vec<NetworkAddress>,
    reply: ReplyPromise<ClientDbInfo>,
    hostnames: Vec<Hostname>,
    internal: Flag,
});

table!(VersionHistory = 5863456 => { mutations: Vec<MutationRecord>, version: Version });

table!(TenantMode => { mode: u32 });

table!(EncryptKeyProxyInterface => {
    locality: LocalityData,
    id: Uid,
    wait_failure: RequestStream,
});

table!(ClientDbInfo = 5355080 => {
    grv_proxies: Vec<GrvProxyInterface>,
    commit_proxies: Vec<CommitProxyInterface>,
    id: Uid,
    forward: Option<Bytes>,
    history: Vec<VersionHistory>,
    tenant_mode: TenantMode,
    encrypt_key_proxy: Option<EncryptKeyProxyInterface>,
    cluster_id: Uid,
    cluster_type: i32,
    metacluster_name: Option<Bytes>,
});

table!(ProtocolInfoReply = 7784298 => { version: u64 });

table!(ProtocolInfoRequest = 13261233 => { reply: ReplyPromise<ProtocolInfoReply> });

table!(DescriptorMutableReply = 7784299 => { mutable: Flag });

table!(DescriptorMutableRequest = 214729 => { reply: ReplyPromise<DescriptorMutableReply> });

requests! {
    GetLeaderRequest -> Nomination,
    OpenDatabaseRequest -> ClientDbInfo,
    ProtocolInfoRequest -> ProtocolInfoReply,
    DescriptorMutableRequest -> DescriptorMutableReply,
}
