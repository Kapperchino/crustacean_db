use bytes::Bytes;
use crustacean_core::version::Version;

use crate::{
    address::{NetworkAddress, RequestStream},
    domain::Flag,
    endpoints,
    identity::Wrapper,
    interface::{
        common::{KeyValue, LocalityData, Void},
        configuration::Document,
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

table!(streamed VersionHistory = 5863456 => { mutations: Vec<MutationRecord>, version: Version });

impl Document for VersionHistory {}

table!(streamed TenantMode => { mode: u32 });

table!(streamed EncryptKeyProxyInterface = 1303419 => {
    locality: LocalityData,
    id: Uid,
    wait_failure: RequestStream,
});

endpoints!(EncryptKeyProxyInterface.wait_failure => {
    halt: 1,
    get_keys_by_ids: 2,
    get_latest_keys: 3,
    get_latest_blob_metadata: 4,
    get_health: 5,
});

table!(streamed ClientDbInfo = 5355080 => {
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

table!(UniqueGeneration = 16684234 => { number: u64, owner: Uid });

table!(RegisterReadReply = 12623609 => {
    value: Option<Bytes>,
    written: UniqueGeneration,
    promised: UniqueGeneration,
});

table!(RegisterReadRequest = 8975311 => {
    key: Bytes,
    generation: UniqueGeneration,
    reply: ReplyPromise<RegisterReadReply>,
});

table!(RegisterWriteRequest = 3521510 => {
    row: KeyValue,
    generation: UniqueGeneration,
    reply: ReplyPromise<UniqueGeneration>,
});

table!(CandidacyRequest = 14473958 => {
    key: Bytes,
    candidate: LeaderInfo,
    known_leader: Uid,
    previous: Uid,
    reply: ReplyPromise<Nomination>,
});

table!(ElectionResultRequest = 11815465 => {
    key: Bytes,
    coordinators: Vec<NetworkAddress>,
    known_leader: Uid,
    reply: ReplyPromise<Nomination>,
    hostnames: Vec<Hostname>,
});

table!(HeartbeatReply = 11 => { is_leader: Flag });

table!(HeartbeatRequest = 9495992 => {
    key: Bytes,
    leader: LeaderInfo,
    previous: Uid,
    reply: ReplyPromise<HeartbeatReply>,
});

table!(ForwardRequest = 13570359 => {
    key: Bytes,
    connection: Bytes,
    reply: ReplyPromise<Void>,
});

table!(ClientSample => { address: NetworkAddress, trace_log_group: Bytes });

table!(ClientSamples => { count: i32, clients: Vec<ClientSample> });

table!(IssueSamples => { issue: Bytes, samples: ClientSamples });

table!(VersionSamples => { version: ClientVersion, samples: ClientSamples });

table!(ProtocolSamples => { protocol: Bytes, samples: ClientSamples });

table!(ClientInfoRequest = 2799502 => {
    clients: i32,
    issues: Vec<IssueSamples>,
    versions: Vec<VersionSamples>,
    protocols: Vec<ProtocolSamples>,
    known_client_info: Uid,
    reply: ReplyPromise<ClientDbInfo>,
});

requests! {
    GetLeaderRequest -> Nomination as Everyone,
    OpenDatabaseRequest -> ClientDbInfo as Everyone,
    ProtocolInfoRequest -> ProtocolInfoReply as Everyone,
    DescriptorMutableRequest -> DescriptorMutableReply,
    RegisterReadRequest -> RegisterReadReply,
    RegisterWriteRequest -> UniqueGeneration,
    CandidacyRequest -> Nomination,
    ElectionResultRequest -> Nomination,
    HeartbeatRequest -> HeartbeatReply,
    ForwardRequest -> Void,
    ClientInfoRequest -> ClientDbInfo,
}
