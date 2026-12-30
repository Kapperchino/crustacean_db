use bytes::Bytes;
use crustacean_core::key::KeyRange;

use crate::{
    address::{NetworkAddress, RequestStream},
    codes,
    domain::Flag,
    identity::Wrapper,
    interface::common::Void,
    reply::ReplyPromise,
    requests, table,
};

table!(streamed ClusterInterface = 15888863 => {
    open_database: RequestStream,
    failure_monitoring: RequestStream,
    database_status: RequestStream,
    ping: RequestStream,
    get_client_workers: RequestStream,
    force_recovery: RequestStream,
    move_shard: RequestStream,
    repair_system_data: RequestStream,
    split_shard: RequestStream,
    trigger_audit: RequestStream,
});

table!(ClusterControllerClientInterface = 14997695 => { client: ClusterInterface });

table!(StatusReply = 9980504 => { document: String });

table!(StatusRequest = 14419140 => { reply: ReplyPromise<StatusReply> });

table!(streamed ClientWorkerInterface = 12418152 => {
    reboot: RequestStream,
    profiler: RequestStream,
    set_failure_injection: RequestStream,
});

table!(ClientWorkers = Wrapper::Vector.around(ClientWorkerInterface::IDENTIFIER) => {
    workers: Vec<ClientWorkerInterface>,
});

table!(ClientWorkersRequest = 10771791 => { reply: ReplyPromise<ClientWorkers> });

table!(RebootRequest = 11913957 => {
    delete_data: Flag,
    check_data: Flag,
    wait_for_duration: u32,
});

table!(ForceRecoveryRequest = 14821350 => { datacenter: Bytes, reply: ReplyPromise<Void> });

requests! {
    StatusRequest -> StatusReply,
    ClientWorkersRequest -> ClientWorkers,
    ForceRecoveryRequest -> Void,
}

table!(MoveShardRequest = 2799592 => {
    range: KeyRange,
    addresses: Vec<NetworkAddress>,
    reply: ReplyPromise<Void>,
});

table!(RepairSystemDataRequest = 2799593 => { reply: ReplyPromise<Void> });

table!(SplitShardReply = 1384440 => { shards: Vec<KeyRange> });

table!(SplitShardRequest = 1384443 => {
    range: KeyRange,
    count: i32,
    reply: ReplyPromise<SplitShardReply>,
});

codes!(ProfilerKind: i8 => {
    Gprof = 1,
    Flow = 2,
    GprofHeap = 3,
});

codes!(ProfilerAction: i8 => {
    Disable = 0,
    Enable = 1,
    Run = 2,
});

table!(ProfilerRequest = 15437862 => {
    reply: ReplyPromise<Void>,
    kind: ProfilerKind,
    action: ProfilerAction,
    duration: i32,
    output_file: Bytes,
});

table!(DiskFailure => { stall_interval: f64, stall_period: f64, throttle_period: f64 });

table!(BitFlips => { percent: f64 });

table!(SetFailureInjection = 15439864 => {
    reply: ReplyPromise<Void>,
    disk_failure: Option<DiskFailure>,
    bit_flips: Option<BitFlips>,
});

requests! {
    MoveShardRequest -> Void,
    RepairSystemDataRequest -> Void,
    SplitShardRequest -> SplitShardReply,
    ProfilerRequest -> Void,
    SetFailureInjection -> Void,
}
