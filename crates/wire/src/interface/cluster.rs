use bytes::Bytes;

use crate::{
    address::RequestStream, domain::Flag, identity::Wrapper, interface::common::Void,
    reply::ReplyPromise, requests, table,
};

table!(ClusterInterface = 15888863 => {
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

table!(ClientWorkerInterface = 12418152 => {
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
