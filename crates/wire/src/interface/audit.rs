use crustacean_core::key::KeyRange;

use crate::{
    codes,
    domain::Flag,
    interface::{configuration::Document, settings::StoreType},
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
};

codes!(AuditPhase: u8 => {
    Invalid = 0,
    Running = 1,
    Complete = 2,
    Error = 3,
    Failed = 4,
});

codes!(AuditType: u8 => {
    Invalid = 0,
    ValidateHighAvailability = 1,
    ValidateReplica = 2,
    ValidateLocationMetadata = 3,
    ValidateStorageServerShard = 4,
});

table!(AuditStorageState = 13804340 => {
    id: Uid,
    storage_server: Uid,
    range: KeyRange,
    kind: AuditType,
    phase: AuditPhase,
    error: String,
    distributor: Uid,
    store_type: StoreType,
});

impl Document for AuditStorageState {}

table!(AuditStorageRequest = 13804341 => {
    id: Uid,
    range: KeyRange,
    kind: AuditType,
    target_servers: Vec<Uid>,
    reply: ReplyPromise<AuditStorageState>,
    distributor: Uid,
});

table!(TriggeredAudit = Uid::IDENTIFIER => { id: Uid });

table!(TriggerAuditRequest = 1384445 => {
    kind: AuditType,
    range: KeyRange,
    id: Uid,
    cancel: Flag,
    reply: ReplyPromise<TriggeredAudit>,
    store_type: StoreType,
});

requests! {
    AuditStorageRequest -> AuditStorageState,
    TriggerAuditRequest -> TriggeredAudit,
}
