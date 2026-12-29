use anyhow::Result;
use bytes::{Bytes, BytesMut};
use crustacean_core::{tag::Locality, version::Version};

use crate::{
    address::RequestStream,
    codes,
    domain::Flag,
    interface::{
        common::LocalityData, log::TLogInterface, replication::ReplicationPolicy,
        settings::LogVersion,
    },
    streaming::Streamed,
    table,
    uid::Uid,
};

fn write_known<T: Streamed>(interface: &Option<T>, id: Uid, output: &mut BytesMut) {
    interface.write(output);
    if interface.is_none() {
        id.write(output);
    }
}

fn read_known<T: Streamed>(
    input: &mut Bytes,
    identify: impl Fn(&T) -> Uid,
) -> Result<(Option<T>, Uid)> {
    let interface = Option::<T>::read(input)?;
    let id = match &interface {
        Some(interface) => identify(interface),
        None => Uid::read(input)?,
    };
    Ok((interface, id))
}

table!(streamed BackupInterface = 6762745 => { wait_failure: RequestStream, locality: LocalityData });

table!(KnownTLog => { interface: Option<TLogInterface>, id: Uid });

impl Streamed for KnownTLog {
    fn write(&self, output: &mut BytesMut) {
        write_known(&self.interface, self.id, output);
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        read_known(input, |log: &TLogInterface| log.id)
            .map(|(interface, id)| Self { interface, id })
    }
}

table!(KnownBackupWorker => { interface: Option<BackupInterface>, id: Uid });

impl Streamed for KnownBackupWorker {
    fn write(&self, output: &mut BytesMut) {
        write_known(&self.interface, self.id, output);
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        read_known(input, |worker: &BackupInterface| {
            worker.wait_failure.endpoint.token
        })
        .map(|(interface, id)| Self { interface, id })
    }
}

table!(streamed TLogSet = 6302317 => {
    logs: Vec<KnownTLog>,
    log_routers: Vec<KnownTLog>,
    write_anti_quorum: i32,
    replication_factor: i32,
    policy: ReplicationPolicy,
    localities: Vec<LocalityData>,
    is_local: Flag,
    locality: Locality,
    start_version: Version,
    satellite_tag_locations: Vec<Vec<i32>>,
    log_version: LogVersion,
    backup_workers: Vec<KnownBackupWorker>,
});

table!(streamed OldTLogConfiguration = 16233772 => {
    log_sets: Vec<TLogSet>,
    epoch_begin: Version,
    epoch_end: Version,
    log_router_tags: i32,
    pseudo_localities: Vec<Locality>,
    transaction_state_tags: i32,
    epoch: u64,
    recover_at: Version,
});

codes!(LogSystemKind: i32 => {
    Empty = 0,
    TagPartitioned = 2,
});

table!(streamed LogSystemConfig = 16360847 => {
    kind: LogSystemKind,
    log_sets: Vec<TLogSet>,
    log_router_tags: i32,
    old_logs: Vec<OldTLogConfiguration>,
    expected_log_sets: i32,
    recruitment: Uid,
    stopped: Flag,
    recovered_at: Option<Version>,
    pseudo_localities: Vec<Locality>,
    transaction_state_tags: i32,
    epoch: u64,
    oldest_backup_epoch: u64,
});
