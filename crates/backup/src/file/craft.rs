use crate::file::restoring::records::blame_restore;
use crustacean_runtime::{fault::Fault, host::Operation, promise::Promised};
use futures::FutureExt;

use crate::{
    actor::Actor,
    file::{
        back_range,
        depot::{Depot, Shop},
        dispatch_logs, erase_logs, finished, legacy, log_range, manifest,
        records::BackupRecords,
        restoring::{self, complete, load_logs, load_range, records::RestoreRecords},
        snapshot, start,
    },
    task_bucket::workshop::TransactionOf,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileCraft {
    AbortFiveZero,
    AbortFiveOne,
    BackRange,
    DispatchSnapshot,
    BackLogs,
    EraseLogs,
    DispatchLogs,
    Conclude,
    WriteManifest,
    Start,
    StartRestore,
    DispatchRestore,
    LoadRange,
    LoadLogs,
    CompleteRestore,
}

impl FileCraft {
    pub fn named(kind: &[u8]) -> Option<Self> {
        match std::str::from_utf8(kind).ok()? {
            "abort_legacy_backup"
            | "file_backup_diff_logs"
            | "file_backup_log_range"
            | "file_backup_logs"
            | "file_backup_range"
            | "file_backup_restorable"
            | "file_finish_full_backup"
            | "file_finished_full_backup"
            | "file_start_full_backup" => Some(Self::AbortFiveZero),
            "abort_legacy_backup_5.2"
            | "file_backup_write_range"
            | "file_backup_dispatch_ranges"
            | "file_backup_write_logs"
            | "file_backup_erase_logs"
            | "file_backup_dispatch_logs"
            | "file_backup_finished"
            | "file_backup_write_snapshot_manifest"
            | "file_backup_start" => Some(Self::AbortFiveOne),
            name if name == back_range::TRADE.name => Some(Self::BackRange),
            name if name == snapshot::TRADE.name => Some(Self::DispatchSnapshot),
            name if name == log_range::TRADE.name => Some(Self::BackLogs),
            name if name == erase_logs::TRADE.name => Some(Self::EraseLogs),
            name if name == dispatch_logs::TRADE.name => Some(Self::DispatchLogs),
            name if name == finished::TRADE.name => Some(Self::Conclude),
            name if name == manifest::TRADE.name => Some(Self::WriteManifest),
            name if name == start::TRADE.name => Some(Self::Start),
            name if name == restoring::start::TRADE.name => Some(Self::StartRestore),
            name if name == restoring::dispatch::TRADE.name => Some(Self::DispatchRestore),
            name if name == load_range::TRADE.name => Some(Self::LoadRange),
            name if name == load_logs::TRADE.name => Some(Self::LoadLogs),
            name if name == complete::TRADE.name => Some(Self::CompleteRestore),
            _ => None,
        }
    }

    pub fn execute<D: Depot>(
        self,
        shop: Shop<D>,
        database: D::Database,
        task: D::Task,
    ) -> Operation<()> {
        match self {
            Self::BackRange => begun(back_range::execute(shop, database, task)),
            Self::DispatchSnapshot => begun(snapshot::execute(shop, database, task)),
            Self::BackLogs => begun(log_range::execute(shop, database, task)),
            Self::WriteManifest => begun(manifest::execute(shop, database, task)),
            Self::Start => begun(start::execute(shop, database, task)),
            Self::StartRestore => begun(restoring::start::execute(shop, database, task)),
            Self::LoadRange => begun(load_range::execute(shop, database, task)),
            Self::LoadLogs => begun(load_logs::execute(shop, database, task)),
            Self::DispatchRestore
            | Self::CompleteRestore
            | Self::AbortFiveZero
            | Self::AbortFiveOne
            | Self::EraseLogs
            | Self::DispatchLogs
            | Self::Conclude => Promised::settled(Ok(())).boxed_local(),
        }
    }

    pub fn finish<D: Depot>(
        self,
        shop: Shop<D>,
        transaction: TransactionOf<D>,
        task: D::Task,
    ) -> Operation<()> {
        match self {
            Self::AbortFiveZero => begun(legacy::finish_five_zero(shop, transaction, task)),
            Self::AbortFiveOne => begun(legacy::finish_five_one(shop, transaction, task)),
            Self::BackRange => begun(back_range::finish(shop, transaction, task)),
            Self::DispatchSnapshot => begun(snapshot::finish(shop, transaction, task)),
            Self::BackLogs => begun(log_range::finish(shop, transaction, task)),
            Self::EraseLogs => begun(erase_logs::finish(shop, transaction, task)),
            Self::DispatchLogs => begun(dispatch_logs::finish(shop, transaction, task)),
            Self::Conclude => begun(finished::finish(shop, transaction, task)),
            Self::WriteManifest => begun(manifest::finish(shop, transaction, task)),
            Self::Start => begun(start::finish(shop, transaction, task)),
            Self::StartRestore => begun(restoring::start::finish(shop, transaction, task)),
            Self::DispatchRestore => begun(restoring::dispatch::finish(shop, transaction, task)),
            Self::LoadRange => begun(load_range::finish(shop, transaction, task)),
            Self::LoadLogs => begun(load_logs::finish(shop, transaction, task)),
            Self::CompleteRestore => begun(complete::finish(shop, transaction, task)),
        }
    }

    pub fn blame<D: Depot>(
        self,
        shop: Shop<D>,
        database: D::Database,
        task: D::Task,
        fault: Fault,
    ) -> Operation<()> {
        match self {
            Self::AbortFiveZero | Self::AbortFiveOne => Promised::settled(Ok(())).boxed_local(),
            Self::BackRange
            | Self::DispatchSnapshot
            | Self::BackLogs
            | Self::EraseLogs
            | Self::DispatchLogs
            | Self::Conclude
            | Self::WriteManifest
            | Self::Start => begun(async move {
                let records = BackupRecords::of_task(&task)?;
                let complaint = shop.complaint(&task, fault);
                shop.blame(&database, &records, fault, complaint).await
            }),
            Self::StartRestore
            | Self::DispatchRestore
            | Self::LoadRange
            | Self::LoadLogs
            | Self::CompleteRestore => begun(async move {
                let records = RestoreRecords::of_task(&task)?;
                let complaint = shop.complaint(&task, fault);
                blame_restore(&shop, &database, &records, fault, complaint).await
            }),
        }
    }
}

fn begun(work: impl Future<Output = Result<(), Fault>> + 'static) -> Operation<()> {
    Actor::launch(work).boxed_local()
}
