use crustacean_runtime::{fault::Fault, host::Operation, promise::Promised};
use futures::FutureExt;

use crate::{
    actor::Actor,
    file::depot::Shop,
    replica::{
        closing, copy_logs, copy_range, erase_logs, log_rounds, mirror::Mirror, restorable, start,
        upgrade,
    },
    task_bucket::workshop::TransactionOf,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaCraft {
    CopyRange,
    ConcludeRanges,
    EraseLogs,
    CopyLogs,
    CopyLogsLegacy,
    FirstRound,
    LaterRound,
    Conclude,
    SkipLegacy,
    AbortLegacy,
    UpgradeRounds,
    BecomeRestorable,
    Start,
}

impl ReplicaCraft {
    pub fn named(kind: &[u8]) -> Option<Self> {
        match std::str::from_utf8(kind).ok()? {
            "db_erase_log_range" | "dr_skip_legacy_task" => Some(Self::SkipLegacy),
            "db_backup_range"
            | "db_finish_full_backup"
            | "db_copy_logs"
            | "db_finished_full_backup"
            | "db_backup_restorable"
            | "db_start_full_backup" => Some(Self::AbortLegacy),
            name if name == upgrade::ABORT_TRADE.name => Some(Self::AbortLegacy),
            name if name == upgrade::UPGRADE_TRADE.name => Some(Self::UpgradeRounds),
            name if name == copy_range::TRADE.name => Some(Self::CopyRange),
            name if name == closing::RANGES_TRADE.name => Some(Self::ConcludeRanges),
            name if name == erase_logs::TRADE.name => Some(Self::EraseLogs),
            name if name == copy_logs::TRADE.name => Some(Self::CopyLogs),
            name if name == copy_logs::LEGACY_TRADE.name => Some(Self::CopyLogsLegacy),
            name if name == log_rounds::FIRST_TRADE.name => Some(Self::FirstRound),
            name if name == log_rounds::LATER_TRADE.name => Some(Self::LaterRound),
            name if name == closing::TRADE.name => Some(Self::Conclude),
            name if name == restorable::TRADE.name => Some(Self::BecomeRestorable),
            name if name == start::TRADE.name => Some(Self::Start),
            _ => None,
        }
    }

    pub fn execute<M: Mirror>(
        self,
        shop: Shop<M>,
        database: M::Database,
        task: M::Task,
    ) -> Operation<()> {
        match self {
            Self::CopyRange => begun(copy_range::execute(shop, database, task)),
            Self::EraseLogs => begun(erase_logs::execute(shop, database, task)),
            Self::CopyLogs => begun(copy_logs::execute(shop, database, task)),
            Self::CopyLogsLegacy => begun(copy_logs::execute_legacy(shop, database, task)),
            Self::Conclude => begun(closing::execute(shop, database, task)),
            Self::AbortLegacy => begun(upgrade::execute_abort(shop, database, task)),
            Self::UpgradeRounds => begun(upgrade::execute_upgrade(shop, database, task)),
            Self::BecomeRestorable => begun(restorable::execute(shop, database, task)),
            Self::Start => begun(start::execute(shop, database, task)),
            Self::ConcludeRanges | Self::FirstRound | Self::LaterRound | Self::SkipLegacy => {
                Promised::settled(Ok(())).boxed_local()
            }
        }
    }

    pub fn finish<M: Mirror>(
        self,
        shop: Shop<M>,
        transaction: TransactionOf<M>,
        task: M::Task,
    ) -> Operation<()> {
        match self {
            Self::CopyRange => begun(copy_range::finish(shop, transaction, task)),
            Self::ConcludeRanges => begun(closing::finish_ranges(shop, transaction, task)),
            Self::EraseLogs => begun(erase_logs::finish(shop, transaction, task)),
            Self::CopyLogs => begun(copy_logs::finish(shop, transaction, task, copy_logs::TRADE)),
            Self::CopyLogsLegacy => begun(copy_logs::finish(
                shop,
                transaction,
                task,
                copy_logs::LEGACY_TRADE,
            )),
            Self::FirstRound => begun(log_rounds::finish_first(shop, transaction, task)),
            Self::LaterRound => begun(log_rounds::finish_later(shop, transaction, task)),
            Self::Conclude => begun(closing::finish(shop, transaction, task)),
            Self::SkipLegacy => begun(upgrade::finish_skipped(shop, transaction, task)),
            Self::AbortLegacy => begun(upgrade::finish_abort(shop, transaction, task)),
            Self::UpgradeRounds => begun(upgrade::finish_upgrade(shop, transaction, task)),
            Self::BecomeRestorable => begun(restorable::finish(shop, transaction, task)),
            Self::Start => begun(start::finish(shop, transaction, task)),
        }
    }
}

fn begun(work: impl Future<Output = Result<(), Fault>> + 'static) -> Operation<()> {
    Actor::launch(work).boxed_local()
}
