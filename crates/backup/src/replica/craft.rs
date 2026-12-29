use crustacean_runtime::{fault::Fault, host::Operation, promise::Promised};
use futures::FutureExt;

use crate::{
    actor::Actor,
    file::depot::Shop,
    replica::{
        closing, copy_logs, copy_range, erase_logs, log_rounds, mirror::Mirror, restorable, start,
    },
    task_bucket::{retired::refuse, workshop::TransactionOf},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaCraft {
    CopyRange,
    ConcludeRanges,
    EraseLogs,
    CopyLogs,
    FirstRound,
    LaterRound,
    Conclude,
    Retired,
    BecomeRestorable,
    Start,
}

impl ReplicaCraft {
    pub fn named(kind: &[u8]) -> Option<Self> {
        match std::str::from_utf8(kind).ok()? {
            "db_erase_log_range"
            | "dr_skip_legacy_task"
            | "db_copy_log_range"
            | "db_copy_diff_logs"
            | "dr_abort_legacy_backup"
            | "db_backup_range"
            | "db_finish_full_backup"
            | "db_copy_logs"
            | "db_finished_full_backup"
            | "db_backup_restorable"
            | "db_start_full_backup" => Some(Self::Retired),
            name if name == copy_range::TRADE.name => Some(Self::CopyRange),
            name if name == closing::RANGES_TRADE.name => Some(Self::ConcludeRanges),
            name if name == erase_logs::TRADE.name => Some(Self::EraseLogs),
            name if name == copy_logs::TRADE.name => Some(Self::CopyLogs),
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
            Self::Conclude => begun(closing::execute(shop, database, task)),
            Self::Retired => begun(refuse(shop.host().clone(), task)),
            Self::BecomeRestorable => begun(restorable::execute(shop, database, task)),
            Self::Start => begun(start::execute(shop, database, task)),
            Self::ConcludeRanges | Self::FirstRound | Self::LaterRound => {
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
            Self::CopyLogs => begun(copy_logs::finish(shop, transaction, task)),
            Self::FirstRound => begun(log_rounds::finish_first(shop, transaction, task)),
            Self::LaterRound => begun(log_rounds::finish_later(shop, transaction, task)),
            Self::Conclude => begun(closing::finish(shop, transaction, task)),
            Self::Retired => begun(refuse(shop.host().clone(), task)),
            Self::BecomeRestorable => begun(restorable::finish(shop, transaction, task)),
            Self::Start => begun(start::finish(shop, transaction, task)),
        }
    }
}

fn begun(work: impl Future<Output = Result<(), Fault>> + 'static) -> Operation<()> {
    Actor::launch(work).boxed_local()
}
