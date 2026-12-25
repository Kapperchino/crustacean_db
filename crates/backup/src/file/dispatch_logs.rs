use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Repetition, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    database::Transaction,
    file::{
        depot::{ACCESS, Completion, Depot, Errand, SCHEDULED_AT, Shop, Trade},
        log_range::LogRange,
        logs::Erasure,
        records::{BACKUP_AGENT, BackupRecords},
        schema::Parameter,
        status::BackupState,
    },
    packed::Element,
    subspace::Subspace,
    task_bucket::{milestone::Milestone, task::Priority, workshop::TransactionOf},
    trace::unsigned,
};

pub const TRADE: Trade = Trade {
    name: "file_backup_dispatch_logs_5.2",
    version: 1,
};
const PREVIOUS: Parameter<Version> = Parameter::named("prevBeginVersion");
const BEGIN: Parameter<Version> = Parameter::named("beginVersion");
const LAST_RESTORABLE: &[u8] = b"last_restorable";

pub struct LogDispatch {
    pub priority: Priority,
    pub previous: Version,
    pub begin: Version,
    pub completion: Completion,
    pub after: Option<Milestone>,
    pub at: Option<Version>,
}

enum Copying {
    ByTasks,
    ByWorkers,
}

impl<D: Depot> Shop<D> {
    pub async fn order_log_dispatch(
        &self,
        transaction: &TransactionOf<D>,
        records: &BackupRecords,
        dispatch: LogDispatch,
    ) -> Result<Bytes, Fault> {
        let settings = [PREVIOUS.to(&dispatch.previous), BEGIN.to(&dispatch.begin)];
        let errand = Errand {
            priority: dispatch.priority,
            after: dispatch.after,
            settings: settings
                .into_iter()
                .chain(dispatch.at.map(|at| SCHEDULED_AT.to(&at)))
                .collect(),
            ..Errand::new(TRADE, &records.0, dispatch.completion)
        };
        self.send(transaction, errand).await
    }

    pub fn note_restorable(
        &self,
        transaction: &TransactionOf<D>,
        tag: Option<Bytes>,
        restorable: Option<Version>,
    ) -> Result<(), Fault> {
        match (restorable, tag) {
            (Some(Version(restorable)), Some(tag)) => {
                self.depot.meet_agent();
                ACCESS
                    .iter()
                    .try_for_each(|privilege| transaction.claim(*privilege))?;
                let agency = Bytes::from_static(BACKUP_AGENT);
                let latest = Subspace::starting_with(agency).within(LAST_RESTORABLE);
                transaction.set(&latest.pack(Element::Text(tag)), &restorable.to_le_bytes())
            }
            _ => Ok(()),
        }
    }
}

pub async fn finish<D: Depot>(
    shop: Shop<D>,
    transaction: TransactionOf<D>,
    task: D::Task,
) -> Result<(), Fault> {
    let database = shop.depot.database_of(&transaction);
    shop.check_version(&database, &task, TRADE).await?;
    ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let done = shop.done(&task);
    let previous = PREVIOUS.demand(&task)?;
    let begin = BEGIN.demand(&task)?;
    let records = BackupRecords::of_task(&task)?;
    records.latest_log_end().set(&transaction, &begin)?;
    let (stops, restorable, state, tag, latest_snapshot, partitioned) = futures::try_join!(
        records.stops_when_done().demand(&transaction),
        records.latest_restorable(&transaction),
        records.state().demand(&transaction),
        records.tag().get(&transaction),
        records.latest_snapshot_end().get(&transaction),
        records.has_partitioned_logs().get(&transaction),
    )?;
    shop.note_restorable(&transaction, tag, restorable)?;
    if restorable.is_some() && state != BackupState::Differential {
        records
            .state()
            .set(&transaction, &BackupState::Differential)?;
    }
    let dispatch = Dispatch {
        shop: &shop,
        transaction: &transaction,
        task: &task,
        records,
        done,
        previous,
        begin,
        restorable: restorable.map_or(-1, |Version(restorable)| restorable),
    };
    match (stops, restorable) {
        (true, Some(_)) => dispatch.conclude().await,
        _ => {
            let priority = latest_snapshot.map_or(Priority::LOWEST, |_| Priority(1));
            let copying = match partitioned {
                Some(true) => Copying::ByWorkers,
                _ => Copying::ByTasks,
            };
            dispatch.carry_on(priority, copying).await
        }
    }
}

struct Dispatch<'a, D: Depot> {
    shop: &'a Shop<D>,
    transaction: &'a TransactionOf<D>,
    task: &'a D::Task,
    records: BackupRecords,
    done: Milestone,
    previous: Version,
    begin: Version,
    restorable: i64,
}

impl<D: Depot> Dispatch<'_, D> {
    async fn conclude(self) -> Result<(), Fault> {
        futures::try_join!(self.shop.reach(self.done, self.transaction), async {
            self.shop.finish(self.transaction, self.task)
        })?;
        self.shop.host().report(
            unsigned(Severity::Info, c"FileBackupLogsDispatchDone")
                .detail(c"BackupUID", self.records.job())
                .detail(c"BeginVersion", self.begin.0)
                .detail(c"RestorableVersion", self.restorable),
        );
        Ok(())
    }

    async fn carry_on(self, priority: Priority, copying: Copying) -> Result<(), Fault> {
        let knobs = self.shop.knobs();
        let Version(now) = self.transaction.read_version().await?;
        let least = self.begin.0 + (knobs.log_blocks - 1) * knobs.block_versions;
        let end = Version(least.max(now + 1));
        self.shop.host().report(
            unsigned(Severity::Info, c"FileBackupLogDispatch")
                .repeated(Repetition::OncePerMinute)
                .detail(c"BeginVersion", self.begin.0)
                .detail(c"EndVersion", end.0)
                .detail(c"RestorableVersion", self.restorable),
        );
        let batch = self.shop.create_milestone(self.transaction)?;
        match copying {
            Copying::ByTasks => self.copy(priority, end, batch).await?,
            Copying::ByWorkers => self.look_again(end).await?,
        }
        self.shop.finish(self.transaction, self.task)?;
        self.shop.host().report(
            unsigned(Severity::Info, c"FileBackupLogsDispatchContinuing")
                .repeated(Repetition::OncePerMinute)
                .detail(c"BackupUID", self.records.job())
                .detail(c"BeginVersion", self.begin.0)
                .detail(c"EndVersion", end.0),
        );
        Ok(())
    }

    async fn copy(&self, priority: Priority, end: Version, batch: Milestone) -> Result<(), Fault> {
        let logs = LogRange {
            priority,
            begin: self.begin,
            end,
            completion: Completion::Joining(batch.clone()),
        };
        self.shop
            .order_log_range(self.transaction, &self.records, logs)
            .await?;
        let next = LogDispatch {
            after: Some(batch),
            ..self.next(priority, end)
        };
        self.shop
            .order_log_dispatch(self.transaction, &self.records, next)
            .await?;
        match self.previous > Version(0) {
            false => Ok(()),
            true => {
                let destination = self.records.destination().demand(self.transaction).await?;
                Erasure {
                    job: &self.records.job().bytes(),
                    destination: &destination,
                    until: Some(self.begin),
                    versions_per_hash: self.shop.knobs().block_versions,
                    rows: self.shop.knobs().row_limit as usize,
                }
                .perform(self.shop.host(), self.transaction)
                .await
            }
        }
    }

    async fn look_again(&self, end: Version) -> Result<(), Fault> {
        let knobs = self.shop.knobs();
        let Version(now) = self.transaction.read_version().await?;
        let at = now + knobs.poll_seconds * knobs.poll_versions_per_second;
        let next = LogDispatch {
            at: Some(Version(at)),
            ..self.next(Priority(1), end)
        };
        self.shop
            .order_log_dispatch(self.transaction, &self.records, next)
            .await
            .map(|_| ())
    }

    fn next(&self, priority: Priority, end: Version) -> LogDispatch {
        LogDispatch {
            priority,
            previous: self.begin,
            begin: end,
            completion: Completion::Signalling(self.done.key().clone()),
            after: None,
            at: None,
        }
    }
}
