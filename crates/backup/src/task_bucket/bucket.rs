use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode, key::KeyRange, protocol::Direction, selector::KeySelector, version::Version,
};
use crustacean_runtime::{
    event::{Event, Severity, Value},
    fault::Fault,
    host::{Host, Operation},
};
use futures::{FutureExt, future::try_join};

use crate::{
    actor::Actor,
    config::unpacked_version,
    database::{Isolation, Privilege, Row, Rows, Selection, Transaction},
    subspace::Subspace,
    task_bucket::{
        task::{KIND, PRIORITY, Priority, SCHEDULED, Task, VALID_KEY, VALID_VALUE, bind},
        workshop::{TransactionOf, Workshop},
    },
    trace::unsigned,
};

pub const LAST_ID: &[u8] = &[0xff; 16];
const INTERRUPTED: Fault = Fault::genuine(ErrorCode(2382));

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Access(pub Vec<Privilege>);

impl Access {
    pub fn claim(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        self.0
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Limits {
    pub highest_priority: Priority,
    pub timeout_versions: u32,
    pub timeout_check_odds: f64,
    pub timeout_jitter_offset: f64,
    pub timeout_jitter_range: f64,
    pub activity_check_seconds: f64,
    pub activity_checks: i32,
    pub requeued_keys: i32,
    pub versions_per_second: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Urgency {
    Usual,
    Background,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Parameters {
    Kept,
    Updated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Running,
    Finished,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Validity {
    Valid,
    Invalid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Revival {
    Revived,
    NothingTimedOut,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stock {
    Empty,
    Filled,
}

impl From<Rows> for Stock {
    fn from(rows: Rows) -> Self {
        match Vec::from(rows).is_empty() {
            true => Self::Empty,
            false => Self::Filled,
        }
    }
}

enum Search<T> {
    Repeated,
    Ended(Option<T>),
}

struct Found {
    space: Subspace,
    key: Bytes,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Bucket {
    pub space: Subspace,
    pub access: Access,
    pub urgency: Urgency,
    pub limits: Limits,
}

impl Bucket {
    pub fn pause_key(&self) -> Bytes {
        self.space.pack(&b"pause"[..])
    }

    pub fn count_key(&self) -> Bytes {
        self.space.pack(&b"task_count"[..])
    }

    pub fn active_key(&self) -> Bytes {
        self.space.pack(&b"ac"[..])
    }

    pub fn available(&self, priority: Priority) -> Subspace {
        match priority {
            Priority::LOWEST => self.space.within(&b"av"[..]),
            Priority(level) => self.space.within(&b"avp"[..]).within(i64::from(level)),
        }
    }

    fn timeouts(&self) -> Subspace {
        self.space.within(&b"to"[..])
    }

    fn running(&self, deadline: Version, key: Bytes) -> Subspace {
        self.timeouts().within(deadline.0).within(key)
    }

    fn running_task(&self, task: &impl Task) -> Subspace {
        self.running(task.deadline(), task.key())
    }

    fn priority_of(&self, stored: Option<&Bytes>) -> Result<Priority, Fault> {
        Priority::stored(stored, self.limits.highest_priority)
    }

    pub fn clear(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        self.access.claim(transaction)?;
        transaction.clear(&self.space.range())
    }

    pub fn pause(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        self.access.claim(transaction)?;
        transaction.set(&self.pause_key(), b"")
    }

    pub fn resume(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        self.access.claim(transaction)?;
        transaction.clear(&KeyRange::single(self.pause_key()))
    }

    pub fn add<W: Workshop>(
        &self,
        workshop: &W,
        transaction: &TransactionOf<W>,
        task: &W::Task,
    ) -> Result<Bytes, Fault> {
        self.access.claim(transaction)?;
        let key = Bytes::from(workshop.unique_id().to_string());
        let scheduled = task.find(SCHEDULED).map(|value| unpacked_version(&value));
        let space = match scheduled.transpose()? {
            Some(version) if version != crate::keys::INVALID => self.running(version, key.clone()),
            Some(_) | None => self
                .available(self.priority_of(task.find(PRIORITY).as_ref())?)
                .within(key.clone()),
        };
        store(transaction, &space, task.parameters())?;
        transaction.add(&self.count_key(), 1)?;
        Ok(key)
    }

    pub async fn add_validated<W: Workshop>(
        &self,
        workshop: &W,
        transaction: &TransactionOf<W>,
        task: &W::Task,
        validation_key: &Bytes,
    ) -> Result<Bytes, Fault> {
        self.access.claim(transaction)?;
        let value = validation_value(
            workshop.host(),
            transaction,
            task,
            validation_key,
            c"TaskBucketAddTaskInvalidKey",
        )
        .await?;
        bind(task, validation_key, &value);
        self.add(workshop, transaction, task)
    }

    pub fn finish(&self, transaction: &impl Transaction, task: &impl Task) -> Result<(), Fault> {
        self.access.claim(transaction)?;
        transaction.add(&self.count_key(), -1)?;
        transaction.clear(&self.running_task(task).range())
    }

    pub async fn claim_one<W: Workshop>(
        &self,
        workshop: &W,
        transaction: &TransactionOf<W>,
    ) -> Result<Option<W::Task>, Fault> {
        let mut search = self.search(workshop, transaction).await?;
        while let Search::Repeated = search {
            search = self.search(workshop, transaction).await?;
        }
        match search {
            Search::Ended(task) => Ok(task),
            Search::Repeated => Err(Fault::violated("the search for a task has ended")),
        }
    }

    async fn search<W: Workshop>(
        &self,
        workshop: &W,
        transaction: &TransactionOf<W>,
    ) -> Result<Search<W::Task>, Fault> {
        match self.urgency {
            Urgency::Background => transaction.claim(Privilege::Background)?,
            Urgency::Usual => {}
        }
        self.access.claim(transaction)?;
        if workshop.host().uniform() < self.limits.timeout_check_odds {
            self.requeue(transaction).await?;
        }
        match self.find(workshop, transaction).await? {
            Some(found) => {
                let task = self.move_to_running(workshop, transaction, found).await?;
                Ok(Search::Ended(Some(task)))
            }
            None => match self.requeue(transaction).await? {
                Revival::Revived => Ok(Search::Repeated),
                Revival::NothingTimedOut => Ok(Search::Ended(None)),
            },
        }
    }

    async fn find<W: Workshop>(
        &self,
        workshop: &W,
        transaction: &TransactionOf<W>,
    ) -> Result<Option<Found>, Fault> {
        let searches: Vec<(Subspace, Actor<Option<Bytes>>)> = self
            .limits
            .highest_priority
            .downwards()
            .map(|priority| {
                let space = self.available(priority);
                let drawn = Bytes::from(workshop.unique_id().to_string());
                let search = Actor::launch(random_key(transaction.clone(), space.clone(), drawn));
                (space, search)
            })
            .collect();
        let mut found = None;
        for (space, search) in searches {
            found = match found {
                Some(found) => {
                    drop(search);
                    Some(found)
                }
                None => search.await?.map(|key| Found { space, key }),
            };
        }
        Ok(found)
    }

    async fn move_to_running<W: Workshop>(
        &self,
        workshop: &W,
        transaction: &TransactionOf<W>,
        found: Found,
    ) -> Result<W::Task, Fault> {
        let key = found.space.unpack(&found.key)?.element(0)?.text()?.clone();
        let available = found.space.within(key.clone());
        let task = workshop.blank_task();
        let parameters = transaction
            .scan(&available.range(), workshop.row_limit())
            .await?;
        let version = transaction.read_version().await?;
        let share = self.limits.timeout_jitter_offset
            + self.limits.timeout_jitter_range * workshop.host().uniform();
        let patience = (f64::from(self.limits.timeout_versions) * share) as i64;
        let deadline = Version(version.0 + patience);
        task.claim(&key, deadline);
        let running = self.running(deadline, key);
        Vec::from(parameters).iter().try_for_each(|row| {
            let unpacked = available.unpack(&row.key)?;
            let name = unpacked.element(0)?.text()?;
            task.set(name, &row.value);
            transaction.set(&running.pack(name.clone()), &row.value)
        })?;
        transaction.clear(&available.range())?;
        let mark = workshop.unique_id().to_string();
        transaction.set(&self.active_key(), mark.as_bytes())?;
        Ok(task)
    }

    pub async fn verify(
        &self,
        host: &impl Host,
        transaction: &impl Transaction,
        task: &impl Task,
    ) -> Result<Validity, Fault> {
        match (task.find(VALID_KEY), task.find(VALID_VALUE)) {
            (None, _) => {
                host.report(invalid(task).detail(c"ReservedTaskParamValidKey", "missing"));
                Ok(Validity::Invalid)
            }
            (Some(key), None) => {
                host.report(
                    invalid(task)
                        .detail(c"ReservedTaskParamValidKey", &key)
                        .detail(c"ReservedTaskParamValidValue", "missing"),
                );
                Ok(Validity::Invalid)
            }
            (Some(key), Some(value)) => {
                self.access.claim(transaction)?;
                let stored = transaction.get(&key).await?;
                let problem = match &stored {
                    None => Some((c"TaskBucketTaskVerifyInvalidTask", Value::from("missing"))),
                    Some(stored) => (*stored != value)
                        .then(|| (c"TaskBucketTaskVerifyAbortedTask", Value::from(stored))),
                };
                let validity = problem
                    .as_ref()
                    .map_or(Validity::Valid, |_| Validity::Invalid);
                problem.into_iter().for_each(|(kind, stored)| {
                    host.report(
                        about(kind, task)
                            .detail(c"ReservedTaskParamValidKey", &key)
                            .detail(c"ReservedTaskParamValidValue", &value)
                            .detail(c"KeyValue", stored),
                    );
                });
                Ok(validity)
            }
        }
    }

    pub async fn standing(
        &self,
        transaction: &impl Transaction,
        task: &impl Task,
    ) -> Result<Standing, Fault> {
        self.access.claim(transaction)?;
        let running = self.running_task(task).range();
        match Stock::from(transaction.scan(&running, 1).await?) {
            Stock::Filled => Ok(Standing::Running),
            Stock::Empty => Ok(Standing::Finished),
        }
    }

    pub async fn keep_running<W: Workshop>(
        &self,
        workshop: &W,
        transaction: &TransactionOf<W>,
        task: &W::Task,
    ) -> Result<(), Fault> {
        let standing = Actor::launch({
            let (bucket, transaction, task) = (self.clone(), transaction.clone(), task.clone());
            async move { bucket.standing(&transaction, &task).await }
        });
        let validity = Actor::launch({
            let (bucket, transaction, task) = (self.clone(), transaction.clone(), task.clone());
            let host = workshop.host().clone();
            async move { bucket.verify(&host, &transaction, &task).await }
        });
        match try_join(standing, validity).await? {
            (Standing::Running, Validity::Valid) => Ok(()),
            (Standing::Finished, _) | (_, Validity::Invalid) => Err(INTERRUPTED),
        }
    }

    pub async fn extend<W: Workshop>(
        &self,
        workshop: &W,
        transaction: &TransactionOf<W>,
        task: &W::Task,
        parameters: Parameters,
        requested: Option<Version>,
    ) -> Result<Version, Fault> {
        self.access.claim(transaction)?;
        self.keep_running(workshop, transaction, task).await?;
        let old = self.running_task(task);
        let Version(now) = transaction.read_version().await?;
        let wanted = requested.map_or(
            now + i64::from(self.limits.timeout_versions),
            |Version(requested)| requested.max(now + 1),
        );
        let deadline = Version(wanted.max(task.deadline().0 + 1));
        let new = self.running(deadline, task.key());
        transaction.guard_reads(&old.range())?;
        transaction.guard_writes(&new.range())?;
        match parameters {
            Parameters::Updated => store(transaction, &new, task.parameters())?,
            Parameters::Kept => {
                let stored = transaction.scan(&old.range(), workshop.row_limit()).await?;
                Vec::from(stored).iter().try_for_each(|row| {
                    let name = Bytes::from(&old.unpack(&row.key)?);
                    let moved = [new.key().as_ref(), &name].concat();
                    transaction.set(&moved, &row.value)
                })?;
            }
        }
        transaction.clear(&old.range())?;
        Ok(deadline)
    }

    async fn requeue(&self, transaction: &impl Transaction) -> Result<Revival, Fault> {
        let now = transaction.read_version().await?;
        let timeouts = self.timeouts();
        let begin = timeouts.within(0).range().begin().clone();
        let end = timeouts.within(now.0).range().end().clone();
        let expired = KeyRange::new(begin.clone(), end).map_err(Fault::genuine)?;
        let found = transaction
            .scan(&expired, self.limits.requeued_keys as usize)
            .await?;
        let (rows, extent) = match found {
            Rows::Complete(rows) => (rows, Extent::Everything),
            Rows::Limited(rows) => (rows, Extent::WholeTasks),
        };
        let tasks = expired_tasks(&timeouts, rows)?;
        let moved = match extent {
            Extent::Everything => tasks.as_slice(),
            Extent::WholeTasks => tasks.split_last().map_or(&[][..], |(_, whole)| whole),
        };
        moved.iter().try_for_each(|task| {
            let stored = task.parameters.iter().find(|row| row.key == PRIORITY);
            let priority = self.priority_of(stored.map(|row| &row.value))?;
            let space = self.available(priority).within(task.key.clone());
            store(transaction, &space, task.parameters.clone())
        })?;
        match (extent, tasks.last()) {
            (Extent::Everything, None) => Ok(Revival::NothingTimedOut),
            (Extent::Everything, Some(_)) => {
                transaction.clear(&expired)?;
                Ok(Revival::Revived)
            }
            (Extent::WholeTasks, last) => {
                let unfinished = last
                    .map(|task| task.first_key.clone())
                    .ok_or_else(|| Fault::violated("a limited read finds a task"))?;
                let whole = KeyRange::new(begin, unfinished).map_err(Fault::genuine)?;
                transaction.clear(&whole)?;
                Ok(Revival::Revived)
            }
        }
    }

    fn scan_available(&self, transaction: &impl Transaction) -> Vec<Operation<Rows>> {
        self.limits
            .highest_priority
            .upwards()
            .map(|priority| transaction.scan(&self.available(priority).range(), 1))
            .collect()
    }

    pub async fn waiting(&self, transaction: &impl Transaction) -> Result<Stock, Fault> {
        self.access.claim(transaction)?;
        let mut stock = Stock::Empty;
        let mut scans = self.scan_available(transaction).into_iter();
        while let (Stock::Empty, Some(scan)) = (stock, scans.next()) {
            stock = Stock::from(scan.await?);
        }
        Ok(stock)
    }

    pub async fn stock(&self, transaction: &impl Transaction) -> Result<Stock, Fault> {
        match self.waiting(transaction).await? {
            Stock::Filled => Ok(Stock::Filled),
            Stock::Empty => {
                let running = transaction.scan(&self.timeouts().range(), 1).await?;
                Ok(Stock::from(running))
            }
        }
    }

    pub async fn task_count(&self, transaction: &impl Transaction) -> Result<i64, Fault> {
        self.access.claim(transaction)?;
        let stored = transaction.get(&self.count_key()).await?;
        stored.map_or(Ok(0), |stored| {
            <[u8; 8]>::try_from(stored.as_ref())
                .map(i64::from_le_bytes)
                .map_err(|_| Fault::violated("a task count has eight bytes"))
        })
    }
}

#[derive(Clone, Copy)]
enum Extent {
    Everything,
    WholeTasks,
}

struct Expired {
    key: Bytes,
    first_key: Bytes,
    parameters: Vec<Row>,
}

fn expired_tasks(timeouts: &Subspace, rows: Vec<Row>) -> Result<Vec<Expired>, Fault> {
    rows.into_iter()
        .try_fold(Vec::new(), |mut tasks: Vec<Expired>, row| {
            let unpacked = timeouts.unpack(&row.key)?;
            let key = unpacked.element(1)?.text()?.clone();
            let parameter = Row {
                key: unpacked.element(2)?.text()?.clone(),
                value: row.value,
            };
            match tasks.last_mut().filter(|task| task.key == key) {
                Some(task) => task.parameters.push(parameter),
                None => tasks.push(Expired {
                    key,
                    first_key: row.key,
                    parameters: vec![parameter],
                }),
            }
            Ok(tasks)
        })
}

async fn random_key(
    transaction: impl Transaction,
    space: Subspace,
    drawn: Bytes,
) -> Result<Option<Bytes>, Fault> {
    let first = last_before(&transaction, &space, drawn).await?;
    match first {
        Some(key) => Ok(Some(key)),
        None => last_before(&transaction, &space, Bytes::from_static(LAST_ID)).await,
    }
}

fn last_before(
    transaction: &impl Transaction,
    space: &Subspace,
    id: Bytes,
) -> Operation<Option<Bytes>> {
    let [begin, end] = [space.key().clone(), space.pack(id)].map(KeySelector::first_at_or_after);
    let found = transaction.select(&Selection {
        begin,
        end,
        rows: Some(1),
        bytes: None,
        least_rows: 1,
        isolation: Isolation::Snapshot,
        direction: Direction::Reverse,
    });
    async move {
        let rows = Vec::from(found.await?);
        Ok(rows.into_iter().next().map(|row| row.key))
    }
    .boxed_local()
}

pub fn store(
    transaction: &impl Transaction,
    space: &Subspace,
    parameters: Vec<Row>,
) -> Result<(), Fault> {
    parameters
        .into_iter()
        .try_for_each(|row| transaction.set(&space.pack(row.key), &row.value))
}

pub async fn validation_value(
    host: &impl Host,
    transaction: &impl Transaction,
    task: &impl Task,
    key: &Bytes,
    complaint: &'static std::ffi::CStr,
) -> Result<Bytes, Fault> {
    transaction.get(key).await?.ok_or_else(|| {
        host.report(
            unsigned(Severity::Error, complaint)
                .detail(c"Task", task.demand(KIND))
                .detail(c"ValidationKey", key),
        );
        Fault::genuine(ErrorCode::INVALID_OPTION_VALUE)
    })
}

fn about(kind: &'static std::ffi::CStr, task: &impl Task) -> Event {
    unsigned(Severity::Info, kind).detail(c"Task", task.demand(KIND))
}

fn invalid(task: &impl Task) -> Event {
    about(c"TaskBucketTaskVerifyInvalidTask", task)
}
