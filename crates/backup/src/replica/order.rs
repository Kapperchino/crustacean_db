use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use crate::{
    actor::Actor,
    database::{Transaction, transact},
    file::{
        depot::{ACCESS, Completion, HELD_BACK, Shop, Trade},
        schema::{Parameter, Setting},
    },
    replica::{
        mirror::Mirror,
        records::{ADDED, DESTINATION, FOLDER, LOG, REMOVED, ReplicaRecords, version_value},
    },
    task_bucket::{
        milestone::Milestone,
        retired::UNSUPPORTED,
        task::{self, Description, KIND, Priority, Task, VALID_KEY, VERSION, bind},
        workshop::TransactionOf,
    },
    trace::{Printable, unsigned},
};

pub const WRITTEN: Parameter<i64> = Parameter::named("bytesWritten");
const INHERITED: [&str; 5] = [FOLDER, LOG, DESTINATION, ADDED, REMOVED];

pub struct Order {
    pub trade: Trade,
    pub priority: Priority,
    pub completion: Completion,
    pub after: Option<Milestone>,
    pub validation_key: Bytes,
    pub settings: Vec<Setting>,
}

impl Order {
    pub fn within(parent: &impl Task, trade: Trade, completion: Completion) -> Self {
        let settings = INHERITED.map(|name| Setting {
            name,
            value: parent.demand(name.as_bytes()),
        });
        Self {
            trade,
            priority: Priority::LOWEST,
            completion,
            after: None,
            validation_key: parent.demand(VALID_KEY),
            settings: settings.into(),
        }
    }

    pub fn urgent(self) -> Self {
        Self {
            priority: Priority(1),
            ..self
        }
    }

    pub fn after(self, milestone: Milestone) -> Self {
        Self {
            after: Some(milestone),
            ..self
        }
    }

    pub fn with(mut self, name: &'static str, value: impl Into<Bytes>) -> Self {
        self.settings.push(Setting {
            name,
            value: value.into(),
        });
        self
    }

    pub fn at(self, name: &'static str, version: Version) -> Self {
        self.with(name, version_value(version).to_vec())
    }

    pub fn send<M: Mirror>(self, shop: &Shop<M>, transaction: &TransactionOf<M>) -> Actor<Bytes> {
        Actor::launch(self.deliver(shop.clone(), transaction.clone()))
    }

    async fn deliver<M: Mirror>(
        self,
        shop: Shop<M>,
        transaction: TransactionOf<M>,
    ) -> Result<Bytes, Fault> {
        let done = shop.completion_key(&transaction, self.completion).await?;
        let task = shop.depot.blank_task();
        Description {
            kind: self.trade.name.as_bytes(),
            version: self.trade.version,
            done: &done,
            priority: self
                .priority
                .limited(Priority(shop.depot.knobs().highest_priority)),
        }
        .describe(&task);
        self.settings
            .iter()
            .for_each(|setting| task.set(setting.name.as_bytes(), &setting.value));
        bind(&task, &self.validation_key, &task.demand(FOLDER.as_bytes()));
        match self.after {
            None => shop.bucket.add(&shop.depot, &transaction, &task),
            Some(milestone) => {
                milestone
                    .react_by_adding(shop.depot.clone(), transaction, task)
                    .await?;
                Ok(Bytes::from_static(HELD_BACK))
            }
        }
    }
}

pub fn signal(milestone: &Milestone) -> Completion {
    Completion::Signalling(milestone.key().clone())
}

pub fn unsignalled() -> Completion {
    Completion::Signalling(Bytes::new())
}

pub async fn check_version<M: Mirror>(
    shop: &Shop<M>,
    database: &M::Database,
    task: &M::Task,
    trade: Trade,
) -> Result<(), Fault> {
    let version = task::version(shop.host(), task.find(VERSION).as_ref())?;
    match version > trade.version {
        false => Ok(()),
        true => {
            shop.host().report(
                unsigned(Severity::Error, c"BA_BackupRangeTaskFuncExecute")
                    .detail(c"TaskVersion", i64::from(version))
                    .detail(c"Name", trade.name)
                    .detail(c"Version", i64::from(trade.version)),
            );
            let message = format!(
                "ERROR: {} task version `{version}' is greater than supported version `{}'",
                Printable(&task.demand(KIND)),
                trade.version,
            );
            note_error(shop, database, task, &message).await?;
            Err(UNSUPPORTED)
        }
    }
}

pub async fn note_error<M: Mirror>(
    shop: &Shop<M>,
    database: &M::Database,
    task: &M::Task,
    message: &str,
) -> Result<(), Fault> {
    let key = ReplicaRecords::of_task(task).error();
    transact(database, async |transaction| {
        ACCESS
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        let now = shop.host().now();
        let is_due = now - shop.depot.last_error().get() > shop.depot.knobs().error_seconds;
        if is_due {
            shop.host().report(
                unsigned(Severity::Info, c"BA_LogError")
                    .detail(c"Key", &key)
                    .detail(c"Message", message.to_string()),
            );
            shop.depot.last_error().set(now);
        }
        transaction.set(&key, message.as_bytes())
    })
    .await
}

pub fn count_written(task: &impl Task, bytes: i64) -> Result<(), Fault> {
    let written = WRITTEN.find(task)?.unwrap_or(0);
    WRITTEN.set(task, &(written + bytes));
    Ok(())
}
