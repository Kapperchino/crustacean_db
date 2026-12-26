use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{event::Severity, fault::Fault};

use crate::{
    actor::Actor,
    config::Ranges,
    database::{Attempt, Database, Dialect, Transaction, persevere},
    file::{
        depot::{ACCESS, Completion, Shop, Trade},
        logs::{LATEST_VERSIONS, start_logging},
        schema::Setting,
        shared_stream::SharedStream,
        status::BackupState,
    },
    replica::{
        closing::order_range_conclusion,
        copy_range::order_range,
        log_rounds::{FIRST_TRADE, Round, order_round},
        mirror::Mirror,
        order::{Order, check_version, unsignalled},
        records::{
            ADDED, APPLIED_BEGIN, APPLIED_END, BEGIN_VERSION, DESTINATION, FOLDER, LOG, RANGES,
            REMOVED, ReplicaRecords, START_VERSION, STATUS, TAG, agent_space, set_status,
            version_at, version_of, version_value,
        },
        restorable::order_restorable,
    },
    task_bucket::{
        milestone::Milestone,
        task::{Priority, Task},
        workshop::TransactionOf,
    },
    trace::{blame, unsigned},
};

pub const TRADE: Trade = Trade {
    name: "dr_start_full_backup",
    version: 1,
};
const IN_SYNC: &str = "databases_in_sync";
const METADATA_VERSION: &[u8] = b"\xff/metadataVersion";
const METADATA_STAMP: [u8; 14] = [0; 14];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Preparation {
    None,
    Verify,
    Clear,
}

pub struct Start {
    pub records: ReplicaRecords,
    pub folder: Bytes,
    pub added: Bytes,
    pub removed: Bytes,
    pub ranges: Bytes,
    pub tag: Bytes,
    pub preparation: Preparation,
}

impl Start {
    pub fn order(self) -> Order {
        let in_sync = match self.preparation {
            Preparation::None => "t",
            Preparation::Verify | Preparation::Clear => "f",
        };
        let validation_key = self.records.setting(FOLDER);
        let settings = [
            (FOLDER, self.folder),
            (LOG, self.records.log),
            (ADDED, self.added),
            (REMOVED, self.removed),
            (RANGES, self.ranges),
            (TAG, self.tag),
            (IN_SYNC, in_sync.into()),
        ];
        Order {
            trade: TRADE,
            priority: Priority::LOWEST,
            completion: unsignalled(),
            after: None,
            validation_key,
            settings: settings.map(|(name, value)| Setting { name, value }).into(),
        }
    }
}

struct Starting<M: Mirror> {
    shop: Shop<M>,
    database: M::Database,
    task: M::Task,
    records: ReplicaRecords,
    ranges: Ranges,
}

pub async fn execute<M: Mirror>(
    shop: Shop<M>,
    database: M::Database,
    task: M::Task,
) -> Result<(), Fault> {
    check_version(&shop, &database, &task, TRADE).await?;
    Starting {
        records: ReplicaRecords::of_task(&task),
        ranges: Ranges::from_list(&task.demand(RANGES.as_bytes()))?,
        shop,
        database,
        task,
    }
    .run()
    .await
}

struct Subscription {
    destination: Bytes,
    begin: Bytes,
}

struct Beginning<T> {
    begin: Bytes,
    _agreed_in: Option<T>,
}

impl<M: Mirror> Starting<M> {
    async fn run(self) -> Result<(), Fault> {
        let subscribing = self.begin_at_source();
        let Subscription { destination, begin } =
            persevere(&subscribing, &ACCESS, async |transaction| {
                self.subscribe(transaction).await
            })
            .await?;
        let beginning = self.agree_on_begin(begin).await?;
        self.task.set(BEGIN_VERSION.as_bytes(), &beginning.begin);
        let logging = self.begin_at_source();
        let turn = persevere(&logging, &ACCESS, async |transaction| {
            self.start_logging(transaction, &destination).await
        })
        .await?;
        match turn {
            Turn::Replaced => Ok(()),
            Turn::Current => {
                let announcing = self.begin_at_source();
                persevere(&announcing, &ACCESS, async |transaction| {
                    transaction.stamp(METADATA_VERSION, &METADATA_STAMP)?;
                    transaction.commit().await
                })
                .await
            }
        }
    }

    fn begin_at_source(&self) -> TransactionOf<M> {
        self.shop.depot.source().begin(Dialect::ReadsItsWrites)
    }

    async fn subscribe(&self, transaction: &TransactionOf<M>) -> Result<Subscription, Fault> {
        let destination = self.choose_destination(transaction).await?;
        let begin = Bytes::copy_from_slice(&version_value(transaction.read_version().await?));
        let latest = [LATEST_VERSIONS, &destination, &self.records.log].concat();
        if transaction.get(&latest).await?.is_none() {
            transaction.set(&latest, &begin)?;
        }
        self.task.set(DESTINATION.as_bytes(), &destination);
        transaction.commit().await?;
        Ok(Subscription { destination, begin })
    }

    async fn choose_destination(&self, transaction: &TransactionOf<M>) -> Result<Bytes, Fault> {
        let standard = self.shop.depot.standard_ranges();
        match SharedStream::of(&self.ranges.0, &standard) {
            None => Ok(self.records.log.clone()),
            Some(stream) => {
                let rows = self.shop.depot.knobs().row_limit as usize;
                match stream.find(transaction, rows).await? {
                    Some(destination) => Ok(destination),
                    None => {
                        let destination = self.shop.depot.unique_id().bytes();
                        transaction.set(&stream.key(), &destination)?;
                        Ok(destination)
                    }
                }
            }
        }
    }

    async fn agree_on_begin(&self, mut begin: Bytes) -> Result<Beginning<TransactionOf<M>>, Fault> {
        let mut held = None;
        let mut agreement = Agreement::Pending;
        while agreement == Agreement::Pending {
            let transaction = held.insert(self.database.begin(Dialect::ReadsItsWrites));
            agreement = match Attempt::on(transaction)
                .settle(self.record_begin(transaction, &mut begin))
                .await
            {
                Ok(()) => Agreement::Reached,
                Err(fault) => {
                    blame(
                        self.shop.host(),
                        unsigned(Severity::Info, c"SetDestUidOrBeginVersionError"),
                        fault,
                    );
                    transaction.recover(fault).await?;
                    Agreement::Pending
                }
            };
        }
        Ok(Beginning {
            begin,
            _agreed_in: held,
        })
    }

    async fn record_begin(
        &self,
        transaction: &TransactionOf<M>,
        begin: &mut Bytes,
    ) -> Result<(), Fault> {
        ACCESS
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        self.shop.keep_running(transaction, &self.task).await?;
        transaction.set(
            &self.records.setting(DESTINATION),
            &self.task.demand(DESTINATION.as_bytes()),
        )?;
        let started = self.records.setting(START_VERSION);
        match transaction.get(&started).await? {
            Some(earlier) => *begin = earlier,
            None => transaction.set(&started, begin)?,
        }
        self.task.set(BEGIN_VERSION.as_bytes(), begin);
        transaction.commit().await
    }

    async fn start_logging(
        &self,
        transaction: &TransactionOf<M>,
        destination: &Bytes,
    ) -> Result<Turn, Fault> {
        let folder = self.records.source_state(FOLDER);
        let latest = version_at(transaction, &folder).await?;
        let own = version_of(&self.task, FOLDER)?;
        match latest.is_some_and(|latest| latest >= own) {
            true => Ok(Turn::Replaced),
            false => {
                let tag = agent_space("source_tagname").pack(self.task.demand(TAG.as_bytes()));
                transaction.set(&tag, &self.records.log)?;
                transaction.set(&folder, &self.task.demand(FOLDER.as_bytes()))?;
                set_status(
                    transaction,
                    &self.records.source_state(STATUS),
                    BackupState::Running,
                )?;
                self.ranges
                    .0
                    .iter()
                    .try_for_each(|range| start_logging(transaction, range, destination))?;
                transaction.commit().await?;
                Ok(Turn::Current)
            }
        }
    }
}

enum Turn {
    Current,
    Replaced,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Agreement {
    Pending,
    Reached,
}

pub async fn finish<M: Mirror>(
    shop: Shop<M>,
    transaction: TransactionOf<M>,
    task: M::Task,
) -> Result<(), Fault> {
    let records = ReplicaRecords::of_task(&task);
    let begin = version_of(&task, BEGIN_VERSION)?;
    let ranges = Ranges::from_list(&task.demand(RANGES.as_bytes()))?;
    [APPLIED_BEGIN, APPLIED_END]
        .iter()
        .try_for_each(|prefix| transaction.set(&records.under(prefix), &version_value(begin)))?;
    set_status(&transaction, &records.state(STATUS), BackupState::Running)?;
    let copied = shop.create_milestone(&transaction)?;
    let complete = shop.create_milestone(&transaction)?;
    match task.demand(IN_SYNC.as_bytes()) == "t" {
        true => skip_ranges(&shop, &transaction, copied.clone()),
        false => copy_ranges(&shop, &transaction, &task, &ranges, &copied).await?,
    }
    order_range_conclusion(&task, unsignalled())
        .after(copied)
        .send(&shop, &transaction)
        .await?;
    let round = Round {
        previous: Version(0),
        begin,
    };
    order_round(
        &task,
        FIRST_TRADE,
        round,
        Completion::Joining(complete.clone()),
    )
    .send(&shop, &transaction)
    .await?;
    order_restorable(&task, unsignalled())
        .after(complete)
        .send(&shop, &transaction)
        .await?;
    shop.finish(&transaction, &task)
}

fn skip_ranges<M: Mirror>(shop: &Shop<M>, transaction: &TransactionOf<M>, copied: Milestone) {
    let (shop, transaction) = (shop.clone(), transaction.clone());
    drop(Actor::launch(async move {
        shop.reach(copied, &transaction).await
    }));
}

async fn copy_ranges<M: Mirror>(
    shop: &Shop<M>,
    transaction: &TransactionOf<M>,
    task: &M::Task,
    ranges: &Ranges,
    copied: &Milestone,
) -> Result<(), Fault> {
    for range in &ranges.0 {
        let ends = [range.begin(), range.end()].map(Bytes::clone);
        order_range(task, ends, Completion::Joining(copied.clone()))
            .send(shop, transaction)
            .await?;
    }
    Ok(())
}
