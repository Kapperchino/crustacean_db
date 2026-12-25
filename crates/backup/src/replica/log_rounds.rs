use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};
use futures::future::try_join_all;

use crate::{
    actor::Actor,
    database::Transaction,
    file::depot::{Completion, Shop, Trade},
    replica::{
        copy_logs::{self, LogSpan, order_logs},
        erase_logs::order_erasure,
        mirror::{Mirror, avoid_spinning, read_source_version},
        order::{Order, check_version, signal},
        records::{
            APPLIED_BEGIN, APPLIED_END, BEGIN_VERSION, COPY_STOPS_AT, LOGS_BEGIN, PREVIOUS_VERSION,
            ReplicaRecords, STOPPED_AT, STOPS_WHEN_DONE, version_in, version_of, version_value,
        },
    },
    task_bucket::{milestone::Milestone, task::Task, workshop::TransactionOf},
    trace::{Printable, unsigned},
};

pub const FIRST_TRADE: Trade = Trade {
    name: "dr_copy_logs",
    version: 1,
};
pub const LATER_TRADE: Trade = Trade {
    name: "dr_copy_diff_logs",
    version: 1,
};
const FIRST_APPLIED: Version = Version(100);
const NEVER: Version = Version(-1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Round {
    pub previous: Version,
    pub begin: Version,
}

pub fn order_round(
    parent: &impl Task,
    trade: Trade,
    round: Round,
    completion: Completion,
) -> Order {
    Order::within(parent, trade, completion)
        .urgent()
        .at(BEGIN_VERSION, round.begin)
        .at(PREVIOUS_VERSION, round.previous)
}

struct Rounds<M: Mirror> {
    shop: Shop<M>,
    transaction: TransactionOf<M>,
    task: M::Task,
    trade: Trade,
    records: ReplicaRecords,
    round: Round,
}

impl<M: Mirror> Rounds<M> {
    async fn open(
        shop: Shop<M>,
        transaction: TransactionOf<M>,
        task: M::Task,
        trade: Trade,
    ) -> Result<Self, Fault> {
        let records = ReplicaRecords::of_task(&task);
        let database = shop.depot.database_of(&transaction);
        check_version(&shop, &database, &task, trade).await?;
        let round = Round {
            begin: version_of(&task, BEGIN_VERSION)?,
            previous: version_of(&task, PREVIOUS_VERSION)?,
        };
        Ok(Self {
            shop,
            transaction,
            task,
            trade,
            records,
            round,
        })
    }

    async fn repeat(&self, done: &Milestone) -> Result<(), Fault> {
        avoid_spinning(&self.shop).await?;
        order_round(&self.task, self.trade, self.round, signal(done))
            .send(&self.shop, &self.transaction)
            .await?;
        self.shop.finish(&self.transaction, &self.task)
    }

    async fn carry_on(&self, end: Version, done: &Milestone) -> Result<(), Fault> {
        let Round { previous, begin } = self.round;
        let copied = self.shop.create_milestone(&self.transaction)?;
        let next = Round {
            previous: begin,
            begin: end,
        };
        let joining = || Completion::Joining(copied.clone());
        let following = order_round(&self.task, self.trade, next, signal(done))
            .after(copied.clone())
            .send(&self.shop, &self.transaction);
        let copies = self.spans(end).into_iter().map(|span| {
            order_logs(&self.task, copy_logs::TRADE, span, joining())
                .send(&self.shop, &self.transaction)
        });
        let mut orders: Vec<Actor<Bytes>> = std::iter::once(following).chain(copies).collect();
        orders.extend((previous > Version(0)).then(|| {
            order_erasure(&self.task, begin, joining()).send(&self.shop, &self.transaction)
        }));
        self.shop.finish(&self.transaction, &self.task)?;
        try_join_all(orders).await.map(|_| ())
    }

    fn spans(&self, end: Version) -> Vec<LogSpan> {
        let knobs = self.shop.depot.knobs();
        let begin = self.round.begin;
        let unit = knobs.block_versions;
        let blocks = ((end.0 - begin.0) / knobs.copy_tasks / unit).max(1);
        (begin.0 / unit..(end.0 + unit - 1) / unit)
            .step_by(blocks as usize)
            .map(|block| LogSpan {
                begin: begin.max(Version(block * unit)),
                end: end.min(Version((block + blocks) * unit)),
            })
            .collect()
    }

    fn is_notable(&self, end: Version) -> bool {
        let limit = self.shop.depot.knobs().delay_versions;
        end.0 - self.round.begin.0 > self.shop.host().between(0..limit)
    }

    async fn first(&self) -> Result<(), Fault> {
        let begin = self.round.begin;
        let stop = self.transaction.get(&self.records.state(COPY_STOPS_AT));
        let applied = self.transaction.get(&self.records.under(APPLIED_BEGIN));
        let end = read_source_version(&self.shop)?.await?;
        let done = self.shop.done(&self.task);
        match end <= begin {
            true => self.repeat(&done).await,
            false => {
                let applied = applied.await?;
                let applied = applied.as_deref().map_or(Ok(FIRST_APPLIED), version_in)?;
                let delay = self.shop.depot.knobs().delay_versions;
                let applying = applied.max(Version(begin.0 - delay));
                self.apply_until(applying)?;
                let stop = stop.await?;
                let stop = stop.as_deref().map_or(Ok(NEVER), version_in)?;
                if self.is_notable(end) {
                    self.shop.host().report(
                        unsigned(Severity::Info, c"DBA_CopyLogs")
                            .detail(c"BeginVersion", begin.0)
                            .detail(c"ApplyVersion", applying.0)
                            .detail(c"EndVersion", end.0)
                            .detail(c"StopVersionData", stop.0)
                            .detail(c"LogUID", Printable(&self.records.log).to_string()),
                    );
                }
                match (stop == NEVER || stop >= applying, applied < applying) {
                    (true, _) => self.carry_on(end, &done).await,
                    (false, true) => self.repeat(&done).await,
                    (false, false) => {
                        self.shop
                            .settle_with(done, &self.transaction, &self.task)
                            .await?;
                        self.transaction
                            .set(&self.records.state(STOPPED_AT), &version_value(begin))
                    }
                }
            }
        }
    }

    fn apply_until(&self, applying: Version) -> Result<(), Fault> {
        let copied = self.records.copied_ranges();
        let settled = KeyRange::new(copied.pack(0), copied.pack(applying.0 + 1));
        let settled = settled.map_err(Fault::genuine)?;
        self.transaction.guard_reads(&settled)?;
        self.transaction.guard_writes(&settled)?;
        self.transaction
            .set(&self.records.under(APPLIED_END), &version_value(applying))
    }

    async fn later(&self) -> Result<(), Fault> {
        let begin = self.round.begin;
        let stops = self.transaction.get(&self.records.setting(STOPS_WHEN_DONE));
        let end = read_source_version(&self.shop)?.await?;
        let done = self.shop.done(&self.task);
        match end <= begin {
            true => self.repeat(&done).await,
            false => {
                self.transaction
                    .set(&self.records.under(APPLIED_END), &version_value(begin))?;
                let stops = stops.await?;
                if self.is_notable(end) {
                    self.shop.host().report(
                        unsigned(Severity::Info, c"DBA_CopyDiffLogs")
                            .detail(c"BeginVersion", begin.0)
                            .detail(c"EndVersion", end.0)
                            .detail(c"LogUID", Printable(&self.records.log).to_string()),
                    );
                }
                self.transaction
                    .set(&self.records.state(LOGS_BEGIN), &version_value(begin))?;
                match stops {
                    None => self.carry_on(end, &done).await,
                    Some(_) => {
                        self.shop
                            .settle_with(done, &self.transaction, &self.task)
                            .await
                    }
                }
            }
        }
    }
}

pub async fn finish_first<M: Mirror>(
    shop: Shop<M>,
    transaction: TransactionOf<M>,
    task: M::Task,
) -> Result<(), Fault> {
    let rounds = Rounds::open(shop, transaction, task, FIRST_TRADE).await?;
    rounds.first().await
}

pub async fn finish_later<M: Mirror>(
    shop: Shop<M>,
    transaction: TransactionOf<M>,
    task: M::Task,
) -> Result<(), Fault> {
    let rounds = Rounds::open(shop, transaction, task, LATER_TRADE).await?;
    rounds.later().await
}
