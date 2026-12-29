use std::cell::Cell;

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};

use crate::{
    database::{Database, Dialect, Privilege, Row, Transaction, persevere},
    slot::Slot,
    trace::unsigned,
    uid::Uid,
    wire::Writer,
};

const PRIVILEGES: [Privilege; 2] = [Privilege::SystemKeys, Privilege::LockAware];
const TRIGGER: &[u8] = b"\xff\x02/restoreRequestTrigger";
const LEADER: &[u8] = b"\xff\x02/restoreLeader";
const WORKERS: &[u8] = b"\xff\x02/restoreWorkers/";
const ENLISTING_SECONDS: f64 = 5.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Leader,
    Follower,
}

enum Enlistment {
    Enough(Vec<Row>),
    TooFew,
}

pub struct Candidate<H: Host, D: Database> {
    pub host: H,
    pub database: D,
    pub id: Uid,
    pub interface: Bytes,
    pub row_limit: usize,
    pub explain: fn(Fault) -> String,
}

fn refresh(transaction: &impl Transaction) -> Result<(), Fault> {
    transaction.reset()?;
    PRIVILEGES
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))
}

impl<H: Host, D: Database> Candidate<H, D> {
    fn registration(&self) -> Bytes {
        self.id.write(Writer::starting_with(WORKERS)).finish()
    }

    pub async fn wait_for_orders(self) -> Result<(), Fault> {
        let transaction = self.database.begin(Dialect::ReadsItsWrites);
        let report = |kind| self.host.report(Event::info(kind));
        report(c"FastRestoreWaitOnRestoreRequest");
        let changed = Slot::default();
        let mut order = None;
        while order.is_none() {
            order = persevere(&transaction, &[], async |transaction| {
                refresh(transaction)?;
                let order = transaction.get(TRIGGER).await?;
                if order.is_none() {
                    let changed = changed.fill(transaction.watch(TRIGGER));
                    transaction.commit().await?;
                    report(c"FastRestoreWaitOnRestoreRequestTriggerKey");
                    changed.await?;
                    report(c"FastRestoreDetectRestoreRequestTriggerKeyChanged");
                }
                Ok(order)
            })
            .await?;
        }
        let event = Event::info(c"FastRestoreRestoreRequestTriggerKey");
        self.host.report(
            order
                .iter()
                .fold(event, |event, order| event.detail(c"TriggerKey", order)),
        );
        Ok(())
    }

    pub async fn stand(
        self,
        delay_seconds: f64,
        recognize: impl Fn(&Bytes) -> Result<Uid, Fault>,
    ) -> Result<Standing, Fault> {
        self.database.discard_unbound(Dialect::ReadsItsWrites);
        self.host
            .pause(delay_seconds, Priority::DEFAULT_DELAY)
            .await?;
        let event = |stage: &str| {
            Event::info(c"FastRestoreWorker").detail(c"MonitorLeader", stage.to_string())
        };
        self.host.report(event("StartLeaderElection"));
        let round = Cell::new(0_i64);
        let transaction = self.database.begin_untraced(Dialect::ReadsItsWrites);
        let leader = persevere(&transaction, &[], async |transaction| {
            round.set(round.get() + 1);
            let elected = self.vote(transaction, round.get(), &recognize).await;
            if let Err(fault) = elected {
                self.host.report(
                    unsigned(Severity::Info, c"FastRestoreLeaderElection")
                        .detail(c"ErrorCode", i64::from(fault.code.0))
                        .detail(c"Error", (self.explain)(fault)),
                );
            }
            elected
        })
        .await?;
        let standing = match leader == self.id {
            true => Standing::Leader,
            false => Standing::Follower,
        };
        self.host.report(
            event("FinishLeaderElection")
                .detail(c"Leader", leader)
                .detail(c"IamLeader", i64::from(standing == Standing::Leader)),
        );
        Ok(standing)
    }

    async fn vote(
        &self,
        transaction: &impl Transaction,
        round: i64,
        recognize: impl Fn(&Bytes) -> Result<Uid, Fault>,
    ) -> Result<Uid, Fault> {
        refresh(transaction)?;
        let elected = transaction.get(LEADER).await?;
        self.host.report(
            unsigned(Severity::Info, c"FastRestoreLeaderElection")
                .detail(c"Round", round)
                .detail(c"LeaderExisted", i64::from(elected.is_some())),
        );
        let leader = elected.as_ref().map(recognize).transpose()?;
        match leader {
            None => transaction.set(LEADER, &self.interface)?,
            Some(leader) if leader != self.id => {
                transaction.set(&self.registration(), &self.interface)?;
            }
            Some(_) => {}
        }
        transaction.commit().await?;
        Ok(leader.unwrap_or(self.id))
    }

    pub async fn gather(
        self,
        minimum: usize,
        enlist: impl Fn(&Bytes) -> Result<(), Fault>,
    ) -> Result<(), Fault> {
        let transaction = self.database.begin(Dialect::Native);
        let mut enlistment = Enlistment::TooFew;
        while let Enlistment::TooFew = enlistment {
            enlistment = persevere(&transaction, &[], async |transaction| {
                self.count(transaction, minimum).await
            })
            .await?;
        }
        let workers = match enlistment {
            Enlistment::Enough(workers) => workers,
            Enlistment::TooFew => Vec::new(),
        };
        workers
            .iter()
            .try_for_each(|worker| enlist(&worker.value))?;
        self.host.report(
            unsigned(Severity::Info, c"FastRestoreWorker")
                .detail(c"CollectWorkerInterfaceNumWorkers", workers.len()),
        );
        Ok(())
    }

    async fn count(
        &self,
        transaction: &impl Transaction,
        minimum: usize,
    ) -> Result<Enlistment, Fault> {
        refresh(transaction)?;
        let everyone = KeyRange::starting_with(Bytes::from_static(WORKERS));
        let workers = transaction.scan(&everyone, self.row_limit).await?;
        let workers = workers.complete()?;
        match workers.len() >= minimum {
            true => Ok(Enlistment::Enough(workers)),
            false => {
                self.host.report(
                    unsigned(Severity::Info, c"FastRestoreWorker")
                        .repeated(Repetition::OncePerTenSeconds)
                        .detail(c"NotEnoughWorkers", workers.len())
                        .detail(c"MinWorkers", minimum),
                );
                self.host
                    .pause(ENLISTING_SECONDS, Priority::DEFAULT_DELAY)
                    .await?;
                Ok(Enlistment::TooFew)
            }
        }
    }

    pub async fn retire(self) -> Result<(), Fault> {
        persevere(
            &self.database.begin(Dialect::ReadsItsWrites),
            &PRIVILEGES,
            async |transaction| {
                transaction.clear(&KeyRange::single(self.registration()))?;
                transaction.commit().await
            },
        )
        .await?;
        self.host.report(
            unsigned(Severity::Info, c"FastRestoreWorker")
                .detail(c"HandleTerminateWorkerReq", self.id),
        );
        Ok(())
    }
}
