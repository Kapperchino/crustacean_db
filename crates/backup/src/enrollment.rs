use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_runtime::{event::Event, fault::Fault, host::Host};

use crate::{
    assignment::Assignment,
    config::{Config, Enrollment, Enrollments, packed_number},
    database::{Attempt, Database, Dialect, Privilege, Transaction},
    services::Cluster,
    slot::{Occupied, Slot},
    uid::Uid,
};

#[derive(Clone, Copy)]
enum Membership {
    Unwritten,
    Written,
}

enum Round {
    Enrolled,
    Aborted,
    Repeat,
}

enum Next {
    Finish,
    Watch(Occupied<()>),
}

pub struct Enrolling<C: Cluster> {
    pub cluster: C,
    pub assignment: Assignment,
    pub job: Uid,
}

impl<C: Cluster> Enrolling<C> {
    pub async fn run(self) -> Result<(), Fault> {
        let transaction = self.cluster.database().begin(Dialect::ReadsItsWrites);
        let changed = Slot::default();
        let mut membership = Membership::Unwritten;
        let mut round = Round::Repeat;
        while let Round::Repeat = round {
            round = match Attempt::on(&transaction)
                .settle(self.attempt(&transaction, &changed, &mut membership))
                .await
            {
                Ok(round) => round,
                Err(fault) => {
                    transaction.recover(fault).await?;
                    Round::Repeat
                }
            };
        }
        self.cluster.host().report(match round {
            Round::Aborted => {
                Event::info(c"BackupWorkerDetectAbortedJob").detail(c"BackupID", self.job)
            }
            Round::Enrolled | Round::Repeat => Event::info(c"BackupWorkerSetReady")
                .detail(c"BackupID", self.job)
                .detail(c"TagId", i64::from(self.assignment.tag.id)),
        });
        Ok(())
    }

    async fn attempt(
        &self,
        transaction: &impl Transaction,
        changed: &Slot<()>,
        membership: &mut Membership,
    ) -> Result<Round, Fault> {
        [
            Privilege::SystemKeys,
            Privilege::LockAware,
            Privilege::FirstInLine,
        ]
        .into_iter()
        .try_for_each(|privilege| transaction.claim(privilege))?;
        let key = Config::of(self.job).started_workers();
        let stored = transaction.property(&key).await?;
        let stored = stored.as_ref().map(Enrollments::try_from).transpose()?;
        match (
            self.known_workers(stored, *membership),
            self.assignment.tag.id,
        ) {
            (None, _) => Ok(Round::Aborted),
            (Some(workers), 0) => self.lead(transaction, changed, membership, workers).await,
            (Some(workers), _) => {
                transaction.set(&key, &Bytes::from(&workers))?;
                transaction.commit().await?;
                Ok(Round::Enrolled)
            }
        }
    }

    fn known_workers(
        &self,
        stored: Option<Enrollments>,
        membership: Membership,
    ) -> Option<Enrollments> {
        let own = Enrollment {
            epoch: self.assignment.recruited,
            worker: self.assignment.tag.id,
        };
        match membership {
            Membership::Written => stored,
            Membership::Unwritten => {
                let mut workers = stored.unwrap_or(Enrollments(Vec::new()));
                workers.0.push(own);
                Some(workers)
            }
        }
    }

    async fn lead(
        &self,
        transaction: &impl Transaction,
        changed: &Slot<()>,
        membership: &mut Membership,
        workers: Enrollments,
    ) -> Result<Round, Fault> {
        let key = Config::of(self.job).started_workers();
        let current: Vec<Enrollment> = workers
            .0
            .into_iter()
            .filter(|enrollment| enrollment.epoch == self.assignment.recruited)
            .collect();
        let current = Some(Enrollments(current))
            .filter(|current| !current.0.is_empty())
            .ok_or_else(|| Fault::violated("the first worker finds the workers of its epoch"))?;
        let distinct: BTreeSet<u16> = current
            .0
            .iter()
            .map(|enrollment| enrollment.worker)
            .collect();
        let next = match distinct.len() == self.assignment.total_tags as usize {
            true => {
                transaction.set(&Config::of(self.job).all_started(), &packed_number(1))?;
                Next::Finish
            }
            false => Next::Watch(changed.fill(transaction.watch(&key))),
        };
        match *membership {
            Membership::Unwritten => transaction.set(&key, &Bytes::from(&current))?,
            Membership::Written => {}
        }
        current.0.iter().for_each(|enrollment| {
            self.cluster.host().report(
                Event::info(c"BackupWorkerDebugTag")
                    .detail(c"Epoch", enrollment.epoch.0 as i64)
                    .detail(c"TagID", i64::from(enrollment.worker)),
            );
        });
        transaction.commit().await?;
        *membership = Membership::Written;
        match next {
            Next::Finish => Ok(Round::Enrolled),
            Next::Watch(changed) => {
                changed.await?;
                transaction.reset()?;
                Ok(Round::Repeat)
            }
        }
    }
}
