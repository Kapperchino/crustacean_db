use bytes::Bytes;
use crustacean_runtime::{fault::Fault, host::Operation, promise::Promised};
use futures::FutureExt;

use crate::{
    actor::Actor,
    task_bucket::{
        bucket::Bucket,
        milestone::Milestones,
        task::{ADDED_KIND, BLOCK, FUTURE, KIND, Task},
        workshop::{TransactionOf, Workshop},
    },
};

pub const UNBLOCK: &[u8] = b"UnblockFuture";
pub const ADD_TASK: &[u8] = b"AddTask";
pub const IDLE: &[u8] = b"idle";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Chore {
    Unblock,
    AddTask,
    Idle,
}

pub struct Premises<W> {
    pub workshop: W,
    pub bucket: Bucket,
    pub milestones: Milestones,
}

impl Chore {
    pub fn named(kind: &Bytes) -> Option<Self> {
        match kind.as_ref() {
            UNBLOCK => Some(Self::Unblock),
            ADD_TASK => Some(Self::AddTask),
            IDLE => Some(Self::Idle),
            _ => None,
        }
    }

    pub fn finish<W: Workshop>(
        self,
        premises: &Premises<W>,
        transaction: &TransactionOf<W>,
        task: &W::Task,
    ) -> Operation<()> {
        match self {
            Self::Unblock => {
                let milestone = premises.milestones.find(task.demand(FUTURE));
                let (workshop, transaction) = (premises.workshop.clone(), transaction.clone());
                Actor::launch(milestone.unblock(workshop, transaction, task.demand(BLOCK)))
                    .boxed_local()
            }
            Self::AddTask => {
                task.set(KIND, &task.demand(ADDED_KIND));
                let added = premises.bucket.add(&premises.workshop, transaction, task);
                settled(added.map(|_| ()))
            }
            Self::Idle => settled(premises.bucket.finish(transaction, task)),
        }
    }
}

fn settled(outcome: Result<(), Fault>) -> Operation<()> {
    Promised::settled(outcome).boxed_local()
}
