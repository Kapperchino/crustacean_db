use bytes::Bytes;
use crustacean_core::{key::KeyRange, selector::KeySelector};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, future::try_join_all};

use crate::{
    actor::Actor,
    database::{Isolation, Transaction},
    subspace::Subspace,
    task_bucket::{
        bucket::{Access, LAST_ID, Stock, store, validation_value},
        task::{ADDED_KIND, BLOCK, FUTURE, KIND, Task, bind},
        workshop::{Craft, TransactionOf, Workshop},
    },
};

const UNBLOCK: &[u8] = b"UnblockFuture";
const ADD_TASK: &[u8] = b"AddTask";
const UNNAMED_BLOCK: &[u8] = b"";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Progress {
    Blocked,
    Reached,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Milestones {
    pub space: Subspace,
    pub access: Access,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Milestone {
    access: Access,
    key: Bytes,
    blocks: Subspace,
    callbacks: Subspace,
}

impl Milestones {
    pub fn find(&self, key: Bytes) -> Milestone {
        let space = self.space.within(key.clone());
        Milestone {
            access: self.access.clone(),
            key,
            blocks: space.within(&b"bl"[..]),
            callbacks: space.within(&b"cb"[..]),
        }
    }

    pub fn clear(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        self.access.claim(transaction)?;
        transaction.clear(&self.space.range())
    }

    pub fn create<W: Workshop>(
        &self,
        workshop: &W,
        transaction: &TransactionOf<W>,
    ) -> Result<Milestone, Fault> {
        self.access.claim(transaction)?;
        let milestone = self.find(workshop.unique_id().to_string().into());
        milestone.block(transaction, Bytes::from_static(UNNAMED_BLOCK))?;
        Ok(milestone)
    }

    pub async fn stock(&self, transaction: &impl Transaction) -> Result<Stock, Fault> {
        self.access.claim(transaction)?;
        let last = KeySelector::last_at_or_before(self.space.pack(LAST_ID));
        let found = transaction.resolve(&last, Isolation::Serializable).await?;
        match self.space.contains(&found) {
            true => Ok(Stock::Filled),
            false => Ok(Stock::Empty),
        }
    }
}

impl Milestone {
    pub fn key(&self) -> &Bytes {
        &self.key
    }

    pub fn block(&self, transaction: &impl Transaction, id: Bytes) -> Result<(), Fault> {
        transaction.set(&self.blocks.pack(id), b"")
    }

    fn remove_block(&self, transaction: &impl Transaction, id: Bytes) -> Result<(), Fault> {
        let block = KeyRange::single(self.blocks.pack(id));
        transaction.clear(&block)
    }

    pub async fn progress(&self, transaction: &impl Transaction) -> Result<Progress, Fault> {
        self.access.claim(transaction)?;
        let blocks = transaction.scan(&self.blocks.range(), 1).await?;
        match Stock::from(blocks) {
            Stock::Filled => Ok(Progress::Blocked),
            Stock::Empty => Ok(Progress::Reached),
        }
    }

    pub async fn join<W: Workshop>(
        self,
        workshop: W,
        transaction: TransactionOf<W>,
        others: Vec<Self>,
    ) -> Result<(), Fault> {
        match self.progress(&transaction).await? {
            Progress::Reached => Ok(()),
            Progress::Blocked => {
                self.remove_block(&transaction, Bytes::from_static(UNNAMED_BLOCK))?;
                let mut reactions = Vec::new();
                for other in others {
                    let block = Bytes::from(workshop.unique_id().to_string());
                    self.block(&transaction, block.clone())?;
                    let task = workshop.blank_task();
                    task.set(KIND, UNBLOCK);
                    task.set(FUTURE, &self.key);
                    task.set(BLOCK, &block);
                    let reaction = other.react(workshop.clone(), transaction.clone(), task);
                    reactions.push(Actor::launch(reaction));
                }
                try_join_all(reactions).await.map(|_| ())
            }
        }
    }

    pub async fn joined<W: Workshop>(
        self,
        milestones: Milestones,
        workshop: W,
        transaction: TransactionOf<W>,
    ) -> Result<Bytes, Fault> {
        self.access.claim(&transaction)?;
        let created = milestones.create(&workshop, &transaction)?;
        let key = created.key.clone();
        self.join(workshop, transaction, vec![created]).await?;
        Ok(key)
    }

    pub async fn react<W: Workshop>(
        self,
        workshop: W,
        transaction: TransactionOf<W>,
        task: W::Task,
    ) -> Result<(), Fault> {
        match self.progress(&transaction).await? {
            Progress::Reached => self.perform(&workshop, &transaction, &task).await,
            Progress::Blocked => {
                let id = Bytes::from(workshop.unique_id().to_string());
                store(&transaction, &self.callbacks.within(id), task.parameters())
            }
        }
    }

    pub async fn react_by_adding<W: Workshop>(
        self,
        workshop: W,
        transaction: TransactionOf<W>,
        task: W::Task,
    ) -> Result<(), Fault> {
        self.access.claim(&transaction)?;
        task.set(ADDED_KIND, &task.demand(KIND));
        task.set(KIND, ADD_TASK);
        self.react(workshop, transaction, task).await
    }

    pub async fn react_by_adding_validated<W: Workshop>(
        self,
        workshop: W,
        transaction: TransactionOf<W>,
        task: W::Task,
        validation_key: Bytes,
    ) -> Result<(), Fault> {
        self.access.claim(&transaction)?;
        let value = validation_value(
            workshop.host(),
            &transaction,
            &task,
            &validation_key,
            c"TaskBucketOnSetAddTaskInvalidKey",
        )
        .await?;
        bind(&task, &validation_key, &value);
        self.react_by_adding(workshop, transaction, task).await
    }

    pub async fn reach<W: Workshop>(
        self,
        workshop: W,
        transaction: TransactionOf<W>,
    ) -> Result<(), Fault> {
        self.access.claim(&transaction)?;
        transaction.clear(&self.blocks.range())?;
        self.perform_all(workshop, transaction).await
    }

    pub async fn unblock<W: Workshop>(
        self,
        workshop: W,
        transaction: TransactionOf<W>,
        block: Bytes,
    ) -> Result<(), Fault> {
        self.access.claim(&transaction)?;
        self.remove_block(&transaction, block)?;
        match self.progress(&transaction).await? {
            Progress::Blocked => Ok(()),
            Progress::Reached => self.perform_all(workshop, transaction).await,
        }
    }

    pub async fn perform_all<W: Workshop>(
        self,
        workshop: W,
        transaction: TransactionOf<W>,
    ) -> Result<(), Fault> {
        self.access.claim(&transaction)?;
        let stored = transaction
            .scan(&self.callbacks.range(), workshop.row_limit())
            .await?;
        transaction.clear(&self.callbacks.range())?;
        let tasks = Vec::from(stored).into_iter().try_fold(
            Vec::<(Bytes, W::Task)>::new(),
            |mut tasks, row| {
                let unpacked = self.callbacks.unpack(&row.key)?;
                let id = unpacked.element(0)?.text()?;
                if tasks.last().is_none_or(|(last, _)| last != id) {
                    tasks.push((id.clone(), workshop.blank_task()));
                }
                tasks.iter().last().into_iter().try_for_each(|(_, task)| {
                    let name = unpacked.element(1)?.text()?;
                    task.set(name, &row.value);
                    Ok::<(), Fault>(())
                })?;
                Ok::<_, Fault>(tasks)
            },
        )?;
        let actions: Vec<Actor<()>> = tasks
            .into_iter()
            .map(|(_, task)| Actor::launch(self.perform(&workshop, &transaction, &task)))
            .collect();
        try_join_all(actions).await.map(|_| ())
    }

    fn perform<W: Workshop>(
        &self,
        workshop: &W,
        transaction: &TransactionOf<W>,
        task: &W::Task,
    ) -> Operation<()> {
        let started = self
            .access
            .claim(transaction)
            .and_then(|()| workshop.craft(task.find(KIND).as_ref()))
            .map(|craft| craft.map(|craft| (craft.finish(transaction, task), craft)));
        async move {
            match started? {
                Some((finishing, _craft)) => finishing.await,
                None => Ok(()),
            }
        }
        .boxed_local()
    }
}
