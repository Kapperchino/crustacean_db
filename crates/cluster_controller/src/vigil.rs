use bytes::Bytes;
use crustacean_backup::{
    database::{Attempt, Database, Dialect, Privilege, Transaction},
    slot::Slot,
};
use crustacean_runtime::{alternatives::Alternatives, fault::Fault, host::Operation};
use futures::{FutureExt, future::pending};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Renewal {
    Replacement,
    ResetAfterChange,
    ResetBeforeAttempt,
}

pub struct Vigil {
    pub keys: Vec<Bytes>,
    pub privileges: &'static [Privilege],
    pub renewal: Renewal,
}

impl Vigil {
    pub async fn keep<D: Database, T>(
        &self,
        database: &D,
        study: impl AsyncFn(&D::Transaction) -> Result<T, Fault>,
        conclude: impl Fn(T),
    ) -> Result<(), Fault> {
        let study = async |transaction: &D::Transaction, _: &()| study(transaction).await;
        self.keep_holding(database, study, conclude).await
    }

    pub async fn keep_holding<D: Database, T, H: Default>(
        &self,
        database: &D,
        study: impl AsyncFn(&D::Transaction, &H) -> Result<T, Fault>,
        conclude: impl Fn(T),
    ) -> Result<(), Fault> {
        let mut transaction = self.begun(database);
        let change = Slot::default();
        let mut held = H::default();
        loop {
            match Attempt::on(&transaction)
                .settle(self.turn(
                    &transaction,
                    &change,
                    async |transaction| study(transaction, &held).await,
                    &conclude,
                ))
                .await
            {
                Err(fault) => transaction.recover(fault).await?,
                Ok(()) => {
                    transaction = self.renewed(database, transaction);
                    held = H::default();
                }
            }
        }
    }

    async fn turn<X: Transaction, T>(
        &self,
        transaction: &X,
        change: &Slot<()>,
        study: impl AsyncFn(&X) -> Result<T, Fault>,
        conclude: &impl Fn(T),
    ) -> Result<(), Fault> {
        self.reset_at(Renewal::ResetBeforeAttempt, transaction)?;
        self.privileges
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        let finding = study(transaction).await?;
        let changed = change.fill(self.watched(transaction));
        transaction.commit().await?;
        conclude(finding);
        changed.await?;
        self.reset_at(Renewal::ResetAfterChange, transaction)
    }

    fn watched(&self, transaction: &impl Transaction) -> Operation<()> {
        self.keys
            .iter()
            .map(|key| transaction.watch(key))
            .reduce(|earlier, later| Alternatives::of(earlier, later).boxed_local())
            .unwrap_or_else(|| pending().boxed_local())
    }

    fn reset_at(&self, moment: Renewal, transaction: &impl Transaction) -> Result<(), Fault> {
        match self.renewal == moment {
            true => transaction.reset(),
            false => Ok(()),
        }
    }

    fn renewed<D: Database>(&self, database: &D, spent: D::Transaction) -> D::Transaction {
        match self.renewal {
            Renewal::Replacement => self.begun(database),
            Renewal::ResetAfterChange | Renewal::ResetBeforeAttempt => spent,
        }
    }

    fn begun<D: Database>(&self, database: &D) -> D::Transaction {
        match self.renewal {
            Renewal::Replacement => database.begin_untraced(Dialect::ReadsItsWrites),
            Renewal::ResetAfterChange | Renewal::ResetBeforeAttempt => {
                database.begin(Dialect::ReadsItsWrites)
            }
        }
    }
}
