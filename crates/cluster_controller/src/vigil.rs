use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Transaction},
    slot::Slot,
};
use crustacean_runtime::fault::Fault;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Renewal {
    Replacement,
    ResetAfterChange,
    ResetBeforeAttempt,
}

pub struct Vigil {
    pub key: Bytes,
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
        let change = Slot::default();
        let mut transaction = database.begin(Dialect::ReadsItsWrites);
        loop {
            match self.turn(&transaction, &change, &study, &conclude).await {
                Err(fault) => transaction.recover(fault).await?,
                Ok(()) => transaction = self.renewed(database, transaction),
            }
        }
    }

    async fn turn<X: Transaction, T>(
        &self,
        transaction: &X,
        change: &Slot<()>,
        study: &impl AsyncFn(&X) -> Result<T, Fault>,
        conclude: &impl Fn(T),
    ) -> Result<(), Fault> {
        self.reset_at(Renewal::ResetBeforeAttempt, transaction)?;
        self.privileges
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        let finding = study(transaction).await?;
        let changed = change.fill(transaction.watch(&self.key));
        transaction.commit().await?;
        conclude(finding);
        changed.await?;
        self.reset_at(Renewal::ResetAfterChange, transaction)
    }

    fn reset_at(&self, moment: Renewal, transaction: &impl Transaction) -> Result<(), Fault> {
        match self.renewal == moment {
            true => transaction.reset(),
            false => Ok(()),
        }
    }

    fn renewed<D: Database>(&self, database: &D, spent: D::Transaction) -> D::Transaction {
        match self.renewal {
            Renewal::Replacement => database.begin(Dialect::ReadsItsWrites),
            Renewal::ResetAfterChange | Renewal::ResetBeforeAttempt => spent,
        }
    }
}
