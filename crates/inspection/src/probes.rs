use std::{cell::RefCell, rc::Rc};

use crustacean_backup::database::{Attempt, Database, Dialect, Privilege, Transaction, persevere};
use crustacean_runtime::{eventual::Eventual, fault::Fault};
use crustacean_status::json::Object;

use crate::{
    notebook::Notebook,
    patience::{Arrival, unless_late},
};

const SAMPLE: &[u8] = b"\xff/StatusJsonTestKey62793";
const PATIENCE: i32 = 5;
const SUBJECT: &str = "Unable to retrieve latency probe information";

pub trait Prober: Notebook {
    type Transaction: Transaction;

    fn stopwatch(&self) -> f64;
    fn adopt_version(&self, source: &Self::Transaction, target: &Self::Transaction);
    fn conflict_with_itself(&self, transaction: &Self::Transaction);
    fn call_unavailable(&self);
}

async fn start<P: Prober>(
    prober: P,
    transaction: P::Transaction,
    privileges: &'static [Privilege],
) -> Result<f64, Fault> {
    let started = prober.stopwatch();
    persevere(&transaction, privileges, async |transaction| {
        transaction.read_version().await?;
        Ok(prober.stopwatch() - started)
    })
    .await
}

async fn read<P: Prober>(
    prober: P,
    started: Eventual<f64>,
    transaction: P::Transaction,
) -> Result<f64, Fault> {
    started.await?;
    let begun = prober.stopwatch();
    let sample = async || {
        transaction.claim(Privilege::LockAware)?;
        transaction.get(SAMPLE).await
    };
    let mut sampled = Attempt::on(&transaction).settle(sample()).await;
    while let Err(fault) = sampled {
        transaction.recover(fault).await?;
        transaction.claim(Privilege::FirstInLine)?;
        sampled = Attempt::on(&transaction).settle(sample()).await;
    }
    Ok(prober.stopwatch() - begun)
}

async fn commit<P: Prober>(
    prober: P,
    started: Eventual<f64>,
    source: P::Transaction,
    transaction: P::Transaction,
) -> Result<f64, Fault> {
    started.await?;
    prober.adopt_version(&source, &transaction);
    let begun = prober.stopwatch();
    let privileges = [Privilege::LockAware, Privilege::FirstInLine];
    persevere(&transaction, &privileges, async |transaction| {
        prober.conflict_with_itself(transaction);
        transaction.commit().await?;
        Ok(prober.stopwatch() - begun)
    })
    .await
}

#[derive(Clone, Copy)]
enum Weight {
    Informative,
    Vital,
}

#[derive(Clone, Copy)]
struct Question {
    prefix: &'static str,
    description: &'static str,
    weight: Weight,
}

impl Question {
    async fn answer<P: Prober>(
        self,
        prober: P,
        measured: Eventual<f64>,
        document: Rc<RefCell<Object>>,
    ) -> Result<(), Fault> {
        match unless_late(&prober, PATIENCE.into(), measured.into_future()).await? {
            Arrival::Timely(Ok(seconds)) => {
                let name = format!("{}_seconds", self.prefix);
                document.borrow_mut().put(name, seconds);
            }
            Arrival::Timely(Err(fault)) => {
                self.call_unavailable(&prober);
                prober.lacks(&format!(
                    "{SUBJECT} ({}: {}).",
                    self.description,
                    prober.explain(&fault)
                ));
            }
            Arrival::Late => {
                self.call_unavailable(&prober);
                prober.note(
                    &format!("{}_probe_timeout", self.prefix),
                    &format!("Unable to {} after {PATIENCE} seconds.", self.description),
                );
            }
        }
        Ok(())
    }

    fn call_unavailable(self, prober: &impl Prober) {
        match self.weight {
            Weight::Vital => prober.call_unavailable(),
            Weight::Informative => {}
        }
    }
}

struct Transactions<X> {
    writing: X,
    batch: X,
    usual: X,
    immediate: X,
}

impl<X: Transaction> Transactions<X> {
    fn begin(database: &impl Database<Transaction = X>) -> Self {
        let immediate = database.begin(Dialect::Native);
        let usual = database.begin(Dialect::Native);
        let batch = database.begin(Dialect::Native);
        let writing = database.begin(Dialect::Native);
        Self {
            writing,
            batch,
            usual,
            immediate,
        }
    }
}

fn ask<P: Prober>(
    prober: &P,
    transactions: &Transactions<P::Transaction>,
    document: &Rc<RefCell<Object>>,
) -> Eventual<()> {
    let start = |transaction: &P::Transaction, privileges| {
        Eventual::launch(start(prober.clone(), transaction.clone(), privileges))
    };
    let immediate = start(
        &transactions.immediate,
        &[Privilege::LockAware, Privilege::FirstInLine],
    );
    let usual = start(&transactions.usual, &[Privilege::LockAware]);
    let batch = start(
        &transactions.batch,
        &[Privilege::LockAware, Privilege::Background],
    );
    let read = Eventual::launch(read(
        prober.clone(),
        immediate.clone(),
        transactions.immediate.clone(),
    ));
    let commit = Eventual::launch(commit(
        prober.clone(),
        immediate.clone(),
        transactions.immediate.clone(),
        transactions.writing.clone(),
    ));
    let question = |prefix, description, weight| Question {
        prefix,
        description,
        weight,
    };
    let answers = [
        (
            question(
                "immediate_priority_transaction_start",
                "start immediate priority transaction",
                Weight::Vital,
            ),
            &immediate,
        ),
        (
            question(
                "transaction_start",
                "start default priority transaction",
                Weight::Informative,
            ),
            &usual,
        ),
        (
            question(
                "batch_priority_transaction_start",
                "start batch priority transaction",
                Weight::Informative,
            ),
            &batch,
        ),
        (question("read", "read", Weight::Vital), &read),
        (question("commit", "commit", Weight::Vital), &commit),
    ]
    .map(|(question, measured)| {
        Eventual::launch(question.answer(prober.clone(), measured.clone(), document.clone()))
    });
    Eventual::all(answers.into())
}

pub async fn latency<P: Prober>(
    prober: P,
    database: impl Database<Transaction = P::Transaction>,
) -> Result<Object, Fault> {
    let transactions = Transactions::begin(&database);
    let document = Rc::new(RefCell::new(Object::default()));
    let asked = ask(&prober, &transactions, &document).await;
    asked.or_else(|fault| prober.gives_up_on(SUBJECT, fault))?;
    Ok(document.take())
}
