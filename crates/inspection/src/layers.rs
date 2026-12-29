use std::cell::RefCell;

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Rows, Transaction, persevere};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::Host,
    last_first::LastFirst,
    priority::Priority,
};
use crustacean_status::layers::{Horizon, Tree, Value};

use crate::notebook::Notebook;

const POINTERS: &[u8] = b"\xff\x02/status/json/";
const MOST: usize = 1000;
const PATIENCE: i64 = 3000;

pub struct Presentation<R> {
    pub report: R,
    pub length: i32,
}

pub trait Librarian: Notebook {
    type Transaction: Transaction;
    type Report;

    fn limit(&self, transaction: &Self::Transaction, milliseconds: i64) -> Result<(), Fault>;
    fn horizon(&self) -> Horizon;
    fn set_horizon(&self, version: Version);
    fn parse(&self, text: &[u8]) -> Option<Tree>;
    fn present(&self, tree: Tree) -> Presentation<Self::Report>;
}

async fn give_way(host: &impl Host) -> Result<(), Fault> {
    match host.give_way(Priority::DEFAULT_YIELD) {
        Some(turn) => turn.await,
        None => Ok(()),
    }
}

struct Library<'a, L> {
    librarian: &'a L,
    documents: RefCell<LastFirst<Eventual<Rows>>>,
    shelf: RefCell<Tree>,
}

impl<L: Librarian> Library<'_, L> {
    async fn collect(&self, transaction: &L::Transaction) -> Result<(), Fault> {
        self.librarian.limit(transaction, PATIENCE)?;
        let pointers = KeyRange::starting_with(Bytes::from_static(POINTERS));
        let pointers = transaction.scan(&pointers, MOST).await?.every();
        self.documents.borrow_mut().clear();
        let documents: Vec<_> = pointers
            .into_iter()
            .map(|pointer| {
                let range = KeyRange::starting_with(pointer.value);
                let document = Eventual::launch(transaction.scan(&range, MOST));
                self.documents.borrow_mut().push(document.clone());
                document
            })
            .collect();
        self.shelf.take();
        self.librarian
            .set_horizon(transaction.read_version().await?);
        for document in documents {
            for row in document.await?.every() {
                self.shelve(&row.key, &row.value).await?;
            }
        }
        self.file("_valid", Value::Flag(true));
        Ok(())
    }

    async fn shelve(&self, key: &Bytes, text: &[u8]) -> Result<(), Fault> {
        let parsed = self.librarian.parse(text);
        give_way(self.librarian).await?;
        match parsed {
            Some(tree) => {
                let horizon = self.librarian.horizon();
                horizon.merge(&mut self.shelf.borrow_mut(), tree);
                give_way(self.librarian).await
            }
            None => {
                self.librarian.report(
                    Event::new(Severity::Warning, c"LayerStatusBadJSON")
                        .unnamed()
                        .detail(c"Key", key),
                );
                Ok(())
            }
        }
    }

    fn file(&self, name: &'static str, value: Value) {
        let name = Bytes::from_static(name.as_bytes());
        self.shelf.borrow_mut().insert(name, value);
    }

    fn apologize(&self, fault: Fault) -> Result<(), Fault> {
        self.librarian.report(
            Event::new(Severity::Warning, c"LayerStatusError")
                .unnamed()
                .because(fault),
        );
        match fault.code {
            ErrorCode::OPERATION_CANCELLED => Err(fault),
            _ => {
                let reason = format!(
                    "Unable to retrieve layer status ({}).",
                    self.librarian.explain(&fault)
                );
                self.librarian.lacks(&reason);
                self.file("_error", Value::Text(reason.into()));
                self.file("_valid", Value::Flag(false));
                Ok(())
            }
        }
    }
}

pub async fn layers<L: Librarian>(
    librarian: L,
    database: impl Database<Transaction = L::Transaction>,
) -> Result<L::Report, Fault> {
    let started = librarian.now();
    database.discard_unbound(Dialect::ReadsItsWrites);
    let transaction = database.begin_untraced(Dialect::ReadsItsWrites);
    let library = Library {
        librarian: &librarian,
        documents: RefCell::default(),
        shelf: RefCell::default(),
    };
    let privileges = [Privilege::SystemKeys];
    let gathered = persevere(&transaction, &privileges, async |transaction| {
        library.collect(transaction).await
    });
    gathered.await.or_else(|fault| library.apologize(fault))?;
    let tree = librarian.horizon().clean(library.shelf.take());
    let Presentation { report, length } = librarian.present(tree);
    librarian.report(
        Event::info(c"LayerStatusFetcher")
            .unnamed()
            .detail(c"Duration", librarian.now() - started)
            .detail(c"StatusSize", i64::from(length)),
    );
    Ok(report)
}
