use crustacean_backup::database::{Isolation, Row, Rows, Selection, Transaction};
use crustacean_core::{key::KeyRange, selector::KeySelector};
use crustacean_runtime::fault::Fault;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageRows(pub i32);

pub struct Pages<'a, X: Transaction> {
    transaction: &'a X,
    next: Option<Selection>,
}

impl<'a, X: Transaction> Pages<'a, X> {
    pub fn new(transaction: &'a X, range: &KeyRange, rows: PageRows) -> Self {
        Self {
            transaction,
            next: Some(Selection {
                rows: Some(rows.0),
                least_rows: 0,
                isolation: Isolation::Snapshot,
                ..Selection::from(range)
            }),
        }
    }

    pub async fn next(&mut self) -> Result<Option<Vec<Row>>, Fault> {
        match self.next.take() {
            None => Ok(None),
            Some(selection) => {
                let page = self.transaction.select(&selection).await?;
                self.next = match &page {
                    Rows::Complete(_) => None,
                    Rows::Limited(rows) => rows.last().map(|row| Selection {
                        begin: KeySelector::first_after(row.key.clone()),
                        ..selection
                    }),
                };
                Ok(Some(page.every()))
            }
        }
    }

    pub async fn all(mut self) -> Result<Vec<Row>, Fault> {
        let mut rows = Vec::new();
        while let Some(page) = self.next().await? {
            rows.extend(page);
        }
        Ok(rows)
    }
}
