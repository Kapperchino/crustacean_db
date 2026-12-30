use std::rc::Rc;

use crustacean_backup::database::{Isolation, Selection};
use crustacean_blob::snapshot::Row;
use crustacean_core::{
    error::ErrorCode, key::KeyRange, protocol::Direction, selector::KeySelector,
};
use crustacean_granules::{rows::RowPage, worker::world::RowStream};
use crustacean_native_database::transaction::NativeTransaction;
use crustacean_read_your_writes::page::{Page, Rest};
use crustacean_runtime::{conveyor::Conveyor, fault::Fault, host::Operation};
use futures::FutureExt;

const FRAGMENT_BYTES: i32 = 1_000_000;

#[derive(Clone, Default)]
pub struct NativeRows(Rc<Conveyor<RowPage>>);

impl RowStream for NativeRows {
    fn next(&self) -> Operation<RowPage> {
        let rows = self.0.clone();
        async move { rows.next().await }.boxed_local()
    }
}

fn gathered(page: &Page) -> RowPage {
    let rows = page.rows.iter();
    rows.map(|row| Row {
        key: &row.key,
        value: &row.value,
    })
    .collect()
}

impl NativeRows {
    pub async fn fill(self, transaction: NativeTransaction, range: KeyRange) -> Result<(), Fault> {
        let read = self.read(&transaction, range).await;
        let end = read
            .err()
            .unwrap_or(Fault::genuine(ErrorCode::END_OF_STREAM));
        self.0.end(end);
        read
    }

    async fn read(&self, transaction: &NativeTransaction, range: KeyRange) -> Result<(), Fault> {
        let mut selection = Selection {
            bytes: Some(FRAGMENT_BYTES),
            isolation: Isolation::Snapshot,
            direction: Direction::Forward,
            ..Selection::from(&range)
        };
        let mut rest = Rest::More;
        while rest == Rest::More {
            self.0.emptied().await?;
            let page = transaction.page(&selection).await?;
            rest = page.rest;
            let last = page.rows.last().map(|row| row.key.clone());
            let through = page.through.clone();
            let next = through.map(KeySelector::first_at_or_after);
            let next = next.or_else(|| last.map(KeySelector::first_after));
            selection.begin = next.unwrap_or(selection.begin);
            self.0.put(gathered(&page));
        }
        Ok(())
    }
}
