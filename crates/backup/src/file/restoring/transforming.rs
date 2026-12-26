use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};
use futures::future::try_join_all;

use crate::{
    actor::Actor,
    database::{
        Attempt, Database, Dialect, Privilege, Row, Rows, Transaction, persevere, transact,
    },
    file::{
        depot::{ACCESS, Depot, Shop},
        restoring::{
            locking::{claim_access, normal_keys},
            moving::Moving,
        },
        shards::LAST,
    },
    trace::{Printable, Stretch, blame, unsigned},
};

const ROWS_AT_ONCE: usize = 100;
const READING: [Privilege; 2] = [Privilege::ReadSystemKeys, Privilege::ReadLockAware];

pub async fn undo_prefixes<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    ranges: &[KeyRange],
    moving: &Moving,
) -> Result<(), Fault> {
    let undone = undo(shop, database, ranges, moving).await;
    if let Err(fault) = undone {
        let kind = c"FastRestoreTransformRestoredDatabaseUnexpectedError";
        shop.host()
            .report(unsigned(Severity::Error, kind).because(fault));
    }
    undone
}

fn moved(range: &KeyRange, moving: &Moving) -> Result<KeyRange, Fault> {
    KeyRange::new(moving.moved(range.begin())?, moving.moved(range.end())?).map_err(Fault::genuine)
}

async fn undo<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    ranges: &[KeyRange],
    moving: &Moving,
) -> Result<(), Fault> {
    let restored = ranges
        .iter()
        .map(|range| {
            let restored = moved(range, moving)?;
            shop.host().report(
                unsigned(Severity::Info, c"FastRestoreTransformRestoredDatabase")
                    .detail(c"From", Stretch(&restored).to_string())
                    .detail(c"To", Stretch(range).to_string()),
            );
            Ok(restored)
        })
        .collect::<Result<Vec<_>, Fault>>()?;
    let undoing = Moving {
        removed: moving.added.clone(),
        added: moving.removed.clone(),
    };
    transform(shop, database, &restored, &undoing).await
}

async fn transform<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    restored: &[KeyRange],
    moving: &Moving,
) -> Result<(), Fault> {
    let rows = shop.knobs().row_limit as usize;
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let prefixed = |event: crustacean_runtime::event::Event| {
        event
            .detail(c"AddPrefix", Printable(&moving.added).to_string())
            .detail(c"RemovePrefix", Printable(&moving.removed).to_string())
    };
    let kind = c"FastRestoreWorkloadTransformDatabaseContents";
    shop.host().report(prefixed(unsigned(Severity::Info, kind)));
    let old = read_restored(shop, &transaction, restored).await?;
    let new: Vec<Row> = old
        .into_iter()
        .filter_map(|row| match row.key.len() < moving.removed.len() {
            true => {
                shop.host().report(
                    unsigned(Severity::Error, c"TransformDatabaseContents")
                        .detail(c"Key", Printable(&row.key).to_string())
                        .detail(c"RemovePrefix", Printable(&moving.removed).to_string()),
                );
                None
            }
            false => Some(moving.moved(&row.key).map(|key| Row {
                key,
                value: row.value,
            })),
        })
        .collect::<Result<_, Fault>>()?;
    let targets = restored
        .iter()
        .map(|range| moved(range, moving))
        .collect::<Result<Vec<_>, Fault>>()?;
    transact(database, async |transaction| {
        claim_access(transaction)?;
        restored.iter().zip(&targets).try_for_each(|(from, to)| {
            transaction.clear(from)?;
            transaction.clear(to)
        })
    })
    .await?;
    transaction.reset()?;
    let left = read_everything(&transaction, rows).await?;
    (0_i64..).zip(&left).for_each(|(index, row)| {
        shop.host().report(
            unsigned(Severity::Error, c"ExpectEmptyData")
                .detail(c"Index", index)
                .detail(c"Key", Printable(&row.key).to_string())
                .detail(c"Value", Printable(&row.value).to_string()),
        );
    });
    write_all(shop, database, &transaction, &new).await?;
    transaction.reset()?;
    let present = read_everything(&transaction, rows).await?;
    let inside = |ranges: &[KeyRange], key: &Bytes| ranges.iter().any(|range| range.contains(key));
    (0_i64..)
        .zip(&present)
        .filter(|(_, row)| !inside(&targets, &row.key))
        .for_each(|(index, row)| {
            shop.host().report(
                unsigned(Severity::Error, c"SanityCheckData")
                    .detail(c"Index", index)
                    .detail(c"Key", Printable(&row.key).to_string())
                    .detail(c"Value", Printable(&row.value).to_string())
                    .detail(c"InsideBackupRange", 0_i64)
                    .detail(c"InsideRestoreRange", i64::from(inside(restored, &row.key))),
            );
        });
    let kind = c"FastRestoreWorkloadTransformDatabaseContentsFinish";
    shop.host().report(prefixed(unsigned(Severity::Info, kind)));
    Ok(())
}

async fn read_everything(transaction: &impl Transaction, rows: usize) -> Result<Vec<Row>, Fault> {
    persevere(transaction, &ACCESS, async |transaction| {
        let (Rows::Complete(rows) | Rows::Limited(rows)) =
            transaction.scan(&normal_keys(), rows).await?;
        Ok(rows)
    })
    .await
}

async fn read_restored<D: Depot>(
    shop: &Shop<D>,
    transaction: &impl Transaction,
    restored: &[KeyRange],
) -> Result<Vec<Row>, Fault> {
    let limit = shop.knobs().row_limit as usize;
    persevere(transaction, &ACCESS, async |transaction| {
        let mut found = Vec::new();
        for (index, range) in (0_i64..).zip(restored) {
            let rows = transaction.scan(range, limit).await;
            if let Err(fault) = rows {
                let kind = c"FastRestoreWorkloadTransformDatabaseContentsGetAllKeys";
                let failure = unsigned(Severity::Info, kind)
                    .detail(c"Index", index)
                    .detail(c"RestoreRange", Stretch(range).to_string());
                blame(shop.host(), failure, fault);
            }
            found.extend(rows?.complete()?);
        }
        Ok(found)
    })
    .await
}

async fn write_all<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    transaction: &impl Transaction,
    rows: &[Row],
) -> Result<(), Fault> {
    let limit = shop.knobs().row_limit as usize;
    let attempt = async || {
        let nexts = (ROWS_AT_ONCE..)
            .step_by(ROWS_AT_ONCE)
            .map(|index| rows.get(index).map(|row| row.key.clone()));
        let writes = rows.chunks(ROWS_AT_ONCE).zip(nexts).map(|(rows, next)| {
            Actor::launch(write(
                shop.clone(),
                database.clone(),
                rows.into(),
                next,
                limit,
            ))
        });
        let writes: Vec<Actor<()>> = writes.collect();
        try_join_all(writes).await.map(|_| ())
    };
    let mut written = Attempt::on(transaction).settle(attempt()).await;
    while let Err(fault) = written {
        let kind = c"FastRestoreWorkloadTransformDatabaseContentsUnexpectedErrorOnWriteKVs";
        shop.host()
            .report(unsigned(Severity::Error, kind).because(fault));
        transaction.recover(fault).await?;
        written = Attempt::on(transaction).settle(attempt()).await;
    }
    written
}

async fn write<D: Depot>(
    shop: Shop<D>,
    database: D::Database,
    rows: Vec<Row>,
    next: Option<Bytes>,
    limit: usize,
) -> Result<(), Fault> {
    database.discard_unbound(Dialect::ReadsItsWrites);
    transact(&database, async |transaction| {
        claim_access(transaction)?;
        rows.iter()
            .try_for_each(|row| transaction.set(&row.key, &row.value))
    })
    .await?;
    let first = rows.first().map(|row| row.key.clone()).unwrap_or_default();
    let end = next.unwrap_or(Bytes::from_static(LAST));
    let written = KeyRange::new(first, end).map_err(Fault::genuine)?;
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let read = async || {
        READING
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        transaction.scan(&written, limit).await
    };
    let mut found = Attempt::on(&transaction).settle(read()).await;
    while let Err(fault) = found {
        let kind = c"TransformDatabaseContentsWriteKVReadBackError";
        blame(shop.host(), unsigned(Severity::Info, kind), fault);
        transaction.recover(fault).await?;
        found = Attempt::on(&transaction).settle(read()).await;
    }
    let (Rows::Complete(found) | Rows::Limited(found)) = found?;
    match found.is_empty() {
        true => Err(Fault::violated("written rows can be read")),
        false => Ok(()),
    }
}
