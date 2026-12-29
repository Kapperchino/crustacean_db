use bytes::Bytes;
use crustacean_core::{
    key::{KeyRange, successor},
    selector::{Anchor, KeySelector},
    version::Version,
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    database::{Database, Dialect, Isolation, Row, Selection, Transaction, persevere},
    file::{
        depot::{ACCESS, Depot, Shop},
        restoring::records::{RestoreRecords, set_range},
    },
    uid::Uid,
};

const RANGES_AT_ONCE: usize = 1000;
const LAST: &[u8] = b"\xff\xff";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeStart {
    pub range: KeyRange,
    pub begin: Version,
}

impl RangeStart {
    fn stored(&self) -> Bytes {
        let Version(begin) = match self.begin {
            Version(-1) => Version(0),
            begin => begin,
        };
        Bytes::copy_from_slice(&begin.to_le_bytes())
    }
}

pub async fn preload_range_versions<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    job: Uid,
    starts: &[RangeStart],
) -> Result<(), Fault> {
    let records = RestoreRecords::of(job);
    let Version(earliest) = starts
        .iter()
        .map(|start| start.begin)
        .min()
        .ok_or_else(|| Fault::violated("a restore from logs has begin versions"))?;
    let everything =
        KeyRange::new(Bytes::new(), Bytes::from_static(LAST)).map_err(Fault::genuine)?;
    let transaction = database.begin(Dialect::ReadsItsWrites);
    persevere(&transaction, &ACCESS, async |transaction| {
        records.forget_range_versions(transaction)?;
        set_range(
            transaction.clone(),
            records.range_versions(),
            everything.clone(),
            earliest.to_le_bytes(),
        )
        .await?;
        transaction.commit().await
    })
    .await?;
    for starts in starts.chunks(RANGES_AT_ONCE) {
        let transaction = database.begin(Dialect::ReadsItsWrites);
        persevere(&transaction, &ACCESS, async |transaction| {
            for start in starts {
                let versions = records.range_versions();
                set_range_coalescing(transaction, &versions, &start.range, &start.stored()).await?;
            }
            transaction.commit().await
        })
        .await?;
    }
    shop.host().report(
        Event::new(Severity::Info, c"PreloadApplyMutationsKeyVersionMap")
            .about(job.0)
            .detail(c"Size", starts.len() as i64),
    );
    Ok(())
}

struct Neighbours {
    before: Option<Row>,
    at_end: Option<Row>,
    after: Option<Row>,
}

impl Neighbours {
    async fn read(
        transaction: &impl Transaction,
        prefix: &Bytes,
        range: &KeyRange,
    ) -> Result<Self, Fault> {
        let [begin, end] = [range.begin(), range.end()].map(|key| within(prefix, key));
        let before = Selection {
            begin: KeySelector {
                key: begin.clone(),
                anchor: Anchor::BeforeKey,
                offset: 0,
            },
            end: KeySelector::first_at_or_after(begin),
            rows: Some(1),
            isolation: Isolation::Snapshot,
            ..Selection::from(range)
        };
        let after = Selection {
            begin: KeySelector::last_at_or_before(end.clone()),
            end: KeySelector {
                key: end.clone(),
                anchor: Anchor::AfterKey,
                offset: 2,
            },
            rows: Some(2),
            isolation: Isolation::Snapshot,
            ..Selection::from(range)
        };
        let (before, after) =
            futures::try_join!(transaction.select(&before), transaction.select(&after))?;
        let own = |row: &Row| row.key.starts_with(prefix);
        let (before, after): (Vec<Row>, Vec<Row>) = (before.into(), after.into());
        let (first, second) = (after.first().cloned(), after.get(1).cloned());
        let past = first.clone().filter(|row| row.key > end);
        Ok(Self {
            before: before.into_iter().next().filter(own),
            at_end: first.filter(|row| own(row) && row.key <= end),
            after: second.or(past).filter(own),
        })
    }
}

fn within(prefix: &Bytes, key: &[u8]) -> Bytes {
    [prefix.as_ref(), key].concat().into()
}

pub async fn set_range_coalescing(
    transaction: &impl Transaction,
    prefix: &Bytes,
    range: &KeyRange,
    value: &Bytes,
) -> Result<(), Fault> {
    coalesce_until(transaction, prefix, range, LAST, value).await
}

pub async fn coalesce_until(
    transaction: &impl Transaction,
    prefix: &Bytes,
    range: &KeyRange,
    last: &[u8],
    value: &Bytes,
) -> Result<(), Fault> {
    let neighbours = Neighbours::read(transaction, prefix, range).await?;
    let limit = within(prefix, last);
    let [begin, end] = [range.begin(), range.end()].map(|key| within(prefix, key));
    let value_of = |row: &Option<Row>| {
        row.as_ref()
            .map_or_else(Bytes::new, |row| row.value.clone())
    };
    let first = match &neighbours.before {
        Some(row) if row.value == *value => row.key.clone(),
        None if value.is_empty() => prefix.clone(),
        _ => begin.clone(),
    };
    let key_of = |row: &Option<Row>| {
        row.as_ref()
            .map_or_else(|| prefix.clone(), |row| row.key.clone())
    };
    let past = match &neighbours.after {
        Some(row) => successor(&row.key),
        None => KeyRange::starting_with(prefix.clone()).end().clone(),
    };
    for (from, until) in [
        (key_of(&neighbours.before), begin),
        (key_of(&neighbours.at_end), past),
    ] {
        let guarded = KeyRange::new(from, until).map_err(Fault::genuine)?;
        if !guarded.is_empty() {
            transaction.guard_reads(&guarded)?;
        }
    }
    let existing = value_of(&neighbours.at_end);
    let (last, rest) = match (existing == *value, neighbours.after) {
        (true, Some(row)) if row.key <= limit => (row.key, row.value),
        (true, _) => (limit.clone(), existing),
        (false, _) => (end, existing),
    };
    transaction.clear(&KeyRange::new(first.clone(), last.clone()).map_err(Fault::genuine)?)?;
    match *value == rest && last != limit {
        true => Err(Fault::violated("neighbouring ranges have other values")),
        false => {
            transaction.set(&first, value)?;
            transaction.set(&last, &rest)
        }
    }
}
