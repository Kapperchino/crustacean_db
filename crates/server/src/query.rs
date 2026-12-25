use bytes::Bytes;
use crustacean_core::{
    key::KeyRange,
    protocol::{Continuation, Query, RangeQuery, Response, Row},
    store::Snapshot,
};

pub fn answer(snapshot: &Snapshot, query: &Query) -> Response {
    match query {
        Query::Get(key) => Response::Value(snapshot.get(key).cloned()),
        Query::Resolve(selector) => Response::Position(selector.resolve(snapshot)),
        Query::Range(query) => {
            let Page { rows, continuation } = read_range(snapshot, query);
            Response::Rows { rows, continuation }
        }
        Query::SplitPoints { range, chunk } => {
            Response::Keys(split_points(snapshot, range, *chunk))
        }
        Query::Size(range) => Response::Size(snapshot.range(range).measure().0),
    }
}

pub fn split_points(snapshot: &Snapshot, range: &KeyRange, chunk: usize) -> Vec<Bytes> {
    let interior = snapshot
        .within(range)
        .scan(0, |filled, entry| {
            let size = entry.key.len() + entry.value.len();
            let full = *filled >= chunk;
            *filled = match full {
                true => size,
                false => *filled + size,
            };
            Some(full.then(|| entry.key.clone()))
        })
        .flatten();
    std::iter::once(range.begin().clone())
        .chain(interior)
        .chain([range.end().clone()])
        .collect()
}

pub struct Page {
    pub rows: Vec<Row>,
    pub continuation: Continuation,
}

pub fn read_range(snapshot: &Snapshot, query: &RangeQuery) -> Page {
    let selected = snapshot.within(&query.range);
    let len = selected.len();
    let rows: Vec<Row> = query
        .direction
        .over(selected)
        .take(query.row_limit)
        .map(Row::from)
        .scan(0, |consumed, row| {
            let within_budget = *consumed < query.byte_limit;
            *consumed += row.weight();
            within_budget.then_some(row)
        })
        .collect();
    Page {
        continuation: match rows.len() < len {
            true => Continuation::More,
            false => Continuation::Exhausted,
        },
        rows,
    }
}
