use std::cell::RefCell;

use bytes::Bytes;
use crustacean_backup::database::{
    Database, Dialect, Isolation, Privilege, Row as Stored, Rows, Selection, Transaction,
};
use crustacean_commit_proxy::{
    granules::{Boundaries, Extent, GranuleMap, Purpose},
    world::Row,
};
use crustacean_core::{
    key::KeyRange,
    protocol::Direction,
    selector::{Anchor, KeySelector},
};
use crustacean_native_database::{database::NativeDatabase, transaction::NativeTransaction};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::FutureExt;

const PREFIX: &[u8] = b"\xff\x02/bgm/";
const FEWEST_ROWS: i32 = 2;

pub struct NativeGranuleMap {
    database: NativeDatabase,
    transaction: RefCell<Option<NativeTransaction>>,
}

impl NativeGranuleMap {
    pub fn closed(database: NativeDatabase) -> Self {
        Self {
            database,
            transaction: RefCell::default(),
        }
    }

    fn current(&self) -> Result<NativeTransaction, Fault> {
        let current = self.transaction.borrow().clone();
        current.ok_or_else(|| Fault::violated("a granule map is opened before it is read"))
    }
}

fn prefixed(key: &Bytes) -> Bytes {
    [PREFIX, key].concat().into()
}

struct Decoding<'a> {
    keys: &'a KeyRange,
    purpose: Purpose,
    first: Bytes,
    last: Bytes,
}

fn mapped(row: &Stored) -> Option<Bytes> {
    let is_mapped = row.key.starts_with(PREFIX);
    is_mapped.then(|| row.key.slice(PREFIX.len()..))
}

impl<'a> Decoding<'a> {
    fn new(keys: &'a KeyRange, purpose: Purpose) -> Self {
        Self {
            first: prefixed(keys.begin()),
            last: prefixed(keys.end()),
            keys,
            purpose,
        }
    }

    fn selection(&self, rows: i32) -> Selection {
        Selection {
            begin: KeySelector::last_at_or_before(self.first.clone()),
            end: match self.purpose {
                Purpose::Reading => KeySelector::first_after(self.last.clone()),
                Purpose::Outlining => KeySelector {
                    key: self.last.clone(),
                    anchor: Anchor::BeforeKey,
                    offset: 2,
                },
            },
            rows: Some(rows),
            bytes: None,
            least_rows: FEWEST_ROWS,
            isolation: Isolation::Serializable,
            direction: Direction::Forward,
        }
    }

    fn beginning(&self, rows: &[Stored]) -> Row {
        let known = rows.first().filter(|row| row.key <= self.first);
        let key = known.and_then(mapped);
        Row {
            value: match (known, &key) {
                (Some(row), Some(_)) => row.value.clone(),
                _ => Bytes::new(),
            },
            key: match self.purpose {
                Purpose::Reading => self.keys.begin().clone(),
                Purpose::Outlining => key.unwrap_or_else(|| self.keys.begin().clone()),
            },
        }
    }

    fn ending(&self, rows: &[Stored], carried: &Bytes) -> Row {
        let last = rows.last();
        let beyond = last.filter(|row| row.key >= self.last).and_then(mapped);
        let is_passed = last.is_some_and(|row| row.key > self.last && mapped(row).is_some());
        let value = last.map(|row| row.value.clone()).unwrap_or_default();
        match self.purpose {
            Purpose::Reading => Row {
                key: self.keys.end().clone(),
                value: match is_passed {
                    true => carried.clone(),
                    false => value,
                },
            },
            Purpose::Outlining => Row {
                key: beyond.unwrap_or_else(|| self.keys.end().clone()),
                value,
            },
        }
    }

    fn decoded(&self, rows: Rows) -> Boundaries {
        let (rows, is_cut) = match rows {
            Rows::Complete(rows) => (rows, false),
            Rows::Limited(rows) => (rows, true),
        };
        let reaches_end = rows.iter().any(|row| row.key >= self.last);
        let within = rows.iter().filter(|row| {
            let is_later = row.key > self.first;
            is_later && row.key < self.last
        });
        let transitions = within.filter_map(|row| {
            Some(Row {
                key: mapped(row)?,
                value: row.value.clone(),
            })
        });
        let mut boundaries = vec![self.beginning(&rows)];
        boundaries.extend(transitions);
        let extent = match is_cut && !reaches_end {
            true => Extent::Part,
            false => Extent::Everything,
        };
        let carried = boundaries.last().map(|row| row.value.clone());
        let ending = self.ending(&rows, &carried.unwrap_or_default());
        boundaries.extend((extent == Extent::Everything).then_some(ending));
        Boundaries {
            rows: boundaries,
            extent,
        }
    }
}

impl GranuleMap for NativeGranuleMap {
    fn open(&self) {
        let transaction = self.database.begin(Dialect::Native);
        let claimed = [Privilege::ReadSystemKeys, Privilege::ReadLockAware]
            .into_iter()
            .try_for_each(|privilege| transaction.claim(privilege));
        self.transaction.replace(claimed.ok().map(|()| transaction));
    }

    fn boundaries(&self, keys: &KeyRange, limit: i32, purpose: Purpose) -> Operation<Boundaries> {
        let (current, keys) = (self.current(), keys.clone());
        async move {
            let decoding = Decoding::new(&keys, purpose);
            let rows = current?.select(&decoding.selection(limit)).await?;
            Ok(decoding.decoded(rows))
        }
        .boxed_local()
    }

    fn worker(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        match self.current() {
            Ok(transaction) => transaction.get(key),
            Err(fault) => std::future::ready(Err(fault)).boxed_local(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(key: &str, value: &'static str) -> Stored {
        Stored {
            key: prefixed(&Bytes::copy_from_slice(key.as_bytes())),
            value: value.into(),
        }
    }

    fn told(purpose: Purpose, rows: Rows) -> (Vec<String>, Extent) {
        let keys = KeyRange::new("d".into(), "m".into()).unwrap();
        let Boundaries { rows, extent } = Decoding::new(&keys, purpose).decoded(rows);
        let text = |text: &Bytes| String::from_utf8(text.to_vec()).unwrap();
        let rows = rows.iter();
        let rows = rows.map(|row| format!("{}={}", text(&row.key), text(&row.value)));
        (rows.collect(), extent)
    }

    #[test]
    fn boundaries_cover_the_keys() {
        let rows = || vec![row("b", "1"), row("f", "2"), row("p", "3")];
        let (read, extent) = told(Purpose::Reading, Rows::Complete(rows()));
        assert_eq!(read, ["d=1", "f=2", "m=2"]);
        assert_eq!(extent, Extent::Everything);
        let (outlined, _) = told(Purpose::Outlining, Rows::Complete(rows()));
        assert_eq!(outlined, ["b=1", "f=2", "p=3"]);
        let cut = vec![row("b", "1"), row("f", "2")];
        let (read, extent) = told(Purpose::Reading, Rows::Limited(cut));
        assert_eq!(read, ["d=1", "f=2"]);
        assert_eq!(extent, Extent::Part);
    }

    #[test]
    fn an_unmapped_range_has_two_boundaries() {
        let (read, extent) = told(Purpose::Reading, Rows::Complete(Vec::new()));
        assert_eq!(read, ["d=", "m="]);
        assert_eq!(extent, Extent::Everything);
    }
}
