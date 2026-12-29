#[allow(dead_code)]
mod load;
#[allow(dead_code)]
mod town;

use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_backup::database::{Dialect, Isolation, Selection, Transaction, transact};
use crustacean_core::{
    error::ErrorCode, key::KeyRange, protocol::Direction, selector::KeySelector,
};
use crustacean_native_database::{database::NativeDatabase, transaction::NativeTransaction};
use load::visit;
use town::Town;

const STORED: [&str; 5] = ["b", "d", "f", "h", "j"];
const TOUCHED: [&str; 11] = ["a", "b", "c", "d", "d\0", "e", "f", "g", "h", "i", "j"];
const UNWATCHED_OPTION: i32 = 51;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Reader {
    Merging,
    Direct,
    Unwatched,
}

const READERS: [Reader; 3] = [Reader::Merging, Reader::Direct, Reader::Unwatched];

impl Reader {
    fn begin(self, database: &NativeDatabase) -> NativeTransaction {
        let dialect = match self {
            Self::Direct => Dialect::Native,
            Self::Merging | Self::Unwatched => Dialect::ReadsItsWrites,
        };
        let transaction = NativeTransaction::begin(database, dialect);
        if self == Self::Unwatched {
            transaction.option(UNWATCHED_OPTION, None).unwrap();
        }
        transaction
    }
}

fn selectors(key: &'static str) -> [KeySelector; 4] {
    let key = Bytes::from_static(key.as_bytes());
    [
        KeySelector::first_at_or_after(key.clone()),
        KeySelector::first_after(key.clone()),
        KeySelector::last_at_or_before(key.clone()),
        KeySelector::last_before(key),
    ]
}

fn selections() -> Vec<Selection> {
    let edges = |keys: [&'static str; 2]| keys.into_iter().flat_map(selectors);
    let pairs =
        edges(["b", "c"]).flat_map(|begin| edges(["f", "g"]).map(move |end| (begin.clone(), end)));
    let limited = pairs
        .flat_map(|(begin, end)| [None, Some(2)].map(|rows| (begin.clone(), end.clone(), rows)));
    limited
        .flat_map(|(begin, end, rows)| {
            [Direction::Forward, Direction::Reverse].map(|direction| Selection {
                begin: begin.clone(),
                end: end.clone(),
                rows,
                bytes: Some(1_000_000),
                least_rows: 1,
                isolation: Isolation::Serializable,
                direction,
            })
        })
        .collect()
}

async fn sow(database: &NativeDatabase) {
    let sown = transact(database, async |transaction| {
        transaction.clear(&KeyRange::until_key("z".into()))?;
        STORED
            .iter()
            .try_for_each(|key| transaction.set(key.as_bytes(), b"0"))
    });
    sown.await.unwrap();
}

async fn is_refused(
    database: &NativeDatabase,
    reader: Reader,
    selection: &Selection,
    touched: &str,
) -> bool {
    let reading = reader.begin(database);
    reading.page(selection).await.unwrap();
    let written = transact(database, async |transaction| {
        transaction.set(touched.as_bytes(), b"1")
    });
    written.await.unwrap();
    reading.set(b"z/told", b"1").unwrap();
    match reading.commit().await {
        Ok(()) => false,
        Err(fault) => {
            assert_eq!(fault.code, ErrorCode::NOT_COMMITTED);
            true
        }
    }
}

async fn claims(
    database: &NativeDatabase,
    selection: &Selection,
) -> BTreeMap<Reader, Vec<&'static str>> {
    let mut claims = BTreeMap::new();
    for reader in READERS {
        let mut claimed = Vec::new();
        for touched in TOUCHED {
            sow(database).await;
            if is_refused(database, reader, selection, touched).await {
                claimed.push(touched);
            }
        }
        claims.insert(reader, claimed);
    }
    claims
}

fn read_between(begin: KeySelector, end: KeySelector) -> Selection {
    Selection {
        begin,
        end,
        rows: None,
        bytes: Some(1_000_000),
        least_rows: 1,
        isolation: Isolation::Serializable,
        direction: Direction::Forward,
    }
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn the_edges_are_claimed_as_the_original_client_claims_them() {
    let town = Town::found(&["unset"]);
    let up_to_and_with = read_between(
        KeySelector::first_at_or_after("b".into()),
        KeySelector::last_at_or_before("h".into()),
    );
    let after_the_first = read_between(
        KeySelector::first_after("b".into()),
        KeySelector::first_at_or_after("h".into()),
    );
    visit(&town.folder, async move |database| {
        for claimed in claims(&database, &up_to_and_with).await.values() {
            assert!(claimed.contains(&"h"), "{claimed:?}");
        }
        for claimed in claims(&database, &after_the_first).await.values() {
            assert!(!claimed.contains(&"b"), "{claimed:?}");
        }
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn every_reader_claims_what_its_range_read_depends_on() {
    let town = Town::found(&["unset"]);
    let differing = visit(&town.folder, async |database| {
        let mut differing = Vec::new();
        for selection in selections() {
            let claims = claims(&database, &selection).await;
            let merged = &claims[&Reader::Merging];
            if claims.values().any(|claimed| claimed != merged) {
                differing.push(format!("{selection:?}: {claims:?}"));
            }
        }
        differing
    });
    assert!(differing.is_empty(), "{}", differing.join("\n"));
}
