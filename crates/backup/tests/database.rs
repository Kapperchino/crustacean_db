mod bench;

use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    database::{
        Database, Dialect, Isolation, Privilege, Row, Selection, Transaction, persevere, transact,
    },
};
use crustacean_core::{
    key::KeyRange, protocol::Direction, selector::KeySelector, version::Version,
};
use crustacean_runtime::fault::Fault;

use bench::{
    Bench, Dice,
    store::{Attempt, Store},
};

fn filled(bench: &Bench) -> Store {
    let store = Store::new(bench);
    [&b"a"[..], b"b", b"c"]
        .into_iter()
        .for_each(|key| store.set(key, Bytes::from_static(key)));
    store
}

fn everything() -> KeyRange {
    KeyRange::new(Bytes::new(), Bytes::from_static(b"z")).unwrap()
}

fn begun(store: &Store) -> Attempt {
    let transaction = store.begin(Dialect::ReadsItsWrites);
    transaction.claim(Privilege::LockAware).unwrap();
    transaction
}

fn keys(rows: Vec<Row>) -> Vec<Bytes> {
    rows.into_iter().map(|row| row.key).collect()
}

#[test]
fn a_reverse_selection_starts_with_the_last_row() {
    let bench = Bench::new(&Dice::seeded(1));
    let transaction = begun(&filled(&bench));
    let selection = Selection {
        rows: Some(2),
        isolation: Isolation::Snapshot,
        direction: Direction::Reverse,
        ..Selection::from(&everything())
    };
    let selected = Actor::launch(async move {
        let rows = transaction.select(&selection).await?;
        Ok(keys(rows.into()))
    });
    assert_eq!(bench.finish(&selected).unwrap(), ["c", "b"]);
}

#[test]
fn a_selector_resolves_to_the_last_key_before_its_own() {
    let bench = Bench::new(&Dice::seeded(2));
    let transaction = begun(&filled(&bench));
    let resolved = Actor::launch(async move {
        let selector = KeySelector::last_at_or_before(Bytes::from_static(b"bb"));
        transaction
            .resolve(&selector, Isolation::Serializable)
            .await
    });
    assert_eq!(bench.finish(&resolved).unwrap(), "b");
}

#[test]
fn a_transaction_is_repeated_until_it_commits_once() {
    (1..200).for_each(|seed| {
        let bench = Bench::new(&Dice::seeded(seed));
        let store = filled(&bench);
        let database = store.clone();
        let version = Actor::launch(async move {
            persevere(
                &database.begin(Dialect::ReadsItsWrites),
                &[Privilege::LockAware],
                async |transaction| {
                    transaction.set(b"d", b"d")?;
                    transaction.commit().await?;
                    Ok::<Version, Fault>(transaction.committed_version())
                },
            )
            .await
        });
        assert!(bench.finish(&version).unwrap() > Version(0));
        assert_eq!(store.row(&Bytes::from_static(b"d")).unwrap(), "d");
    });
}

#[test]
fn the_result_of_the_committed_attempt_is_returned() {
    let bench = Bench::new(&Dice::seeded(3));
    let store = filled(&bench);
    let database = store.clone();
    let read = Actor::launch(async move {
        transact(&database, async |transaction| {
            transaction.claim(Privilege::LockAware)?;
            transaction.set(b"e", b"e")?;
            transaction.get(b"e").await
        })
        .await
    });
    assert_eq!(bench.finish(&read).unwrap().unwrap(), "e");
}

#[test]
fn an_attempt_that_is_cancelled_resets_its_transaction() {
    let bench = Bench::new(&Dice::seeded(4));
    let store = filled(&bench).calm();
    let transaction = begun(&store);
    let (attempted, pausing) = (transaction.clone(), bench.clone());
    let attempt = Actor::launch(async move {
        persevere(&attempted, &[], async |transaction| {
            transaction.get(b"a").await?;
            pausing.after(1000.0).await
        })
        .await
    });
    bench.finish(&Actor::launch(bench.after(1.0))).unwrap();
    assert!(store.is_held_by_a_reader_of(b"a"));
    drop(attempt);
    assert!(!store.is_held_by_a_reader_of(b"a"));
    drop(transaction);
}
