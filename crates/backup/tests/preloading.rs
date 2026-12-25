mod bench;

use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    database::{Transaction, transact},
    file::{depot::ACCESS, restoring::preloading::set_range_coalescing},
};
use crustacean_core::key::KeyRange;

use bench::{Bench, Dice, store::Store};

const PREFIX: Bytes = Bytes::from_static(b"map/");
const POINTS: u64 = 12;

fn key(point: u64) -> Bytes {
    Bytes::from(vec![b'a' + point as u8])
}

fn held(rows: &BTreeMap<Bytes, Bytes>, point: u64) -> Bytes {
    let key = [PREFIX, key(point)].concat();
    rows.range(PREFIX..=Bytes::from(key))
        .next_back()
        .map_or_else(Bytes::new, |(_, value)| value.clone())
}

fn follow(seed: u64) {
    let dice = Dice::seeded(seed);
    let bench = Bench::new(&dice);
    let store = Store::new(&bench).calm();
    store.set(b"map/", Bytes::from_static(b"0"));
    store.set(b"map/\xff\xff", Bytes::new());
    store.set(b"lap", Bytes::from_static(b"1"));
    store.set(b"mbp", Bytes::from_static(b"2"));
    let mut model = vec![Bytes::from_static(b"0"); POINTS as usize];
    for _ in 0..40 {
        let begin = dice.below(POINTS - 1);
        let end = begin + 1 + dice.below(POINTS - 1 - begin);
        let value = Bytes::from(vec![b'0' + dice.below(3) as u8]);
        model[begin as usize..end as usize].fill(value.clone());
        let range = KeyRange::new(key(begin), key(end)).unwrap();
        let database = store.clone();
        bench
            .finish(&Actor::launch(async move {
                transact(&database, async |transaction| {
                    ACCESS
                        .iter()
                        .try_for_each(|privilege| transaction.claim(*privilege))?;
                    set_range_coalescing(transaction, &PREFIX, &range, &value).await
                })
                .await
            }))
            .unwrap();
        let rows = store.rows();
        let found: Vec<Bytes> = (0..POINTS).map(|point| held(&rows, point)).collect();
        assert_eq!(found, model, "seed {seed}");
        let own: Vec<&Bytes> = rows
            .iter()
            .filter(|(key, _)| key.starts_with(&PREFIX))
            .map(|(_, value)| value)
            .collect();
        assert!(own.windows(2).all(|pair| pair[0] != pair[1]), "seed {seed}");
        assert_eq!(rows[&b"lap"[..]], "1");
        assert_eq!(rows[&b"mbp"[..]], "2");
    }
}

#[test]
fn coalesced_ranges_hold_the_latest_value_without_repeated_neighbours() {
    (0..200).for_each(follow);
}
