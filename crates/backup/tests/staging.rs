mod bench;

use bench::{
    Attention, Bench, Dice,
    history::{Rows, at, change, key, replayed, rolled, shuffled, value},
    shown,
};
use bytes::Bytes;
use crustacean_backup::{
    change::Change,
    messages::Moment,
    restore::staging::{Observer, Staging, Update, Write, WritePlan},
};
use crustacean_core::{atomic::VALUE_SIZE_LIMIT, key::KeyRange};

fn applied(mut rows: Rows, clears: &[Vec<KeyRange>], plan: &WritePlan) -> Rows {
    clears
        .iter()
        .flatten()
        .for_each(|range| rows.retain(|key, _| !range.contains(key)));
    plan.batches
        .iter()
        .flat_map(|batch| &batch.writes)
        .for_each(|write| match &write.update {
            Update::Set(value) => {
                rows.insert(write.key.clone(), value.clone());
            }
            Update::Clear(end) => {
                assert_eq!(*end, write.key);
                rows.remove(&write.key);
            }
        });
    rows
}

#[test]
fn staged_batches_equal_an_ordered_replay() {
    (1..=20_000).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let rows: Rows = (0..dice.below(20))
            .map(|_| (key(&dice), value(&dice)))
            .collect();
        let history: Vec<(Moment, Change)> = (0..dice.below(40))
            .map(|index| (at(10 + index as i64 / 3, index as u32 % 3), rolled(&dice)))
            .collect();
        let bench = Bench::new(&dice);
        let observer = Observer {
            longest_value: dice.below(8) as usize,
            ..observing(&bench)
        };
        let mut staging = Staging::default();
        shuffled(&dice, history.clone())
            .into_iter()
            .for_each(|(at, change)| {
                assert_eq!(staging.add(&bench, change, at), Ok(()));
            });
        let clears = staging.clear_batches(1.0 + dice.below(60) as f64);
        assert!(bench.events(c"SameVersion").is_empty());
        staging.spread_clears(&bench);
        let missing = staging.missing();
        let base = applied(rows.clone(), &clears, &WritePlan::default());
        staging.settle_known(&observer);
        missing
            .iter()
            .for_each(|key| staging.fetched(&observer, key, base.get(key).cloned()));
        assert!(staging.unsettled().is_none());
        assert!(bench.errors().is_empty());
        let plan = staging.plan(1.0 + dice.below(100) as f64);
        assert_eq!(
            applied(rows.clone(), &clears, &plan),
            replayed(&rows, &history, observer.longest_value),
            "seed {seed}"
        );
    });
}

#[test]
fn repeated_changes_are_recognized() {
    let bench = Bench::new(&Dice::seeded(1));
    let mut staging = Staging::default();
    let add = change(2, b"a", b"\x01");
    let set = change(0, b"b", b"x");
    let repeats = || bench.events(c"SameVersion").len();
    assert_eq!(staging.add(&bench, add.clone(), at(5, 1)), Ok(()));
    assert_eq!(staging.add(&bench, set.clone(), at(5, 2)), Ok(()));
    assert_eq!(repeats(), 0);
    assert_eq!(staging.add(&bench, add, at(5, 1)), Ok(()));
    assert_eq!(repeats(), 1);
    assert_eq!(staging.add(&bench, set, at(5, 2)), Ok(()));
    assert_eq!(repeats(), 2);
    let unknown = staging.add(&bench, change(14, b"a", b""), at(6, 0));
    assert!(unknown.is_err());
}

#[test]
fn a_change_after_a_clear_sees_the_key_as_upstream_does() {
    let bench = Bench::new(&Dice::seeded(1));
    let mut staging = Staging::default();
    let changes = [change(1, b"a", b"b"), change(2, b"a", b"\x01")];
    changes.into_iter().zip(1..).for_each(|(change, sub)| {
        let added = staging.add(&bench, change, at(5, sub));
        added.expect("the kind is known");
    });
    staging.spread_clears(&bench);
    assert_eq!(staging.missing(), Vec::<Bytes>::new());
    staging.settle_known(&observing(&bench));
    let written = Write {
        key: Bytes::from_static(b"a"),
        at: at(5, 2),
        update: Update::Set(Bytes::from_static(b"b")),
    };
    assert_eq!(staging.plan(1e6).batches[0].writes, vec![written]);
}

#[test]
fn oversized_writes_open_a_new_batch() {
    let bench = Bench::new(&Dice::seeded(1));
    let mut staging = Staging::default();
    [b"a", b"b", b"c"].into_iter().for_each(|key| {
        let set = change(0, key, b"0123456789");
        let added = staging.add(&bench, set, at(5, 0));
        added.expect("the kind is known");
    });
    staging.settle_known(&observing(&bench));
    let plan = staging.plan(20.0);
    let sizes: Vec<usize> = plan
        .batches
        .iter()
        .map(|batch| batch.writes.len())
        .collect();
    assert_eq!(sizes, [0, 1, 1, 1]);
    assert_eq!(plan.batches[0].begin, "a");
    assert_eq!(plan.bytes, 69.0);
}

fn staged_addition(bench: &Bench) -> Staging {
    let mut staging = Staging::default();
    let added = staging.add(bench, change(2, b"a\x00", b"\x01"), at(5, 1));
    added.expect("the kind is known");
    staging
}

#[test]
fn an_unsettled_key_is_described() {
    let bench = Bench::new(&Dice::seeded(1));
    let unsettled = staged_addition(&bench).unsettled();
    let event = unsettled.expect("the key has no base value");
    assert_eq!(event.kind, c"FastRestoreApplierAllKeysPrecomputedFalse");
    assert_eq!(shown(&event)[0], "Key=a\\x00");
}

#[test]
fn settling_describes_each_result_only_when_noticed() {
    let kind = c"FastRestoreApplierPrecomputeResult";
    let described = |attention| {
        let bench = Bench::new(&Dice::seeded(1));
        bench.attend_to(attention);
        let mut staging = staged_addition(&bench);
        let key = Bytes::from_static(b"a\x00");
        staging.fetched(&observing(&bench), &key, None);
        bench.events(kind).len()
    };
    assert!(described(Attention::Everything) > 0);
    assert_eq!(described(Attention::Noteworthy), 0);
}

fn observing(bench: &Bench) -> Observer<'_, Bench> {
    Observer {
        host: bench,
        batch: 1,
        longest_value: VALUE_SIZE_LIMIT,
    }
}
