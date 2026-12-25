use std::{collections::BTreeMap, ops::Bound, rc::Rc};

use crustacean_redwood_tree::{
    cursor::{Cursor, Placement, Seek},
    decoded::DecodeCache,
    delta::{Delta, Encoding, Neighbour, Overhead, Presence},
    link::{Link, PageId},
    record::{Record, Records},
    tree::{Bounds, Overflow, Reach, Tree, TreeMut},
};
use dice::Dice;

mod dice;

const UPPER: Record<'static> = Record {
    key: b"\xff\xff\xff\xff",
    value: None,
};

const LOWER: Record<'static> = Record {
    key: b"",
    value: None,
};

type Model = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

fn record<'a>((key, value): (&'a Vec<u8>, &'a Option<Vec<u8>>)) -> Record<'a> {
    Record {
        key,
        value: value.as_deref(),
    }
}

fn random_model(dice: &Dice, count: usize) -> Model {
    (0..count)
        .map(|_| (dice.text(4, 30), dice.maybe(dice.text(26, 300))))
        .collect()
}

fn cursor() -> Cursor {
    Cursor::new(Rc::new(DecodeCache::new(LOWER, UPPER, None)))
}

fn built(space: &mut [u8], model: &Model) {
    let records: Vec<_> = model.iter().map(record).collect();
    TreeMut::build(
        space,
        &records,
        Bounds {
            lower: LOWER,
            upper: UPPER,
        },
    )
    .expect("the space holds the records");
}

fn forward(tree: Tree<'_>) -> Model {
    let mut cursor = cursor();
    cursor.first(tree);
    let mut found = Model::new();
    while let Some(item) = owned(&cursor, tree) {
        found.insert(item.0, item.1);
        cursor.next(tree);
    }
    found
}

fn backward(tree: Tree<'_>) -> Model {
    let mut cursor = cursor();
    cursor.last(tree);
    let mut found = Model::new();
    while let Some(item) = owned(&cursor, tree) {
        found.insert(item.0, item.1);
        cursor.previous(tree);
    }
    found
}

fn owned(cursor: &Cursor, tree: Tree<'_>) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    cursor.item(tree).map(|item| {
        let record = item.record();
        (record.key.to_vec(), record.value.map(<[u8]>::to_vec))
    })
}

fn check_delta(record: Record<'_>, base: Record<'_>) {
    let encoding = Encoding::new(record, Neighbour::Previous, record.shared_prefix(base, 0));
    let mut bytes = vec![0x55; encoding.size(Overhead::Worst) + 1];
    let written = encoding.write(&mut bytes).expect("the space is enough");
    let delta = Delta::at(&bytes);
    let key = [&base.key[..delta.prefix_length()], delta.suffix()].concat();
    assert_eq!(written, encoding.size(Overhead::Actual));
    assert_eq!(written, delta.size());
    assert_eq!(bytes[written], 0x55);
    assert_eq!(delta.neighbour(), Neighbour::Previous);
    assert_eq!(delta.presence(), Presence::Live);
    assert_eq!(key, record.key);
    assert_eq!(delta.value(), record.value);
}

#[test]
fn links_are_restored_from_values() {
    let link = Link::new(vec![PageId(1), PageId(5)]).expect("a link has pages");
    let value = link.to_value();
    assert_eq!(&*value, [1, 0, 0, 0, 5, 0, 0, 0]);
    assert_eq!(
        Link::from_value(&value).map(|link| link.ids().to_vec()),
        Some(vec![PageId(1), PageId(5)])
    );
    assert!(Link::from_value(b"").is_none());
}

#[test]
fn deltas_restore_records() {
    let (long_key, long_value) = ([b'k'; 300], vec![b'v'; 1_000_000]);
    check_delta(Record::new(b"", b""), Record::new(b"", b""));
    check_delta(Record::new(b"abc", b""), Record::new(b"abc", b""));
    check_delta(Record::new(b"abc", b""), Record::new(b"abcd", b""));
    check_delta(Record::new(b"abcd", b""), Record::new(b"abc", b""));
    check_delta(
        Record::new(&long_key, &long_value),
        Record::new(&long_key, b""),
    );
    let dice = Dice::seeded(1);
    let (keys, values) = (vec![b'k'; 30_000], vec![b'v'; 70_000]);
    [(30_000, 70_000, 1_000), (30, 100, 100_000)]
        .into_iter()
        .for_each(|(longest_key, longest_value, count)| {
            (0..count).for_each(|_| {
                let [record, base] = [(); 2].map(|()| Record {
                    key: &keys[..dice.below(longest_key)],
                    value: dice.maybe(&values[..dice.below(longest_value)]),
                });
                check_delta(record, base);
            });
        });
}

#[test]
fn existing_records_can_be_erased_and_restored() {
    (0..20).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let model = random_model(&dice, 200 + dice.below(800));
        let mut space = vec![0; model.len() * 400];
        built(&mut space, &model);
        let original = space.clone();
        let cursor = cursor();
        model.iter().map(record).for_each(|record| {
            let mut tree = TreeMut::new(&mut space);
            let insert = |tree: &mut TreeMut<'_>| cursor.insert(tree, record, 0, usize::MAX);
            assert_eq!(insert(&mut tree), Placement::Refused);
            let mut eraser = cursor.clone();
            eraser.seek(tree.view(), record, 0);
            eraser.erase(&mut tree);
            assert_eq!(tree.view().len(), model.len() - 1);
            assert_eq!(insert(&mut tree), Placement::Placed);
            assert_eq!(tree.view().len(), model.len());
            assert_eq!(insert(&mut tree), Placement::Refused);
        });
        assert_eq!(space, original);
        assert_eq!(forward(Tree::new(&space)), model);
        assert_eq!(backward(Tree::new(&space)), model);
        let values: Vec<_> = model.values().flatten().map(Vec::as_slice).collect();
        assert_eq!(Tree::new(&space).live_values(), values);
    });
}

fn expected<'a>(model: &'a Model, seek: Seek, key: &Vec<u8>) -> Option<&'a Vec<u8>> {
    let below = |end| {
        model
            .range::<Vec<u8>, _>((Bound::Unbounded, end))
            .next_back()
    };
    let above = |start| model.range::<Vec<u8>, _>((start, Bound::Unbounded)).next();
    match seek {
        Seek::LessThan => below(Bound::Excluded(key)),
        Seek::AtMost => below(Bound::Included(key)),
        Seek::GreaterThan => above(Bound::Excluded(key)),
        Seek::AtLeast => above(Bound::Included(key)),
    }
    .map(|(key, _)| key)
}

#[test]
fn edited_trees_match_a_model() {
    (0..200).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let mut model: Model = (0..1 + dice.below(300))
            .map(|_| (dice.text(3, 12), Some(dice.text(26, 40))))
            .collect();
        let mut space = vec![0xaa; [20_000, 80_000][dice.below(2)]];
        built(&mut space, &model);
        let mut cursor = cursor();
        (0..500).for_each(|_| {
            let (key, value) = (dice.text(3, 12), dice.text(26, 40));
            let mut tree = TreeMut::new(&mut space);
            match dice.below(3) {
                0 if model.contains_key(&key) => {
                    let record = record(model.get_key_value(&key).expect("the key is present"));
                    let placement = cursor.insert(&mut tree, record, 0, 20);
                    assert_eq!(placement, Placement::Refused);
                }
                0 => {
                    let record = Record::new(&key, &value);
                    let placement = cursor.insert(&mut tree, record, 0, 20);
                    model.extend((placement == Placement::Placed).then_some((key, Some(value))));
                }
                1 => {
                    cursor.seek_to(tree.view(), Seek::AtLeast, Record::boundary(&key), 0);
                    if let Some((found, _)) = owned(&cursor, tree.view()) {
                        cursor.erase(&mut tree);
                        model.remove(&found);
                    }
                }
                _ => {
                    let seek = [
                        Seek::LessThan,
                        Seek::AtMost,
                        Seek::GreaterThan,
                        Seek::AtLeast,
                    ][dice.below(4)];
                    let bound = Record::boundary(&key);
                    let sought = match seek {
                        Seek::AtMost | Seek::GreaterThan => Record::new(&key, &[0xff; 50]),
                        Seek::LessThan | Seek::AtLeast => bound,
                    };
                    cursor.seek_to(tree.view(), seek, sought, 0);
                    let found = owned(&cursor, tree.view()).map(|(key, _)| key);
                    assert_eq!(found.as_ref(), expected(&model, seek, &key));
                }
            }
        });
        let tree = Tree::new(&space);
        assert_eq!(tree.len(), model.len());
        assert_eq!(tree.size() + tree.free_bytes(), space.len());
        assert_eq!(forward(tree), model);
        assert_eq!(backward(tree), model);
    });
}

#[test]
fn overflowing_trees_report_the_space_they_need() {
    let dice = Dice::seeded(3);
    let model = random_model(&dice, 50);
    let records: Vec<_> = model.iter().map(record).collect();
    let bounds = Bounds {
        lower: LOWER,
        upper: UPPER,
    };
    let mut space = vec![0; 60_000];
    built(&mut space, &model);
    let needed = Tree::new(&space).size();
    (17..needed).for_each(|capacity| {
        let built = TreeMut::build(&mut space[..capacity], &records, bounds);
        assert_eq!(built.err(), Some(Overflow { needed }));
    });
    assert!(TreeMut::build(&mut space[..needed], &records, bounds).is_ok());
}

#[test]
fn damaged_trees_are_refused_or_stay_readable() {
    let reach = Reach { lower: 0, upper: 4 };
    let refused: usize = (0..60)
        .map(|seed| {
            let dice = Dice::seeded(seed);
            let model = random_model(&dice, 1 + dice.below(60));
            let mut space = vec![0; [20_000, 80_000][dice.below(2)]];
            built(&mut space, &model);
            let used = Tree::new(&space).size();
            assert!(Tree::checked(&space, reach).is_ok());
            assert!(Tree::checked(&space[..dice.below(used)], reach).is_err());
            (0..300)
                .filter(|_| {
                    let mut damaged = space.clone();
                    (0..1 + dice.below(3))
                        .for_each(|_| damaged[dice.below(used)] = dice.below(256) as u8);
                    let checked = Tree::checked(&damaged, reach);
                    checked.iter().for_each(|tree| {
                        forward(*tree);
                        backward(*tree);
                        tree.live_values();
                    });
                    checked.is_err()
                })
                .count()
        })
        .sum();
    assert!(refused > 1_000, "only {refused} damaged trees were refused");
}

#[test]
fn runs_of_records_keep_their_contents() {
    let dice = Dice::seeded(9);
    let model = random_model(&dice, 300);
    let records: Records = model.iter().map(record).collect();
    assert!(records.iter().eq(model.iter().map(record)));
    assert_eq!(records.len(), model.len());
}
