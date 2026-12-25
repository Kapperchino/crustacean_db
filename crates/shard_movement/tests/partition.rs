mod dice;

use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_shard_movement::partition::{Partition, span};
use dice::Dice;

fn key(number: u64) -> Bytes {
    Bytes::from(format!("{number:04}"))
}

fn assigned(model: &BTreeMap<Bytes, u32>, range: &KeyRange, value: u32) -> BTreeMap<Bytes, u32> {
    let at_end = model
        .range(..=range.end().clone())
        .next_back()
        .map(|(_, value)| *value);
    let kept = model
        .iter()
        .filter(|(begin, _)| *begin < range.begin() || *begin >= range.end());
    let kept = kept.map(|(begin, value)| (begin.clone(), *value));
    let mut model: BTreeMap<Bytes, u32> = kept.collect();
    model
        .entry(range.end().clone())
        .or_insert(at_end.expect("the first key has a value"));
    model.insert(range.begin().clone(), value);
    model
}

#[test]
fn a_partition_keeps_what_an_ordered_map_keeps() {
    (0..40).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let whole = span(&Bytes::new(), &key(2000));
        let mut partition = Partition::new(&whole, 0);
        let mut model = BTreeMap::from([(Bytes::new(), 0), (key(2000), 0)]);
        (1..=300).for_each(|value| {
            let begin = dice.below(1999);
            let end = match dice.one_in(50) {
                true => 2000,
                false => (begin + 1 + dice.below(u64::from(value) + 1)).min(2000),
            };
            let range = span(&key(begin), &key(end));
            let mut replaced = partition.assign(&range, value);
            let mut expected: Vec<u32> = model
                .range(range.begin().clone()..range.end().clone())
                .map(|(_, value)| *value)
                .collect();
            replaced.sort_unstable();
            expected.sort_unstable();
            assert!(expected.iter().all(|value| replaced.contains(value)));
            model = assigned(&model, &range, value);
            let found: Vec<(Bytes, u32)> = partition
                .segments()
                .map(|segment| (segment.begin.clone(), *segment.value))
                .collect();
            let wanted: Vec<(Bytes, u32)> = model
                .iter()
                .filter(|(begin, _)| *begin < whole.end())
                .map(|(begin, value)| (begin.clone(), *value))
                .collect();
            assert_eq!(found, wanted);
            assert_eq!(partition.len(), wanted.len());
        });
    });
}
