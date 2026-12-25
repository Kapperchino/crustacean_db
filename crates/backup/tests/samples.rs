mod bench;

use std::collections::{BTreeMap, BTreeSet};

use bench::{Bench, Dice};
use bytes::Bytes;
use crustacean_backup::{
    restore::{
        role::Novelty,
        samples::{Sample, Samples},
    },
    uid::Uid,
};

fn rolled(dice: &Dice) -> Vec<Sample> {
    (0..dice.below(40))
        .map(|_| Sample {
            key: Bytes::from(format!("{:03}", dice.below(200))),
            bytes: 1 + dice.below(500) as i64,
        })
        .collect()
}

fn filled(dice: &Dice) -> (Samples, BTreeMap<Bytes, i64>) {
    let mut samples = Samples::default();
    let mut model = BTreeMap::new();
    (0..dice.below(12)).for_each(|message| {
        let batch = rolled(dice);
        batch.iter().for_each(|sample| {
            *model.entry(sample.key.clone()).or_insert(0) += sample.bytes;
        });
        let id = Uid([message, 7]);
        assert_eq!(samples.record(id, batch.clone()), Novelty::New);
        assert_eq!(samples.record(id, batch), Novelty::Repeated);
    });
    (samples, model)
}

fn expected(model: &BTreeMap<Bytes, i64>, sought: i64) -> Option<&Bytes> {
    model
        .iter()
        .scan(0, |reached, (key, bytes)| {
            *reached += bytes;
            Some((*reached, key))
        })
        .find(|(reached, _)| *reached > sought)
        .map(|(_, key)| key)
}

#[test]
fn a_position_finds_the_key_that_holds_it() {
    (1..200).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let (samples, model) = filled(&dice);
        let total: i64 = model.values().sum();
        assert_eq!(samples.is_empty(), model.is_empty());
        (0..total + 3).step_by(7).for_each(|sought| {
            assert_eq!(samples.at(sought as f64), expected(&model, sought));
        });
    });
}

#[test]
fn every_key_belongs_to_one_applier() {
    (1..200).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let (samples, model) = filled(&dice);
        let appliers: BTreeSet<Uid> = (0..1 + dice.below(6)).map(|id| Uid([id, 1])).collect();
        let bench = Bench::new(&dice);
        let routes = samples.divide(&bench, 1, &appliers);
        let bounds: Vec<_> = routes.bounds().collect();
        assert!(bounds[0].0.is_empty());
        assert!(bounds.len() <= appliers.len());
        assert!(
            bounds
                .iter()
                .skip(1)
                .all(|(key, _)| model.contains_key(*key))
        );
        let used: BTreeSet<Uid> = routes.appliers().collect();
        assert_eq!(used.len(), bounds.len());
        assert!(used.is_subset(&appliers));
    });
}

#[test]
fn even_samples_are_divided_evenly() {
    let mut samples = Samples::default();
    let keys = (0..100).map(|key| Sample {
        key: Bytes::from(format!("{key:03}")),
        bytes: 10,
    });
    samples.record(Uid([1, 1]), keys);
    let appliers: BTreeSet<Uid> = (0..4).map(|id| Uid([id, 1])).collect();
    let bench = Bench::new(&Dice::seeded(1));
    let routes = samples.divide(&bench, 1, &appliers);
    let bounds: Vec<&[u8]> = routes.bounds().map(|(key, _)| key.as_ref()).collect();
    assert_eq!(bounds, [b"".as_ref(), b"025", b"050", b"075"]);
}
