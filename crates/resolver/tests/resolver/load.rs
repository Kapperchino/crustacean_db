use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::key::KeyRange;
use crustacean_resolver::{
    sample::{LoadSample, Sampling},
    split::{Edge, SplitRequest},
};
use crustacean_runtime::host::Host;

const EXACT: Sampling = Sampling {
    unit: 1,
    longest_key: 5_000,
};

fn range(begin: &[u8], end: &[u8]) -> KeyRange {
    KeyRange::new(Bytes::copy_from_slice(begin), Bytes::copy_from_slice(end))
        .expect("the test range is ordered")
}

struct Model {
    sample: LoadSample,
    weights: BTreeMap<Bytes, i64>,
}

impl Model {
    fn random(dice: &Dice, bench: &Bench) -> Self {
        let mut model = Self {
            sample: LoadSample::new(EXACT),
            weights: BTreeMap::new(),
        };
        for _ in 0..1 + dice.below(40) {
            let key = random_key(dice);
            let weight = 1 + dice.below(50) as i64;
            model.sample.add(bench, &key, weight, bench.now() + 1.0);
            *model.weights.entry(key).or_default() += weight;
        }
        model
    }

    fn total(&self, range: &KeyRange) -> i64 {
        self.weights
            .range(range.begin().clone()..range.end().clone())
            .map(|(_, weight)| weight)
            .sum()
    }

    fn before(&self, key: &Bytes) -> i64 {
        self.weights
            .range(..key.clone())
            .map(|(_, weight)| weight)
            .sum()
    }

    fn upstream_split(&self, request: &SplitRequest) -> Bytes {
        let keys: Vec<&Bytes> = self.weights.keys().collect();
        let (begin, end) = (request.range.begin(), request.range.end());
        let front = request.edge == Edge::Front;
        let target = match front {
            true => self.before(begin) + request.amount,
            false => self.before(end) - request.amount,
        };
        let middle = keys
            .iter()
            .position(|key| target < self.before(key) + self.weights[*key])
            .unwrap_or(keys.len());
        let mut found = match keys.get(middle) {
            None => Some(end.clone()),
            Some(key) if *key >= end => Some(end.clone()),
            Some(key) if !front && *key <= begin => Some(begin.clone()),
            Some(_) => None,
        };
        let (mut below, mut above) = (middle, middle);
        while found.is_none() {
            if below > 0 && keys[below] > begin {
                let upper = keys[below];
                below -= 1;
                let lower = match below {
                    0 => begin,
                    _ => keys[below].max(begin),
                };
                let split = between(lower, upper);
                let rest = self.total(&KeyRange::covering(begin.clone(), [split.clone()]));
                found = (!front || rest > 0).then_some(split);
            }
            if found.is_none() && above < keys.len() && keys[above] < end {
                let lower = keys[above];
                above += 1;
                let split = between(lower, keys.get(above).map_or(end, |key| (*key).min(end)));
                let rest = self.total(&KeyRange::covering(end.clone(), [split.clone()]));
                found = (front || rest > 0).then_some(split);
            }
            let remains =
                (below > 0 && keys[below] > begin) || (above < keys.len() && keys[above] < end);
            if found.is_none() && !remains {
                found = Some(match front {
                    true => end.clone(),
                    false => begin.clone(),
                });
            }
        }
        found.expect("the search always settles")
    }
}

fn between(lower: &Bytes, upper: &Bytes) -> Bytes {
    (1..=upper.len())
        .map(|length| upper.slice(..length))
        .find(|prefix| prefix > lower)
        .unwrap_or_else(|| upper.clone())
}

fn random_key(dice: &Dice) -> Bytes {
    (0..1 + dice.below(4))
        .map(|_| b'a' + dice.below(4) as u8)
        .collect()
}

#[test]
fn upstream_estimates_hold() {
    let bench = Bench::new(Dice::seeded(1));
    let mut sample = LoadSample::new(EXACT);
    [
        (b"Apple".as_slice(), 1_000),
        (b"Banana", 2_000),
        (b"Cat", 1_000),
        (b"Cathode", 1_000),
        (b"Dog", 1_000),
    ]
    .iter()
    .for_each(|(key, weight)| sample.add(&bench, key, *weight, 1.0));
    assert_eq!(sample.total(&range(b"A", b"D")), 5_000);
    assert_eq!(sample.total(&range(b"A", b"E")), 6_000);
    assert_eq!(sample.total(&range(b"B", b"C")), 2_000);
}

#[test]
fn totals_match_the_model_and_expire() {
    for seed in 1..=300 {
        let dice = Dice::seeded(seed);
        let bench = Bench::new(dice.clone());
        let mut model = Model::random(&dice, &bench);
        for _ in 0..20 {
            let (one, other) = (random_key(&dice), random_key(&dice));
            let asked = KeyRange::covering(one, [other]);
            assert_eq!(model.sample.total(&asked), model.total(&asked));
        }
        model.sample.expire(0.5);
        let everything = KeyRange::everything();
        assert_eq!(model.sample.total(&everything), model.total(&everything));
        model.sample.expire(1.0);
        assert_eq!(model.sample.total(&everything), 0);
    }
}

#[test]
fn splits_match_the_upstream_search() {
    for seed in 1..=2_000 {
        let dice = Dice::seeded(seed);
        let bench = Bench::new(dice.clone());
        let model = Model::random(&dice, &bench);
        let asked = KeyRange::covering(random_key(&dice), [random_key(&dice)]);
        let whole = model.total(&asked);
        let request = SplitRequest {
            range: asked,
            amount: dice.below(1 + whole as u64) as i64,
            edge: match dice.one_in(2) {
                true => Edge::Front,
                false => Edge::Back,
            },
        };
        let split = model.sample.split(&bench, &request);
        assert_eq!(split.used, model.total(&request.taken(&split.key)));
        assert_eq!(split.key, model.upstream_split(&request));
    }
}

#[test]
fn light_keys_are_sampled_in_proportion() {
    let bench = Bench::new(Dice::seeded(9));
    let mut sample = LoadSample::new(Sampling {
        unit: 100,
        longest_key: 5_000,
    });
    (0..20_000).for_each(|_| sample.add(&bench, b"key", 10, 1.0));
    let total = sample.total(&KeyRange::everything());
    assert_eq!(total % 100, 0);
    assert!((190_000..210_000).contains(&total));
}
